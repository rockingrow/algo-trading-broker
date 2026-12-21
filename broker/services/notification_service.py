"""
broker/services/notification_service.py — Notification channels.

``send_message`` is async and uses an httpx.AsyncClient so that sending a
Telegram message never blocks the event loop (previously a synchronous
``requests.post`` stalled the whole webhook handler for up to its timeout).

Every channel resolves its chat-id setting through :func:`parse_chat_targets`,
so any of them — ``TELEGRAM_PRIVATE_BROADCAST_CHAT_IDS`` above all — may name several
chats at once and may address a single topic inside a supergroup that has the
Topics feature enabled (``-1002173777783_924584``).

Being non-blocking is not the same as being fast: a send to a throttled
``api.telegram.org`` still *awaits* for the full ``TELEGRAM_HTTP_TIMEOUT``
before raising ``httpx.ReadTimeout``, and any pipeline that awaits it inherits
that delay. :class:`QueuedNotifier` decorates a channel so callers on a latency
budget — the JetStream signal fan-out above all — hand the message off and move
on.

This module also owns the Telegram **error-log hook**. A standard
:class:`logging.Handler` cannot ``await`` anything: ``emit`` is synchronous and
may run from any context (sync code, the event loop, a worker thread). Yet
:class:`TelegramNotification` sends over the network with ``httpx`` and must be
awaited. :class:`TelegramLogHandler` bridges the two with a queue + background
worker:

* ``emit`` only formats the record and hands it to the event loop via
  ``loop.call_soon_threadsafe`` — it never blocks and never raises.
* A long-lived worker task (started during the app lifespan) drains the queue
  and performs the actual async send via :class:`TelegramLogNotification`.

Two safeguards keep this from misbehaving in production:

* **No recursion.** This module logs an error when a Telegram send fails. A
  filter drops records originating from it, so a failing send can never trigger
  another send.
* **No spam.** Identical messages are suppressed within a short dedup window and
  the queue is bounded, dropping records when saturated rather than growing
  without limit.
"""

from __future__ import annotations

import abc
import asyncio
import html
import json
import logging
import re
import time
from enum import Enum
from typing import Any, NamedTuple

import httpx

from broker.constants import SILENT_SIGNAL
from broker.helpers import emoji_constants as em
from broker.helpers.closed_body import is_short_closed_body
from broker.interfaces.db_protocol import SettingRepository
from broker.interfaces.notifier_protocol import Notifier
from broker.logger import get_logger
from broker.settings import settings

logger = get_logger("broker.services.notification_service")


def _box(text: str) -> str:
  return f"<pre>{text.strip()}</pre>"


#: The ``<code>`` pair a closed body wraps a domain-like symbol in.
_CODE_TAG = re.compile(r"</?code>")


def box_broadcast(text: str) -> str:
  """Box a broadcast body, unless it is one of a closed trade's short bodies.

  Public because the reader lookups post the same body into the same chats and
  have to box it identically — a trade read back should look like the trade, not
  like a second rendering of it. See
  ``broker/services/broadcast_query_service.py``.

  Telegram draws ``<pre>`` as a quote with a copy button, which a finished
  trade has no use for. A closed body that still carries its full history is
  several boxes joined by ``</pre>\\n<pre>`` and stays boxed: it needs the outer
  pair to be valid HTML, and its worker table needs the monospace.
  """
  body = text.strip()
  if is_short_closed_body(body):
    return body
  return _box(body)


def _telegram_timeout() -> httpx.Timeout:
  """Short connect budget, longer read budget, for one Bot API call.

  A single number for both is what made a *slow* ``api.telegram.org`` look
  like a *dead* one: the message was accepted and the reply simply took longer
  than the connect budget allowed for. Connecting either happens quickly or is
  not going to happen, so that stays at ``HTTP_TIMEOUT``; waiting for the
  answer to a message Telegram already has is worth ``HTTP_READ_TIMEOUT``.
  """
  connect = settings.telegram.HTTP_TIMEOUT
  return httpx.Timeout(
    settings.telegram.HTTP_READ_TIMEOUT,
    connect=connect,
    write=connect,
    pool=connect,
  )


# ── Chat targets ───────────────────────────────────────────────────────────

# A chat id carrying a forum topic, e.g. "-1002173777783_924584". Only a
# *numeric* chat id may be suffixed this way: a channel username can itself
# contain underscores (``@my_group_2``), so splitting those would invent a
# topic out of part of the name.
_CHAT_TOPIC_RE = re.compile(r"(?P<chat>-?\d+)_(?P<topic>\d+)")


class ChatTarget(NamedTuple):
  """One Telegram destination: a chat, optionally a topic inside it.

  ``message_thread_id`` is the Bot API's name for a forum topic — "unique
  identifier for the target message thread (topic) of a forum; for forum
  supergroups and private chats of bots with forum topic mode enabled only".
  Sending without it lands the message in the group's *General* topic, which
  is why a group with topics enabled needs the id carried all the way down to
  the payload."""

  chat_id: str
  message_thread_id: int | None = None

  @property
  def label(self) -> str:
    """Identify this target in a log line."""
    if self.message_thread_id is None:
      return self.chat_id
    return f"{self.chat_id} (topic {self.message_thread_id})"


def parse_chat_targets(raw: str | None) -> list[ChatTarget]:
  """Parse a chat-id setting into the chats (and topics) to deliver to.

  The value is a comma-separated list, so one channel can fan out to several
  groups: ``"-1001111111111,-1002173777783_924584,@public_channel"``.

  An entry of the form ``<chat id>_<topic id>`` addresses a *topic* inside a
  supergroup that has the Topics feature switched on — the shape Telegram
  itself shows in a topic link (``t.me/c/2173777783/924584``). It is split back
  into the chat and its ``message_thread_id``; everything else is passed
  through untouched, so plain ids (``-1001111111111``), user ids and
  ``@username`` handles keep working exactly as before.

  Blank entries are skipped and duplicates collapse, so a stray comma or a
  chat listed twice costs nothing (and never double-posts).
  """
  if not raw:
    return []

  targets: list[ChatTarget] = []
  for spec in raw.split(","):
    spec = spec.strip()
    if not spec:
      continue
    match = _CHAT_TOPIC_RE.fullmatch(spec)
    target = (
      ChatTarget(match["chat"], int(match["topic"])) if match else ChatTarget(spec)
    )
    if target not in targets:
      targets.append(target)
  return targets


class Notification(abc.ABC):
  """Base class for Telegram notification channels.

  Owns everything the channels share: the enabled flag, the credentials, the
  Bot API ``url`` built from the token, and the send itself (target parsing,
  payload, HTTP call, error logging). Subclasses only customise *which*
  credentials they default to, how the body is formatted (:meth:`format_text`)
  and whether a send should be skipped (:meth:`should_send`)."""

  #: Name of the setting a subclass reads its token from, for warning messages.
  token_setting_name = "TELEGRAM_BOT_TOKEN"

  def __init__(self, chat_id: str | None = None, bot_token: str | None = None):
    self.enabled = settings.telegram.ENABLED
    self.bot_token = bot_token
    self.chat_id = chat_id

  @property
  def url(self) -> str:
    """Bot API sendMessage endpoint for this channel's token."""
    return f"https://api.telegram.org/bot{self.bot_token}/sendMessage"

  def format_text(self, message_text: str) -> str:
    """Hook: transform the body just before sending. Default is as-is."""
    return message_text

  async def should_send(self) -> bool:
    """Hook: per-send veto, checked after the enabled/credential guards."""
    return True

  async def send_message(self, message_text: str, chat_id: str | None = None) -> bool:
    """Deliver *message_text* (HTML) to *chat_id*, or to the channel's own
    ``chat_id`` when omitted.

    Either may name several chats (comma-separated) and may address a topic
    inside a group — see :func:`parse_chat_targets`. Every chat gets its own
    Bot API call, all in flight together so a slow group costs one
    ``HTTP_TIMEOUT`` for the batch rather than one each.

    Returns True only when every chat took the message; False on any
    skip/failure — never raises, since notifications are best-effort."""
    if not self.enabled:
      logger.debug("Telegram notifications are disabled in settings.")
      return False

    raw_target = chat_id if chat_id is not None else self.chat_id
    if not self.bot_token or not raw_target:
      logger.warning(
        "%s and a chat id must be set for notifications.", self.token_setting_name
      )
      return False

    targets = parse_chat_targets(raw_target)
    if not targets:
      logger.warning("No usable chat id in %r — nothing to notify.", raw_target)
      return False

    if not await self.should_send():
      return False

    text = self.format_text(message_text)
    try:
      async with httpx.AsyncClient(timeout=_telegram_timeout()) as client:
        results = await asyncio.gather(
          *(self._deliver(client, target, text) for target in targets)
        )
    except Exception as exc:
      logger.exception("Exception sending Telegram message: %s", exc)
      return False
    return all(results)

  async def _deliver(
    self, client: httpx.AsyncClient, target: ChatTarget, text: str
  ) -> bool:
    """POST one already-formatted message to one chat/topic.

    Contains its own failures: with several chats configured, one group the bot
    was kicked from (or one deleted topic) must not stop the others from being
    notified."""
    payload: dict[str, Any] = {
      "chat_id": target.chat_id,
      "text": text,
      "parse_mode": "HTML",
    }
    # Only for topic targets: the Bot API answers "400 Bad Request: message
    # thread not found" when a group has no such thread.
    if target.message_thread_id is not None:
      payload["message_thread_id"] = target.message_thread_id

    try:
      response = await client.post(self.url, json=payload)
    except Exception as exc:
      logger.exception(
        "Exception sending Telegram message chat_id=%s: %s", target.label, exc
      )
      return False

    if response.status_code != 200:
      logger.error(
        "Failed to send Telegram message chat_id=%s: %s", target.label, response.text
      )
      return False
    return True


class TelegramNotification(Notification):
  """Sends HTML-formatted messages to a Telegram chat via the Bot API. Silently
  no-ops when disabled or misconfigured."""

  def __init__(
    self,
    chat_id: str | None = None,
    bot_token: str | None = None,
    setting_repository: SettingRepository | None = None,
  ):
    super().__init__(
      chat_id=chat_id if chat_id is not None else settings.telegram.BROKER_LOG_CHAT_IDS,
      bot_token=bot_token if bot_token is not None else settings.telegram.BOT_TOKEN,
    )
    self._setting_repository = setting_repository

  def format_text(self, message_text: str) -> str:
    return _box(message_text)

  async def should_send(self) -> bool:
    if self._setting_repository is None:
      return True
    silent = await self._setting_repository.get(SILENT_SIGNAL)
    if silent == "1":
      logger.debug("SILENT_SIGNAL is enabled; skipping notification.")
      return False
    return True


class EditOutcome(Enum):
  """Result of trying to rewrite an existing broadcast message.

  A tri-state, not a bool, because the caller reacts differently to each: an
  OK edit updates the stored body, a MISSING one falls back to a fresh send
  (the message is gone from the channel and cannot be edited), and a FAILED
  one keeps the stored id and retries on the next pass — re-sending on a rate
  limit would duplicate the cycle in the chat.
  """

  OK = "OK"
  #: The message is gone or can no longer be edited — re-send to recover.
  MISSING = "MISSING"
  #: Transient failure — keep the message id and retry on the next signal.
  FAILED = "FAILED"
  #: Legacy photo messages need a caption edit even if the chart index is gone.
  NOT_TEXT = "NOT_TEXT"
  #: ``editMessageCaption`` on a message that is text: edit the text instead.
  NOT_CAPTION = "NOT_CAPTION"


class SendOutcome(Enum):
  """Result of trying to post a *new* broadcast message.

  A tri-state for the same reason :class:`EditOutcome` is one, and for a
  failure mode that cost us 40 duplicate messages in one afternoon: a
  ``ReadTimeout`` is not a failed send. The request reached Telegram, the
  message was posted, and only the *response* never came back — so the caller
  has no ``message_id`` but the chat does have the message. Re-sending such a
  cycle posts a second copy, then a third, once per dispatcher pass.

  UNKNOWN therefore means "assume it is in the chat": the caller must not send
  the same body again. FAILED is the case where Telegram answered and refused,
  so nothing was posted and a retry is safe.
  """

  OK = "OK"
  #: Telegram answered and refused, or the send never left — nothing posted.
  FAILED = "FAILED"
  #: The request timed out or the connection broke mid-flight. The message may
  #: well be in the chat; its id is simply unknown. Never re-send on this.
  UNKNOWN = "UNKNOWN"


class SendResult(NamedTuple):
  """A :class:`SendOutcome` with the ``message_id`` when there is one."""

  outcome: SendOutcome
  message_id: str | None


#: Exceptions that leave the outcome of a send genuinely unknown: the request
#: was on the wire when it broke, so Telegram may have accepted it.
_UNKNOWN_SEND_ERRORS = (
  httpx.TimeoutException,
  httpx.RemoteProtocolError,
  httpx.ReadError,
)


#: Only a confirmed absence lets a broadcast forget its message id. A refusal
#: to edit can be temporary, for example while a channel permission is missing.
_MESSAGE_GONE_MARKERS = ("message to edit not found",)

#: What ``editMessageText`` answers when the message carries media instead.
_NOT_TEXT_MARKER = "there is no text in the message to edit"
#: What ``editMessageCaption`` answers when the message is text.
_NOT_CAPTION_MARKER = "there is no caption in the message to edit"


class BroadcastNotifier:
  """Sends and edits Telegram messages for one signal-cycle broadcast.

  Distinct from :class:`Notification` because the callers on this side are
  stateful from the message's point of view: one trade cycle owns a single
  message per chat, so the send has to hand back the ``message_id`` for later
  edits, and every subsequent update rewrites that same message in place.
  Like :class:`TelegramNotification`, the body is wrapped in the same
  ``<pre>`` box so a cycle reads the same way in the chat as every other
  broker notification — except a closed trade's short bodies, which go out as
  plain text (see :func:`box_broadcast`).

  :class:`TradeCardNotifier` reuses this whole path for the per-owner trade
  card — same HTTP calls, same error classification — and only overrides what
  actually differs there: the token, the body formatting, and which errors
  count as unrecoverable.
  """

  #: Body formatting applied to every send/edit. Overridable: a trade card
  #: carries its own ``<b>`` markup and must not be boxed.
  format_text = staticmethod(box_broadcast)

  #: Errors that make a message unrecoverable for *this* channel.
  gone_markers: tuple[str, ...] = _MESSAGE_GONE_MARKERS

  #: Clock the 429 windows are measured on. A class attribute so a test can
  #: drive the windows without patching ``time.monotonic`` for every module.
  clock = staticmethod(time.monotonic)

  def __init__(self, bot_token: str | None = None) -> None:
    self.enabled = settings.telegram.ENABLED
    self.bot_token = bot_token if bot_token is not None else settings.telegram.BOT_TOKEN
    # Per chat id, the ``clock()`` reading until which Telegram asked this bot
    # to leave that chat alone (a 429's ``retry_after``). See
    # :meth:`cooldown_remaining`.
    self._cooldowns: dict[str, float] = {}

  def _api_url(self, method: str) -> str:
    return f"https://api.telegram.org/bot{self.bot_token}/{method}"

  def cooldown_remaining(self, target: ChatTarget) -> float:
    """Seconds left of the last 429's ``retry_after`` for *target*'s chat.

    While it runs every call to that chat answers FAILED without reaching
    Telegram: each request made inside the window is refused anyway and, by
    Telegram's flood control, pushes the window further out — which is how one
    admin FLAT over 55 cycles turned into minutes of 429s. FAILED is the honest
    outcome, since nothing was posted. The broadcast dispatcher reads this to
    hand a pass back without spending a delivery attempt on it.

    Kept per chat, not per bot, because Telegram's limits mostly are: a group
    takes about 20 messages a minute and a private chat about one a second.
    A window for one chat must not mute the others — a trade card is never
    retried, so a card edit refused because *another* owner's DM hit a 429
    would leave that card showing an open trade for good. Topics of one group
    share its chat id, and its limit.
    """
    key = str(target.chat_id)
    until = self._cooldowns.get(key)
    if until is None:
      return 0.0
    remaining = until - self.clock()
    if remaining <= 0:
      # Dropped once over, so a bot that DMs many owners does not keep one
      # entry per chat that ever hit a limit.
      self._cooldowns.pop(key, None)
      return 0.0
    return remaining

  def _cooling_down(self, method: str, target: ChatTarget) -> bool:
    """True, and logged at debug, when *target*'s 429 window is still open."""
    remaining = self.cooldown_remaining(target)
    if remaining <= 0:
      return False
    logger.debug(
      "Telegram %s chat_id=%s skipped — rate limited for %.1fs more",
      method,
      target.label,
      remaining,
    )
    return True

  def _note_rate_limit(self, response, target: ChatTarget) -> None:
    """Open the window a 429 asks for (``parameters.retry_after``) on *target*."""
    if getattr(response, "status_code", None) != 429:
      return
    key = str(target.chat_id)
    until = self.clock() + _retry_after(response)
    self._cooldowns[key] = max(self._cooldowns.get(key, 0.0), until)

  def _ready(self, target: ChatTarget) -> bool:
    if not self.enabled:
      logger.debug("Telegram notifications are disabled in settings.")
      return False
    if not self.bot_token or not target.chat_id:
      logger.warning("TELEGRAM_BOT_TOKEN and a chat id must be set for broadcasts.")
      return False
    return True

  def _payload(
    self, target: ChatTarget, text: str, reply_markup: dict | None = None
  ) -> dict:
    payload: dict[str, Any] = {
      "chat_id": target.chat_id,
      "text": self.format_text(text),
      "parse_mode": "HTML",
      "disable_web_page_preview": True,
    }
    if target.message_thread_id is not None:
      payload["message_thread_id"] = target.message_thread_id
    # Deliberately absent rather than null when there is no markup: the Bot API
    # *drops* a message's keyboard when the field is missing, which is how a
    # trade card loses its buttons once the trade is over.
    if reply_markup is not None:
      payload["reply_markup"] = reply_markup
    return payload

  async def send_message(
    self, target: ChatTarget, text: str, reply_markup: dict | None = None
  ) -> SendResult:
    """Post *text* to *target* and report what became of it.

    The id comes back with :attr:`SendOutcome.OK`. Everything else carries no
    id, and the outcome says whether the caller may send the same body again:
    FAILED means nothing was posted, UNKNOWN means it probably was. See
    :class:`SendOutcome` — conflating the two is what duplicates a cycle in
    the chat.

    A 200 whose body holds no ``message_id`` is UNKNOWN for the same reason:
    Telegram accepted the message, we just cannot address it afterwards.
    """
    if not self._ready(target) or self._cooling_down("sendMessage", target):
      return SendResult(SendOutcome.FAILED, None)
    try:
      async with httpx.AsyncClient(timeout=_telegram_timeout()) as client:
        response = await client.post(
          self._api_url("sendMessage"),
          json=self._payload(target, text, reply_markup),
        )
    except _UNKNOWN_SEND_ERRORS as exc:
      # Deliberately not ``logger.exception``: the traceback here is httpx
      # plumbing, and this path fires once per chat per stuck pass.
      logger.error(
        "Telegram sendMessage chat_id=%s did not answer (%s: %s) — "
        "the message may be in the chat, not re-sending",
        target.label,
        type(exc).__name__,
        exc,
      )
      return SendResult(SendOutcome.UNKNOWN, None)
    except Exception as exc:
      logger.exception(
        "Exception on Telegram sendMessage chat_id=%s: %s", target.label, exc
      )
      return SendResult(SendOutcome.FAILED, None)

    self._note_rate_limit(response, target)
    if response.status_code != 200:
      logger.error(
        "Telegram sendMessage failed chat_id=%s: %s",
        target.label,
        response.text,
      )
      return SendResult(SendOutcome.FAILED, None)
    body = _safe_json(response)
    message_id = body.get("message_id") if isinstance(body, dict) else None
    if message_id is None:
      logger.warning(
        "Telegram sendMessage chat_id=%s returned no message_id", target.label
      )
      return SendResult(SendOutcome.UNKNOWN, None)
    return SendResult(SendOutcome.OK, str(message_id))

  async def send_and_get_message_id(
    self, target: ChatTarget, text: str, reply_markup: dict | None = None
  ) -> str | None:
    """:meth:`send_message`, keeping only the id — for callers that post once.

    A trade card has no retry pass behind it, so it has nothing to do with the
    distinction :class:`SendOutcome` draws.
    """
    return (await self.send_message(target, text, reply_markup)).message_id

  async def reply_message(
    self, target: ChatTarget, reply_to_message_id: str, text: str
  ) -> SendOutcome:
    """:meth:`send_reply`, keeping only the outcome."""
    return (await self.send_reply(target, reply_to_message_id, text)).outcome

  async def send_reply(
    self,
    target: ChatTarget,
    reply_to_message_id: str,
    text: str,
    reply_markup: dict | None = None,
  ) -> SendResult:
    """Post *text* as a reply to an existing broadcast message.

    Editing a message notifies nobody: a reader who already opened the cycle
    sees the new body only if they scroll back to it. A reply does raise a
    notification and threads under the message it belongs to, which is why a
    cycle update sends both — the full body is edited in place, and a two-line
    notice points at it.

    ``allow_sending_without_reply`` keeps the notice from being lost when the
    message it answers has been deleted: it then lands as a plain message
    rather than a 400.

    Reports a :class:`SendOutcome` rather than a bool, for the reason that
    class exists: a reply whose request timed out is probably *in* the chat,
    and treating that as a failure made the next dispatcher pass post the same
    notice again. The reply's own id comes with OK, so the notice can be
    deleted with its message later. Best-effort throughout — failures never
    raise.
    """
    if not self._ready(target) or self._cooling_down("reply", target):
      return SendResult(SendOutcome.FAILED, None)
    payload = self._payload(target, text, reply_markup)
    payload["reply_to_message_id"] = reply_to_message_id
    payload["allow_sending_without_reply"] = True
    try:
      async with httpx.AsyncClient(timeout=_telegram_timeout()) as client:
        response = await client.post(self._api_url("sendMessage"), json=payload)
    except _UNKNOWN_SEND_ERRORS as exc:
      # Deliberately not ``logger.exception``: the traceback is httpx plumbing.
      logger.error(
        "Telegram reply chat_id=%s reply_to=%s did not answer (%s: %s) — "
        "the notice may be in the chat, not re-sending",
        target.label,
        reply_to_message_id,
        type(exc).__name__,
        exc,
      )
      return SendResult(SendOutcome.UNKNOWN, None)
    except Exception as exc:
      logger.exception(
        "Exception on Telegram reply chat_id=%s reply_to=%s: %s",
        target.label,
        reply_to_message_id,
        exc,
      )
      return SendResult(SendOutcome.FAILED, None)

    if response.status_code == 200:
      message_id = _safe_json(response).get("message_id")
      return SendResult(
        SendOutcome.OK, str(message_id) if message_id is not None else None
      )
    self._note_rate_limit(response, target)
    logger.error(
      "Telegram reply failed chat_id=%s reply_to=%s: %s",
      target.label,
      reply_to_message_id,
      response.text,
    )
    return SendResult(SendOutcome.FAILED, None)

  async def edit_message(
    self,
    target: ChatTarget,
    message_id: str,
    text: str,
    reply_markup: dict | None = None,
    *,
    image_png: bytes | None = None,
  ) -> EditOutcome:
    """Rewrite an already-sent broadcast message.

    Three outcomes drive different recoveries in the caller. An edit Telegram
    rejects because the body is byte-identical (``message is not modified``)
    counts as OK — it is a no-op, and calling it a failure would make a
    re-delivered signal re-post the whole cycle.

    Passing ``reply_markup=None`` also *clears* the message's buttons, since
    the field is then omitted from the payload — see :meth:`_payload`.
    """
    if not self._ready(target) or self._cooling_down("editMessageText", target):
      return EditOutcome.FAILED
    if image_png is None:
      request = {
        "json": {**self._payload(target, text, reply_markup), "message_id": message_id}
      }
    else:
      fields = {"chat_id": target.chat_id, "message_id": message_id}
      if reply_markup is not None:
        fields["reply_markup"] = json.dumps(reply_markup)
      request = self._rich_request(fields, text, image_png)
    try:
      async with httpx.AsyncClient(timeout=_telegram_timeout()) as client:
        response = await client.post(self._api_url("editMessageText"), **request)
      if response.status_code == 200:
        return EditOutcome.OK
      self._note_rate_limit(response, target)
      body = (response.text or "").lower()
      if "message is not modified" in body:
        return EditOutcome.OK
      if _NOT_TEXT_MARKER in body:
        return EditOutcome.NOT_TEXT
      logger.error(
        "Telegram editMessageText failed chat_id=%s message_id=%s: %s",
        target.label,
        message_id,
        response.text,
      )
      if any(marker in body for marker in self.gone_markers):
        return EditOutcome.MISSING
      return EditOutcome.FAILED
    except Exception as exc:
      logger.exception(
        "Exception editing Telegram message chat_id=%s message_id=%s: %s",
        target.label,
        message_id,
        exc,
      )
      return EditOutcome.FAILED

  # ── Rich broadcasts and legacy position photos ─────────────────────

  def _media_fields(self, target: ChatTarget) -> dict[str, Any]:
    """Form fields for a multipart upload: every value is a string there."""
    fields: dict[str, Any] = {"chat_id": target.chat_id}
    if target.message_thread_id is not None:
      fields["message_thread_id"] = str(target.message_thread_id)
    return fields

  def _rich_request(
    self, fields: dict[str, Any], text: str, image_png: bytes
  ) -> dict[str, Any]:
    """Make the chart a removable block, keeping the formatter's box boundaries.

    Telegram takes literal text in blocks. Decode escaped symbols once, after
    splitting the formatter's HTML, so user data cannot inject block markup.
    """
    blocks: list[dict[str, Any]] = [
      {"type": "photo", "photo": {"type": "photo", "media": "attach://chart"}}
    ]
    body = self.format_text(text)
    if body.startswith("<pre>") and body.endswith("</pre>"):
      boxes = body.removeprefix("<pre>").removesuffix("</pre>").split("</pre>\n<pre>")
      blocks.extend(
        {"type": "pre", "text": html.unescape(box.rstrip("\n"))} for box in boxes
      )
    else:
      # One block per line: nothing says a paragraph keeps its newlines, and a
      # closed body is three lines that must stay three. The ``<code>`` that
      # keeps a ``US30.cash`` from becoming a link is markup here, where
      # entity detection is off and the text is literal, so it goes.
      literal = _CODE_TAG.sub("", body)
      lines = [line for line in literal.split("\n") if line.strip()] or [""]
      blocks.extend(
        {"type": "paragraph", "text": html.unescape(line)} for line in lines
      )
    fields["rich_message"] = json.dumps(
      {"blocks": blocks, "skip_entity_detection": True}
    )
    return {"data": fields, "files": {"chart": ("chart.png", image_png, "image/png")}}

  async def send_rich_message(
    self, target: ChatTarget, image_png: bytes, text: str
  ) -> SendResult:
    """Post a chart and its body together. An unanswered upload may have landed."""
    if not self._ready(target) or self._cooling_down("sendRichMessage", target):
      return SendResult(SendOutcome.FAILED, None)
    request = self._rich_request(self._media_fields(target), text, image_png)
    try:
      async with httpx.AsyncClient(timeout=_telegram_timeout()) as client:
        response = await client.post(self._api_url("sendRichMessage"), **request)
    except (*_UNKNOWN_SEND_ERRORS, httpx.WriteError) as exc:
      logger.error(
        "Telegram sendRichMessage chat_id=%s did not answer (%s)",
        target.label,
        type(exc).__name__,
      )
      return SendResult(SendOutcome.UNKNOWN, None)
    except Exception as exc:
      logger.error(
        "Exception on Telegram sendRichMessage chat_id=%s: %s",
        target.label,
        type(exc).__name__,
      )
      return SendResult(SendOutcome.FAILED, None)
    self._note_rate_limit(response, target)
    if response.status_code != 200:
      logger.error(
        "Telegram sendRichMessage failed chat_id=%s: %s",
        target.label,
        response.status_code,
      )
      # A gateway can lose the response after Telegram accepted the upload.
      # Falling back to sendMessage in that case would post a duplicate.
      if response.status_code >= 500:
        return SendResult(SendOutcome.UNKNOWN, None)
      return SendResult(SendOutcome.FAILED, None)
    message_id = _safe_json(response).get("message_id")
    if message_id is None:
      return SendResult(SendOutcome.UNKNOWN, None)
    return SendResult(SendOutcome.OK, str(message_id))

  async def send_rich_reply(
    self,
    target: ChatTarget,
    reply_to_message_id: str,
    image_png: bytes,
    text: str,
  ) -> SendResult:
    """:meth:`send_rich_message`, threaded under the message it answers.

    What a reader asking to see a closed trade gets: the chart QTE drew and the
    body re-rendered from the stored events, in one message, under their own
    question so the answer is findable in a busy channel.

    ``allow_sending_without_reply`` for the same reason :meth:`send_reply` sets
    it: the question may be gone by the time its turn comes round, and the
    answer is still worth posting.
    """
    if not self._ready(target) or self._cooling_down("sendRichMessage", target):
      return SendResult(SendOutcome.FAILED, None)
    fields = self._media_fields(target)
    fields["reply_to_message_id"] = str(reply_to_message_id)
    fields["allow_sending_without_reply"] = "true"
    request = self._rich_request(fields, text, image_png)
    try:
      async with httpx.AsyncClient(timeout=_telegram_timeout()) as client:
        response = await client.post(self._api_url("sendRichMessage"), **request)
    except (*_UNKNOWN_SEND_ERRORS, httpx.WriteError) as exc:
      logger.error(
        "Telegram rich reply chat_id=%s did not answer (%s)",
        target.label,
        type(exc).__name__,
      )
      return SendResult(SendOutcome.UNKNOWN, None)
    except Exception as exc:
      logger.error(
        "Exception on Telegram rich reply chat_id=%s: %s",
        target.label,
        type(exc).__name__,
      )
      return SendResult(SendOutcome.FAILED, None)
    self._note_rate_limit(response, target)
    if response.status_code != 200:
      logger.error(
        "Telegram rich reply failed chat_id=%s: %s", target.label, response.status_code
      )
      return SendResult(
        SendOutcome.UNKNOWN if response.status_code >= 500 else SendOutcome.FAILED, None
      )
    message_id = _safe_json(response).get("message_id")
    if message_id is None:
      return SendResult(SendOutcome.UNKNOWN, None)
    return SendResult(SendOutcome.OK, str(message_id))

  async def delete_message(self, target: ChatTarget, message_id: str) -> bool:
    """Remove a message this bot sent. True when it is gone.

    Only ever called on the bot's **own** messages, which is what makes the
    reader lookups cost a channel no permissions: the Bot API lets a bot delete
    what it sent in a group without any admin right, while deleting somebody
    else's message needs ``can_delete_messages``. Telegram stops allowing it 48
    hours after the send.

    A failure is logged and swallowed: the worst case is an answer that
    outstays its welcome in the chat, which is not worth raising into a caller
    that has already done its job.
    """
    if not self._ready(target):
      return False
    try:
      async with httpx.AsyncClient(timeout=_telegram_timeout()) as client:
        response = await client.post(
          self._api_url("deleteMessage"),
          json={"chat_id": target.chat_id, "message_id": int(message_id)},
        )
    except Exception as exc:
      logger.warning(
        "Telegram delete chat_id=%s message_id=%s failed (%s)",
        target.label,
        message_id,
        type(exc).__name__,
      )
      return False
    if response.status_code == 200:
      return True
    # "message to delete not found" is the ordinary outcome when a reader or an
    # admin removed it first; nothing to recover.
    logger.debug(
      "Telegram delete chat_id=%s message_id=%s refused: %s",
      target.label,
      message_id,
      response.text,
    )
    return False

  async def edit_caption(
    self, target: ChatTarget, message_id: str, caption: str
  ) -> EditOutcome:
    """Rewrite the caption of a broadcast message that carries its chart.

    Photos sent before Rich Messages only support caption edits or media
    replacement. Same outcomes as :meth:`edit_message`: an
    unchanged caption is OK, a deleted message is MISSING.
    """
    if not self._ready(target) or self._cooling_down("editMessageCaption", target):
      return EditOutcome.FAILED
    payload: dict[str, Any] = {
      "chat_id": target.chat_id,
      "message_id": message_id,
      "caption": self.format_text(caption),
      "parse_mode": "HTML",
    }
    try:
      async with httpx.AsyncClient(timeout=_telegram_timeout()) as client:
        response = await client.post(self._api_url("editMessageCaption"), json=payload)
    except Exception as exc:
      logger.error(
        "Telegram editMessageCaption chat_id=%s message_id=%s raised: %s: %s",
        target.label,
        message_id,
        type(exc).__name__,
        exc,
      )
      return EditOutcome.FAILED
    if response.status_code == 200:
      return EditOutcome.OK
    self._note_rate_limit(response, target)
    body = (response.text or "").lower()
    if "message is not modified" in body:
      return EditOutcome.OK
    if _NOT_CAPTION_MARKER in body:
      return EditOutcome.NOT_CAPTION
    logger.error(
      "Telegram editMessageCaption failed chat_id=%s message_id=%s: %s",
      target.label,
      message_id,
      response.text,
    )
    if any(marker in body for marker in self.gone_markers):
      return EditOutcome.MISSING
    return EditOutcome.FAILED

  async def edit_photo(
    self, target: ChatTarget, message_id: str, image_png: bytes, caption: str
  ) -> EditOutcome:
    """Replace the picture (and caption) of a photo this bot posted.

    ``editMessageMedia`` with a fresh multipart upload — allowed on any
    non-inline message, with no time limit on a bot editing its own. The
    caption is always sent: what the API does with an omitted one is not
    documented.
    """
    if not self._ready(target) or self._cooling_down("editMessageMedia", target):
      return EditOutcome.FAILED
    fields = self._media_fields(target)
    fields["message_id"] = message_id
    fields["media"] = json.dumps(
      {
        "type": "photo",
        "media": "attach://chart",
        "caption": self.format_text(caption),
        "parse_mode": "HTML",
      }
    )
    try:
      async with httpx.AsyncClient(timeout=_telegram_timeout()) as client:
        response = await client.post(
          self._api_url("editMessageMedia"),
          data=fields,
          files={"chart": ("chart.png", image_png, "image/png")},
        )
    except Exception as exc:
      # ``type`` too: a ReadTimeout's message is empty, which is how this line
      # once logged nothing after "raised:".
      logger.error(
        "Telegram editMessageMedia chat_id=%s message_id=%s raised: %s: %s",
        target.label,
        message_id,
        type(exc).__name__,
        exc,
      )
      return EditOutcome.FAILED
    if response.status_code == 200:
      return EditOutcome.OK
    self._note_rate_limit(response, target)
    body = (response.text or "").lower()
    if "message is not modified" in body:
      return EditOutcome.OK
    logger.error(
      "Telegram editMessageMedia failed chat_id=%s message_id=%s: %s",
      target.label,
      message_id,
      response.text,
    )
    if any(marker in body for marker in self.gone_markers):
      return EditOutcome.MISSING
    return EditOutcome.FAILED


#: On top of the shared markers, a *direct message* can also become
#: unreachable because of the recipient rather than the message: they blocked
#: the bot, deleted their account, or never started it. A broadcast channel
#: recovers from MISSING by re-sending; for a DM those three mean re-sending
#: would fail too, so the card is forgotten instead.
_DM_GONE_MARKERS = _MESSAGE_GONE_MARKERS + (
  "message can't be edited",
  "message_id_invalid",
  "chat not found",
  "bot was blocked by the user",
  "user is deactivated",
  "bot can't initiate conversation",
)


class TradeCardNotifier(BroadcastNotifier):
  """Sends and edits the live trade card DM-ed to an account's owners.

  Same machinery as :class:`BroadcastNotifier` — one message owned per trade,
  handed back by id and rewritten in place — with three differences that all
  follow from the audience:

  * **The bot-service token.** A user can only be messaged by the bot they
    started, which is the bot service's, not the broker's send-only bot. It is
    also what makes the card interactive: buttons on a message sent with this
    token produce callback queries the bot service is already polling for.
  * **No ``<pre>`` box.** A card carries its own ``<b>`` markup and a keyboard;
    boxing it would render the whole thing as preformatted text.
  * **Wider "gone" errors.** See :data:`_DM_GONE_MARKERS`.

  Silently no-ops when Telegram is disabled or the token is unset, so a
  deployment that doesn't share the bot token simply never posts cards.
  """

  format_text = staticmethod(lambda text: text)
  gone_markers = _DM_GONE_MARKERS

  def __init__(self, bot_token: str | None = None) -> None:
    super().__init__(
      bot_token=bot_token
      if bot_token is not None
      else settings.telegram.SERVICE_BOT_TOKEN
    )

  def _ready(self, target: ChatTarget) -> bool:
    if not self.enabled:
      logger.debug("Telegram notifications are disabled in settings.")
      return False
    if not self.bot_token or not target.chat_id:
      logger.warning("BOT_TELEGRAM_TOKEN and a chat id must be set for trade cards.")
      return False
    return True


class BroadcastReplyNotifier(BroadcastNotifier):
  """Answers a reader who asked about a broadcast by mentioning the bot.

  Two differences from :class:`BroadcastNotifier`, both following from who is
  being answered:

  * **The bot-service token.** The mention was aimed at the bot people actually
    talk to, and only that bot can delete its own answer later or hand a button
    press back to the polling loop — a keyboard sent with the broker's
    send-only token would produce callback queries nobody is listening for.
  * **No ``<pre>`` box.** The answer composes its own markup: a looked-up trade
    is boxed exactly as the channel boxes it, while the signal list is a table
    that brings its own box. Boxing again would nest one inside the other.

  Silently no-ops when Telegram is disabled or the token is unset, like the
  trade cards do, so a deployment that does not share the bot token simply
  never answers a mention.
  """

  format_text = staticmethod(lambda text: text)
  gone_markers = _DM_GONE_MARKERS

  def __init__(self, bot_token: str | None = None) -> None:
    super().__init__(
      bot_token=bot_token
      if bot_token is not None
      else settings.telegram.SERVICE_BOT_TOKEN
    )

  def _ready(self, target: ChatTarget) -> bool:
    if not self.enabled:
      logger.debug("Telegram notifications are disabled in settings.")
      return False
    if not self.bot_token or not target.chat_id:
      logger.warning(
        "BOT_TELEGRAM_TOKEN and a chat id must be set for broadcast replies."
      )
      return False
    return True


#: Cooldown used when a 429 carries no readable ``retry_after``.
_DEFAULT_RETRY_AFTER_SECONDS = 5.0
#: Upper bound on one cooldown, so a garbled ``retry_after`` cannot mute the
#: broadcast for hours; a longer real window simply reopens on the next 429.
_MAX_RETRY_AFTER_SECONDS = 300.0


def _retry_after(response) -> float:
  """Seconds a 429 asks the bot to wait, from ``parameters.retry_after``."""
  try:
    body = response.json()
    value = float(body["parameters"]["retry_after"])
  except Exception:
    return _DEFAULT_RETRY_AFTER_SECONDS
  if value <= 0:
    return _DEFAULT_RETRY_AFTER_SECONDS
  return min(value, _MAX_RETRY_AFTER_SECONDS)


def _safe_json(response) -> dict:
  """Best-effort JSON parse of a Bot API response's ``result`` object."""
  try:
    body = response.json()
  except Exception:
    return {}
  result = body.get("result") if isinstance(body, dict) else None
  return result if isinstance(result, dict) else {}


class QueuedNotifier:
  """Wraps a :class:`Notifier` so sending never blocks the caller.

  ``api.telegram.org`` is throttled or filtered on plenty of networks: the TCP
  connection is accepted and then no response arrives, so a send sits there for
  the whole ``TELEGRAM_HTTP_TIMEOUT`` before failing with
  ``httpx.ReadTimeout``. On the signal path that delay is not cosmetic — the
  JetStream ``SignalWorker`` processes envelopes one at a time, so every
  further signal's fan-out to the trading workers waits behind a notification
  nobody is reading yet.

  ``send_message`` therefore only queues the text and returns; a single
  background task performs the real sends, in order, at whatever pace Telegram
  allows. The queue is bounded — under a long outage the oldest text is worth
  more than an unbounded backlog, so a full queue drops the message with a
  warning rather than blocking the pipeline it was meant to stay out of.
  """

  def __init__(self, inner: Notifier, *, maxsize: int = 200) -> None:
    self._inner = inner
    self._queue: asyncio.Queue[tuple[str, str | None]] = asyncio.Queue(maxsize=maxsize)
    self._task: asyncio.Task[None] | None = None

  @property
  def pending(self) -> int:
    return self._queue.qsize()

  async def start(self) -> None:
    """Launch the drain task; safe to call once per app lifetime."""
    if self._task is not None and not self._task.done():
      return
    self._task = asyncio.create_task(self._worker(), name="queued-notifier")

  async def stop(self, drain_timeout: float = 3.0) -> None:
    """Give the backlog a short grace period to flush, then cancel."""
    if self._task is None:
      return
    try:
      await asyncio.wait_for(self._queue.join(), timeout=drain_timeout)
    except asyncio.TimeoutError:
      logger.warning(
        "Notification queue still holds %d message(s) at shutdown", self.pending
      )
    self._task.cancel()
    try:
      await self._task
    except asyncio.CancelledError:
      pass
    self._task = None

  async def send_message(self, message_text: str, chat_id: str | None = None) -> bool:
    """Queue *message_text*. Returns False only when the backlog is full."""
    try:
      self._queue.put_nowait((message_text, chat_id))
    except asyncio.QueueFull:
      logger.warning(
        "Notification queue full (%d) — dropping message", self._queue.maxsize
      )
      return False
    return True

  async def _worker(self) -> None:
    while True:
      message_text, chat_id = await self._queue.get()
      try:
        await self._inner.send_message(message_text, chat_id)
      except asyncio.CancelledError:
        raise
      except Exception:
        # send_message already logs its own failures; never let one kill the
        # drain task, or notifications stop silently for the whole process.
        pass
      finally:
        self._queue.task_done()


# ── Telegram error-log hook ────────────────────────────────────────────────

# Loggers whose records must never be forwarded, to avoid an infinite
# send → fail → log error → send loop. Both the notification path and the log
# handler below live under this module's logger name.
_EXCLUDED_PREFIXES = ("broker.services.notification_service",)

_QUEUE_MAXSIZE = 100


class TelegramLogNotification(TelegramNotification):
  """Telegram channel dedicated to forwarded error logs.

  Targets the private log chat/bot when ``TELEGRAM_LOG_*`` is configured, and
  otherwise falls back to the shared management chat/bot."""

  def __init__(self) -> None:
    super().__init__(
      chat_id=settings.telegram.LOG_CHAT_ID or settings.telegram.BROKER_LOG_CHAT_IDS,
      bot_token=settings.telegram.LOG_BOT_TOKEN or settings.telegram.BOT_TOKEN,
    )

  def format_text(self, message_text: str) -> str:
    """Escape before boxing: a forwarded log line is arbitrary text.

    Every other channel's body is markup the formatter wrote on purpose, but a
    traceback is not — an exception repr such as ``<class 'asyncpg.Error'>``
    parses as an HTML start tag and Telegram rejects the whole message, which
    loses exactly the alert that was worth forwarding.
    """
    return _box(html.escape(message_text))


class _RecursionFilter(logging.Filter):
  """Drop records emitted by the Telegram send path itself."""

  def filter(self, record: logging.LogRecord) -> bool:
    return not record.name.startswith(_EXCLUDED_PREFIXES)


class TelegramLogHandler(logging.Handler):
  """Logging handler that forwards ERROR+ records to the management chat."""

  def __init__(self) -> None:
    super().__init__(level=logging.ERROR)
    self.addFilter(_RecursionFilter())
    self.setFormatter(
      logging.Formatter(
        fmt="[BROKER]\n%(levelname)s | %(name)s\n%(message)s",
      )
    )
    self._loop: asyncio.AbstractEventLoop | None = None
    self._queue: asyncio.Queue[str] | None = None
    self._task: asyncio.Task[None] | None = None
    # message -> monotonic timestamp of last forward, for dedup.
    self._recent: dict[str, float] = {}

  # ── lifecycle (called from the app lifespan) ─────────────────────
  def start(self, loop: asyncio.AbstractEventLoop) -> None:
    """Bind the running event loop and launch the background worker."""
    self._loop = loop
    if self._queue is None:
      self._queue = asyncio.Queue(maxsize=_QUEUE_MAXSIZE)
    if self._task is None or self._task.done():
      self._task = loop.create_task(self._worker())

  async def stop(self) -> None:
    """Cancel the worker task cleanly."""
    if self._task is not None:
      self._task.cancel()
      try:
        await self._task
      except asyncio.CancelledError:
        pass
      self._task = None

  # ── logging.Handler API ──────────────────────────────────────────
  def emit(self, record: logging.LogRecord) -> None:
    try:
      loop = self._loop
      if loop is None or loop.is_closed():
        return  # not started yet (or shut down) — nothing to forward to

      message = self.format(record)
      if self._is_duplicate(message):
        return

      loop.call_soon_threadsafe(self._enqueue, message)
    except Exception:  # pragma: no cover — handlers must never raise
      self.handleError(record)

  # ── internals ────────────────────────────────────────────────────
  def _is_duplicate(self, message: str) -> bool:
    """Return True if *message* was forwarded within the dedup window."""
    window = settings.telegram.LOG_DEDUP_WINDOW
    now = time.monotonic()
    # Prune stale entries so the dict cannot grow unbounded.
    self._recent = {msg: ts for msg, ts in self._recent.items() if now - ts < window}
    if message in self._recent:
      return True
    self._recent[message] = now
    return False

  def _enqueue(self, message: str) -> None:
    """Push onto the queue from within the event loop thread; drop if full."""
    if self._queue is None:
      return
    try:
      self._queue.put_nowait(message)
    except asyncio.QueueFull:
      pass  # under an error storm, dropping is preferable to blocking

  async def _worker(self) -> None:
    assert self._queue is not None
    notifier = TelegramLogNotification()
    while True:
      message = await self._queue.get()
      try:
        await notifier.send_message(f"{em.ERROR_ALERT} {message}")
      except Exception:
        # Never surface failures back through logging (would risk recursion)
        # and never let the worker die.
        pass
      finally:
        self._queue.task_done()


# Shared singleton: every logger forwards through one queue/worker.
telegram_log_handler = TelegramLogHandler()
