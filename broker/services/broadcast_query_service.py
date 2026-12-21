"""
broker/services/broadcast_query_service.py — reader lookups, one at a time.

A reader who mentions the bot under a broadcast (``@bot signal <id>``,
``@bot signals [SYMBOL]``) is not answered on the request that carried the
question. The bot posts it to ``POST /v1/telegram/broadcast/queries``, which
verifies and publishes it on core NATS ``BROADCAST_QUERY.<broadcast_chat_id>``,
and :class:`BroadcastQueryConsumer` answers them in turn.

**Why a queue rather than answering in the request.** The broker runs one
uvicorn worker and one database pool of fifteen connections, shared by the
webhook path, the JetStream consumers and the broadcast dispatcher. A busy
channel can produce questions far faster than a reader can read answers, and
fifty of them answered concurrently is fifty connection checkouts competing
with the dispatcher for the pool. Draining them one at a time bounds that at
one, whatever the channel does — the queue exists to cap concurrency, not to
make anything faster.

**Why core NATS and not JetStream.** A lookup is interactive and its answer is
deleted from the chat after ``BROADCAST_REPLY_TTL_SECONDS``. A durable backlog
would keep answering a burst long after it ended, each answer landing in front
of somebody who stopped waiting — so a question that could not be served while
it was being asked is dropped, which is also why every envelope carries its own
deadline (:meth:`BroadcastQuery.is_stale`). Nothing here is redelivered and
nothing survives a restart, on purpose.

**What it may read.** Every query is scoped to ``broadcast_chat_id``, resolved
by the API from the operator's allow-list and never from anything a reader
typed. The repository has no unscoped form of either lookup, the body is
rendered for the PUBLIC audience only, and no worker rows are loaded at all —
so a reader cannot be shown the strategy name, the worker table or a position's
detail even by accident.

**It commands nothing.** Like the drill and the chart consumers, this service is
handed no publisher and no signal repository: it holds nothing that could reach
a worker.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from typing import Optional

from nats.aio.subscription import Subscription
from pydantic import ValidationError

from broker.constants import (
  BROADCAST_REPLY_TTL_SECONDS,
  NOTIFICATION_INCLUDE_SIGNAL_RAW,
  NOTIFICATION_TIMEZONE_KEY,
)
from broker.helpers.broadcast_reply_format import (
  format_signal_list,
  format_signal_list_keyboard,
)
from broker.helpers.message_formatter import format_broadcast_message
from broker.interfaces import BroadcastMessageRepository, SettingRepository
from broker.logger import get_logger
from broker.nats import BROADCAST_QUERY_SUBJECT_FILTER, NatsClient, nats_client
from broker.schemas.broadcast_query_schema import BroadcastQuery
from broker.services.notification_service import (
  ChatTarget,
  SendOutcome,
  SendResult,
  box_broadcast,
)

log = get_logger(__name__)


def utcnow() -> datetime:
  """The clock a question's deadline is measured against.

  A function rather than an inline ``datetime.now`` so a test can hold the clock
  still and prove that a question queued behind others is shed instead of
  answered late. :meth:`BroadcastQuery.is_stale` takes the moment as an
  argument for the same reason.
  """
  return datetime.now(timezone.utc)


class BroadcastQueryConsumer:
  """Drains ``BROADCAST_QUERY.>`` and answers each question in the chat."""

  def __init__(
    self,
    *,
    repository: BroadcastMessageRepository,
    setting_repository: SettingRepository,
    notifier,
    charts=None,
    connection: NatsClient | None = None,
  ) -> None:
    self._repository = repository
    self._settings = setting_repository
    # A BroadcastReplyNotifier: sends with the bot-service token, so the
    # keyboard it attaches produces callback queries the bot already polls for
    # and the answer is the bot's own message to delete later.
    self._notifier = notifier
    self._charts = charts
    self._conn = connection or nats_client
    self._sub: Optional[Subscription] = None
    # nats-py awaits a subscription's callback per message, so questions are
    # already handled in turn; the lock states that out loud and keeps it true
    # if the subscription is ever given a pending-message limit or a second
    # subject.
    self._lock = asyncio.Lock()
    # Deletion timers for answers already posted. Held so shutdown can cancel
    # them instead of leaving tasks on a closing loop; a restart in between
    # simply leaves that answer in the chat, which is the mildest possible
    # failure and not worth a table to prevent.
    self._deletions: set[asyncio.Task] = set()

  async def start(self) -> None:
    """Subscribe to the query subject on the shared core-NATS connection."""
    self._sub = await self._conn.nc.subscribe(
      BROADCAST_QUERY_SUBJECT_FILTER, cb=self.handle_query
    )
    log.info(
      "NATS broadcast query listener subscribed to '%s' (reads only, one at a time)",
      BROADCAST_QUERY_SUBJECT_FILTER,
    )

  async def stop(self) -> None:
    """Unsubscribe and drop any answer still waiting to be deleted."""
    if self._sub is not None:
      try:
        await self._sub.unsubscribe()
      except Exception as exc:
        log.warning("Failed to unsubscribe broadcast query listener: %s", exc)
      self._sub = None
    for task in list(self._deletions):
      task.cancel()
    self._deletions.clear()
    log.info("NATS broadcast query listener stopped.")

  async def handle_query(self, msg) -> None:
    """Answer one question. Never raises into nats-py.

    A failure here loses one answer and nothing else: core NATS has no
    redelivery to protect, the reader can ask again, and raising would take the
    subscription down and with it every other reader's lookups.
    """
    query = self._parse(msg)
    if query is None:
      return

    if self._shed(query, "on arrival"):
      return

    async with self._lock:
      # Checked again, and this is the check that matters. The first one only
      # sees how long the question waited in NATS; this one sees how long it
      # waited behind the other answers, which is the wait the lock creates and
      # the only one that grows under the burst the deadline exists for. Fifty
      # questions at a second and a half each would otherwise all pass the
      # arrival check together and be answered up to a minute past their
      # deadline — a chart posted to somebody who left.
      if self._shed(query, "before answering"):
        return
      try:
        if query.kind == "signal":
          await self._answer_signal(query)
        else:
          await self._answer_list(query)
      except Exception as exc:
        log.exception(
          "Failed to answer broadcast query kind=%s chat_id=%s: %s",
          query.kind,
          query.broadcast_chat_id,
          exc,
        )

  def _shed(self, query: BroadcastQuery, when: str) -> bool:
    """Whether this question has waited longer than its answer is worth."""
    if not query.is_stale(now=utcnow()):
      return False
    log.info(
      "broadcast query dropped as stale %s kind=%s chat_id=%s asked_at=%s",
      when,
      query.kind,
      query.broadcast_chat_id,
      query.asked_at.isoformat(),
    )
    return True

  # ── Steps ──────────────────────────────────────────────────────────

  def _parse(self, msg) -> BroadcastQuery | None:
    """The envelope as a :class:`BroadcastQuery`, or None with a reason logged."""
    try:
      raw = json.loads(msg.data.decode())
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
      log.error("Broadcast query on %s: malformed JSON: %s", msg.subject, exc)
      return None
    try:
      return BroadcastQuery.model_validate(raw)
    except ValidationError as exc:
      log.error("Broadcast query on %s rejected: %s", msg.subject, exc)
      return None

  async def _answer_signal(self, query: BroadcastQuery) -> None:
    """Post one trade back: the public body, with its chart when there is one."""
    if not query.signal_uxid:
      return
    view = await self._repository.find_cycle_for_chat(
      query.broadcast_chat_id, query.signal_uxid
    )
    if view is None:
      # The same answer whether the trade does not exist or belongs to another
      # chat, deliberately: which ids exist elsewhere is not something this
      # tells a reader it will not answer for.
      await self._post(
        query,
        f"🔍 No broadcast in this channel carries signal "
        f"<code>{query.signal_uxid}</code>.",
      )
      return

    body = await self._render(view)
    image = await self._chart(view)
    if image is not None:
      result = await self._post(query, body, image_png=image.png)
      if result.outcome == SendOutcome.OK:
        return
      # A rich message Telegram refused still has a body worth posting; one it
      # may have accepted does not, or the reader gets the trade twice.
      if result.outcome != SendOutcome.FAILED:
        return
    await self._post(query, body)

  async def _answer_list(self, query: BroadcastQuery) -> None:
    """Post, or rewrite, one page of the trades this chat was sent."""
    records, total = await self._repository.list_cycles_for_chat(
      query.broadcast_chat_id,
      symbol=query.symbol,
      limit=query.limit,
      offset=query.offset,
    )
    text = format_signal_list(
      records, total=total, offset=query.offset, symbol=query.symbol
    )
    keyboard = format_signal_list_keyboard(
      records,
      total=total,
      offset=query.offset,
      limit=query.limit,
      symbol=query.symbol,
    )

    if query.edit_message_id is not None:
      # Paging rewrites the message the buttons are on, so turning five pages
      # leaves one message in the channel rather than five. Its deletion timer
      # was set when it was first posted and is not extended: the fifteen
      # minutes are counted from the answer, not from the last time it was read.
      await self._notifier.edit_message(
        self._target(query),
        str(query.edit_message_id),
        text,
        keyboard,
      )
      return

    await self._post(query, text, reply_markup=keyboard)

  async def _render(self, view) -> str:
    """The cycle's PUBLIC body, whole, however the trade ended.

    ``compact_closed=False`` because the message in the channel was cut down on
    purpose and the detail it shed is exactly what is being asked for;
    ``include_meta=False`` and no workers because this goes to a channel, not to
    an operator.
    """
    values = await self._settings.get_many(
      [NOTIFICATION_TIMEZONE_KEY, NOTIFICATION_INCLUDE_SIGNAL_RAW]
    )
    # Boxed here rather than by the notifier, which formats nothing: the list
    # table brings its own ``<pre>`` and would end up nested. A trade read back
    # has to look like the trade in the channel, so it goes through the very
    # same boxing the dispatcher applies.
    return box_broadcast(
      format_broadcast_message(
        view.message,
        workers=[],
        timezone_offset=values.get(NOTIFICATION_TIMEZONE_KEY),
        include_raw=False,
        include_meta=False,
        compact_closed=False,
      )
    )

  async def _chart(self, view):
    """The cycle's chart, read off disk without blocking the loop.

    ``read_bytes`` is a blocking call on a file of about seventy kilobytes, and
    this loop is also running the webhook and the dispatcher — so it goes to a
    thread. A missing or unreadable chart is not an error: the body is complete
    without it.
    """
    if self._charts is None:
      return None
    message = view.message
    try:
      return await asyncio.to_thread(
        self._charts.latest,
        message.symbol,
        message.strategy,
        message.signal_uxid,
      )
    except Exception as exc:
      log.warning(
        "Could not read the chart for signal_uxid=%s: %s", message.signal_uxid, exc
      )
      return None

  async def _post(
    self,
    query: BroadcastQuery,
    text: str,
    *,
    reply_markup: dict | None = None,
    image_png: bytes | None = None,
  ) -> SendResult:
    """Post one answer **threaded under the message that asked for it**, and
    arm its deletion.

    Every answer replies to the mention it answers. A broadcast channel is busy
    and the answer arrives a moment later than the question, so an unthreaded
    message would land somewhere below it with nothing saying which reader it is
    for — and two readers asking at once would get two answers nobody could pair
    up. The reply also survives the question being deleted
    (``allow_sending_without_reply``), so it degrades to a plain message rather
    than to nothing.

    A question with no message to reply to — the endpoint allows one, even
    though neither of the bot's own paths produces it — is posted plainly. The
    id is deliberately **not** stringified into the payload as ``""`` in that
    case: Telegram rejects an empty ``reply_to_message_id`` outright, which
    would turn a missing thread into a missing answer.
    """
    target = self._target(query)
    reply_to = query.reply_to_message_id

    if image_png is not None:
      result = (
        await self._notifier.send_rich_reply(target, str(reply_to), image_png, text)
        if reply_to is not None
        else await self._notifier.send_rich_message(target, image_png, text)
      )
    elif reply_to is not None:
      result = await self._notifier.send_reply(
        target, str(reply_to), text, reply_markup
      )
    else:
      result = await self._notifier.send_message(target, text, reply_markup)

    if result.outcome == SendOutcome.OK and result.message_id:
      self._schedule_deletion(query, result.message_id)
    return result

  @staticmethod
  def _target(query: BroadcastQuery) -> ChatTarget:
    return ChatTarget(query.reply_chat_id, query.reply_thread_id)

  def _schedule_deletion(self, query: BroadcastQuery, message_id: str) -> None:
    """Delete this answer in ``BROADCAST_REPLY_TTL_SECONDS``.

    Only the bot's own answer, never the question: removing somebody else's
    message needs ``can_delete_messages`` in the group, and the point of this
    feature is that it asks the channel for no rights at all. Telegram allows a
    bot to delete what it sent for 48 hours, far longer than this waits.
    """
    task = asyncio.create_task(self._delete_later(query, message_id))
    self._deletions.add(task)
    task.add_done_callback(self._deletions.discard)

  async def _delete_later(self, query: BroadcastQuery, message_id: str) -> None:
    try:
      await asyncio.sleep(BROADCAST_REPLY_TTL_SECONDS)
      await self._notifier.delete_message(self._target(query), message_id)
    except asyncio.CancelledError:
      raise
    except Exception as exc:
      log.debug("Could not delete answer message_id=%s: %s", message_id, exc)


class BroadcastQueryPublisher:
  """Puts one verified question on the queue. Holds no database handle.

  Separate from the consumer because it runs in the request path: the HTTP
  endpoint the bot calls does the token check and the allow-list lookup, then
  publishes and answers at once. Nothing else happens on that request, which is
  what keeps a burst of mentions off the pool the webhook shares.
  """

  def __init__(self, connection: NatsClient | None = None) -> None:
    self._conn = connection or nats_client

  async def publish(self, query: BroadcastQuery) -> bool:
    """True when NATS took the question. False is answered to the bot as 503."""
    subject = f"BROADCAST_QUERY.{query.broadcast_chat_id}"
    try:
      await self._conn.nc.publish(
        subject, query.model_dump_json(exclude_none=True).encode()
      )
    except Exception as exc:
      log.error("Failed to queue broadcast query on %s: %s", subject, exc)
      return False
    log.debug(
      "broadcast query queued kind=%s chat_id=%s telegram_user_id=%s",
      query.kind,
      query.broadcast_chat_id,
      query.telegram_user_id,
    )
    return True
