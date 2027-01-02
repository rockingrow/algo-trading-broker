"""
broker/services/broadcast_chat_delivery.py — One cycle's message in one chat.

Sends it, edits it in place and posts the reply notice under it, then records on the
chat's row what the chat now shows. Which chats, which body and when are the
dispatcher's business (:mod:`broker.services.broadcast_dispatcher`).
"""

from __future__ import annotations

import logging
import uuid
from typing import NamedTuple

from broker.interfaces import BroadcastCycleView, BroadcastMessageRepository
from broker.logger import get_logger
from broker.schemas.core import BroadcastAudienceEnum
from broker.services.broadcast_charts import CycleCharts
from broker.services.chart_service import (
  RICH_ATTACHMENT_PREFIX,
  UNKNOWN_ATTACHMENT,
  ChartImage,
)
from broker.services.notification_service import (
  BroadcastNotifier,
  ChatTarget,
  EditOutcome,
  SendOutcome,
  SendResult,
)

log = get_logger(__name__)

#: ``broadcast_message_chats.last_error`` of a chat whose body landed but whose
#: reply notice a 429 held back: the one case retried without a new event.
NOTICE_RATE_LIMITED = "notice rate limited"
#: Same, for a notice refused for any other reason; it waits for the next event.
NOTICE_REFUSED = "notice refused"


def raw_chat_id(chat: ChatTarget) -> str:
  """The setting entry that produced *chat* — the persistent key for a chat row."""
  if chat.message_thread_id is None:
    return chat.chat_id
  return f"{chat.chat_id}_{chat.message_thread_id}"


class _Announced(NamedTuple):
  """What one run of reply notices left behind in a chat."""

  #: The chat's new ``notified_event_count``.
  count: int
  #: Ids of the replies posted, recorded on the chat row so an operator can
  #: find them in the chat and the public ones can be deleted a day later.
  message_ids: list[str]


class ChatDelivery:
  """Brings one chat's message up to date, and says whether it is."""

  def __init__(
    self,
    *,
    repository: BroadcastMessageRepository,
    notifier: BroadcastNotifier,
    charts: CycleCharts,
  ) -> None:
    self._repository = repository
    self._notifier = notifier
    self._charts = charts

  async def deliver(
    self,
    *,
    record_id: uuid.UUID,
    audience: BroadcastAudienceEnum,
    chat: ChatTarget,
    text: str,
    seq: int,
    notices: list[str | None],
    existing,
    notify_enabled: bool = True,
    edit_only: bool = False,
    replace_missing: bool = True,
    view: BroadcastCycleView | None = None,
    caption: str | None = None,
    image: ChartImage | None = None,
    attached: str | None = None,
  ) -> bool:
    """Edit this chat's message, or send it a new one when there is none.

    Rich Messages carry the full body alongside the chart. Only an existing
    photo needs the shorter *caption*. The index records the chart per chat.

    Only an edit that reports the message as *gone* (deleted from the channel)
    falls back to a fresh send — a cycle that can no longer be updated is worth
    one new message rather than going silent for the rest of the trade. A
    transient failure keeps the stored id and retries on the next pass instead,
    which is what stops a rate limit from littering the chat with duplicate
    copies of the cycle.

    A *new* send that Telegram never answered is the same hazard from the
    other end: there is no id to store, yet the message is probably in the
    chat. That body is marked delivered rather than sent again — see
    :class:`SendOutcome`.

    An edit that lands also posts a reply notice for every event this chat has
    not been told about yet: the edit alone changes the message silently, so a
    reader who saw the trade open would otherwise never learn that it hit TP1
    or closed. ``notify_enabled`` is this audience's reply-notify setting —
    when it is off, notices are still tracked as delivered (see
    ``_notify_updates``) but nothing is sent. ``edit_only`` is a cycle past its
    deadline or cleaned by an operator: a chat with no message gets none, and a
    message that turns out to be gone is not replaced. ``replace_missing`` is the
    second half on its own, False once the deadline has passed even with the
    feature switched off.
    """
    if existing is not None and (existing.delivered_seq or 0) >= seq:
      # Another dispatcher (or an earlier pass) already showed this chat a body
      # at least this new. Sending again would risk replacing it with an older
      # render — but a reply notice that pass could not post is still owed.
      return await self._catch_up_notices(
        record_id=record_id,
        audience=audience,
        chat=chat,
        existing=existing,
        notices=notices,
        notify_enabled=notify_enabled,
      )

    stored_chat_id = raw_chat_id(chat)
    message_id = getattr(existing, "message_id", None)
    if edit_only and not message_id:
      return True

    if message_id:
      outcome, text, now_carries = await self.edit(
        chat, message_id, text, caption=caption, image=image, attached=attached
      )
      if outcome is EditOutcome.OK:
        if now_carries is not None and view is not None and self._charts.enabled():
          await self._charts.mark_attached(view, stored_chat_id, now_carries)
        if (
          view is not None
          and image is not None
          and not image.is_attached(
            now_carries if now_carries is not None else attached
          )
          and not edit_only
        ):
          # The body succeeded. Once delivered_seq advances there may
          # never be another broadcast pass to retry a refused early exit.
          self._charts.retry(view)
        announced = await self._notify_updates(
          chat=chat,
          message_id=message_id,
          notices=notices,
          already_notified=getattr(existing, "notified_event_count", None),
          enabled=notify_enabled,
        )
        await self._repository.upsert_chat(
          record_id,
          audience=audience,
          chat_id=stored_chat_id,
          message_id=message_id,
          message=text,
          delivered_seq=seq,
          notified_event_count=announced.count,
          notice_message_ids=announced.message_ids,
          last_error=self._notice_error(chat, announced.count, len(notices)),
        )
        return self._notices_settled(chat, announced.count, len(notices))
      if outcome is not EditOutcome.MISSING:
        log.log(
          self.failure_level(chat),
          "Broadcast edit failed chat_id=%s message_id=%s — retrying next pass",
          chat.label,
          message_id,
        )
        # message_id=None leaves the stored id untouched (see upsert_chat), so
        # the retry edits the same message rather than posting a new one.
        await self._repository.upsert_chat(
          record_id,
          audience=audience,
          chat_id=stored_chat_id,
          message_id=None,
          message=None,
          last_error="edit failed",
        )
        return False
      # Telegram no longer has it: somebody deleted it by hand. Recorded before
      # anything else, because the id and the state have to agree — a row still
      # naming a dead id would keep the chat on the next clean run's list.
      if not await self._repository.mark_chat_message_gone(
        record_id, chat_id=stored_chat_id
      ):
        return False
      if edit_only or not replace_missing:
        return True
      log.warning(
        "Broadcast message gone chat_id=%s message_id=%s — resending",
        chat.label,
        message_id,
      )

    sent_rich = False
    if image is not None:
      outcome, new_message_id = await self._notifier.send_rich_message(
        chat, image.png, text
      )
      sent_rich = outcome is not SendOutcome.FAILED
      if outcome is SendOutcome.FAILED:
        # Only an explicit refusal makes a second send safe.
        log.log(
          self.failure_level(chat),
          "Rich broadcast refused chat_id=%s — posting text",
          chat.label,
        )
    if not sent_rich:
      outcome, new_message_id = await self._send(chat, text)
    if outcome is SendOutcome.OK and new_message_id and view is not None:
      if sent_rich and image is not None:
        await self._charts.mark_attached(view, stored_chat_id, image.rich_attachment)
      elif attached:
        # A fresh text message replaced a photo that was deleted: it carries
        # nothing yet, so its edits go back to editMessageText.
        await self._charts.mark_attached(view, stored_chat_id, "")
      if image is not None and not sent_rich:
        self._charts.retry(view)
    if outcome is SendOutcome.UNKNOWN:
      # Telegram never answered, so there is no message id — but the message
      # is very likely in the chat already. Sending this body again would post
      # a visible duplicate on every pass, which is exactly what happened on
      # 2026-11-03: one stuck cycle became forty copies. ``delivered_seq`` is
      # advanced instead, so the guard at the top of this method treats this
      # body as shown; a genuinely newer event still gets its own message.
      await self._repository.upsert_chat(
        record_id,
        audience=audience,
        chat_id=stored_chat_id,
        message_id=None,
        message=text,
        delivered_seq=seq,
        notified_event_count=len(notices),
        last_error="send outcome unknown",
      )
      log.warning(
        "Broadcast send unanswered chat_id=%s — assuming it landed, not re-sending",
        chat.label,
      )
      return False
    if new_message_id is None:
      await self._repository.upsert_chat(
        record_id,
        audience=audience,
        chat_id=stored_chat_id,
        message_id=None,
        message=None,
        last_error="send failed",
      )
      log.log(self.failure_level(chat), "Broadcast send failed chat_id=%s", chat.label)
      return False

    await self._repository.upsert_chat(
      record_id,
      audience=audience,
      chat_id=stored_chat_id,
      message_id=new_message_id,
      message=text,
      delivered_seq=seq,
      # The message that just went out already shows the whole cycle, so
      # nothing about it is owed a notice.
      notified_event_count=len(notices),
    )
    return True

  async def edit(
    self,
    chat: ChatTarget,
    message_id: str,
    text: str,
    *,
    caption: str | None,
    image: ChartImage | None,
    attached: str | None,
    chart_only: bool = False,
  ) -> tuple[EditOutcome, str, str | None]:
    """Return the outcome, displayed body and index change (empty clears it).

    A Rich Message edit replaces all blocks, including an unchanged chart.
    Only use editMessageMedia after Telegram confirms a legacy photo. A stale
    index must never turn a removable chart into a permanent photo. A chart
    retry leaves the previous body alone on failure, while a delivery can
    still advance the body and schedule another chart attempt.
    """
    legacy = bool(attached and not attached.startswith(RICH_ATTACHMENT_PREFIX))
    if image is not None and (not legacy or attached != image.name):
      outcome = await self._notifier.edit_message(
        chat, message_id, text, image_png=image.png
      )
      if outcome is EditOutcome.OK:
        return outcome, text, image.rich_attachment
      if outcome is EditOutcome.NOT_TEXT and caption is not None:
        legacy = True
        outcome = await self._notifier.edit_photo(chat, message_id, image.png, caption)
        if outcome is EditOutcome.OK:
          return outcome, caption, image.name
      if outcome is EditOutcome.MISSING or chart_only:
        return outcome, text, None
      log.log(
        self.failure_level(chat),
        "Chart refused chat_id=%s message_id=%s — updating the body only",
        chat.label,
        message_id,
      )
    if caption is not None and legacy:
      outcome = await self._notifier.edit_caption(chat, message_id, caption)
      if outcome is not EditOutcome.NOT_CAPTION:
        known_photo = attached and not attached.startswith(RICH_ATTACHMENT_PREFIX)
        return outcome, caption, None if known_photo else UNKNOWN_ATTACHMENT
    outcome = await self._notifier.edit_message(chat, message_id, text)
    if outcome is EditOutcome.NOT_TEXT:
      if caption is None:
        return EditOutcome.FAILED, text, None
      outcome = await self._notifier.edit_caption(chat, message_id, caption)
      return outcome, caption, UNKNOWN_ATTACHMENT
    return outcome, text, "" if attached else None

  async def _catch_up_notices(
    self,
    *,
    record_id: uuid.UUID,
    audience: BroadcastAudienceEnum,
    chat: ChatTarget,
    existing,
    notices: list[str | None],
    notify_enabled: bool,
  ) -> bool:
    """Post the reply notices owed to a chat that already shows the body.

    An edit that lands moves ``delivered_seq`` forward even when the reply
    notice after it is refused (a 429 between the two calls), and from then on
    ``deliver`` sees the chat as up to date. This is the retry for that
    notice; :meth:`_notices_settled` decides whether one still owed holds the
    entry.

    Only a notice a 429 held back is retried here — the chat row says so
    (``last_error``, see :meth:`_notice_error`). One refused for another
    reason waits for the cycle's next event: retrying it here would cost a
    Telegram call and a WARNING on every pass of the cycle, including the
    passes that only retry *another* chat's rate-limited delivery.
    """
    message_id = getattr(existing, "message_id", None)
    already_notified = getattr(existing, "notified_event_count", None)
    if not message_id or already_notified is None:
      return True
    if already_notified >= len(notices):
      return True
    if getattr(existing, "last_error", None) != NOTICE_RATE_LIMITED:
      return True
    announced = await self._notify_updates(
      chat=chat,
      message_id=message_id,
      notices=notices,
      already_notified=already_notified,
      enabled=notify_enabled,
    )
    await self._repository.upsert_chat(
      record_id,
      audience=audience,
      chat_id=raw_chat_id(chat),
      message_id=None,
      message=None,
      notified_event_count=announced.count,
      notice_message_ids=announced.message_ids,
      last_error=self._notice_error(chat, announced.count, len(notices)),
    )
    return self._notices_settled(chat, announced.count, len(notices))

  def _notice_error(self, chat: ChatTarget, notified: int, total: int) -> str | None:
    """The chat row's ``last_error`` after a body landed and its notices ran.

    None when every notice is out; :data:`NOTICE_RATE_LIMITED` when a 429 held
    one back, which is what lets :meth:`_catch_up_notices` retry it without a
    new event; :data:`NOTICE_REFUSED` otherwise.
    """
    if notified >= total:
      return None
    if self.cooldown_remaining(chat) > 0:
      return NOTICE_RATE_LIMITED
    return NOTICE_REFUSED

  def _notices_settled(self, chat: ChatTarget, notified: int, total: int) -> bool:
    """Whether a chat whose body is up to date lets its write-log entry finish.

    True once every notice is out. A notice held back by a 429 keeps the entry
    pending instead: finishing it would leave that notice unsent until the
    cycle's next event, and a close is usually its last — while a rate-limited
    pass costs no attempt, so holding it is free. A notice refused for any
    other reason does not hold the entry: a chat that takes edits but never
    replies (a closed topic, a bot without the right) would otherwise run
    every event out of attempts and mark a delivered body FAILED. That notice
    is retried with the cycle's next event, as before.
    """
    if notified >= total:
      return True
    return self.cooldown_remaining(chat) <= 0

  async def _notify_updates(
    self,
    *,
    chat: ChatTarget,
    message_id: str,
    notices: list[str | None],
    already_notified: int | None,
    enabled: bool = True,
  ) -> _Announced:
    """Reply to *message_id* once per event this chat has not seen announced.

    Returns the new ``notified_event_count`` for the chat — only ever the count
    of notices Telegram did not refuse, so a reply that failed is retried on
    the next pass instead of being silently skipped, while one whose request
    merely timed out counts as announced rather than being posted twice — and
    the ids of the replies it posted.

    ``already_notified`` is None for a chat row written before notices existed:
    what it announced is unknowable, so it is caught up silently rather than
    replaying the trade's whole history into the channel at once.

    ``enabled`` is this audience's reply-notify setting. When it is off, every
    outstanding notice is treated as caught up without sending anything — so
    re-enabling it later does not dump the trade's backlog into the chat.
    """
    if already_notified is None:
      return _Announced(len(notices), [])
    if not enabled:
      return _Announced(len(notices), [])

    sent = already_notified
    posted: list[str] = []
    for index in range(already_notified, len(notices)):
      notice = notices[index]
      if notice is None:
        sent = index + 1
        continue
      outcome, notice_id = await self._reply(chat, message_id, notice)
      if notice_id:
        posted.append(notice_id)
      if outcome is SendOutcome.FAILED:
        log.log(
          self.failure_level(chat),
          "Broadcast notice failed chat_id=%s message_id=%s — retrying next pass",
          chat.label,
          message_id,
        )
        break
      if outcome is SendOutcome.UNKNOWN:
        # Telegram never answered, so the notice is probably in the chat
        # already; counting it as announced is what stops the next pass
        # posting a second copy of it. Same trade-off as a new send's UNKNOWN.
        log.warning(
          "Broadcast notice unanswered chat_id=%s message_id=%s — assuming it "
          "landed, not re-sending",
          chat.label,
          message_id,
        )
      sent = index + 1
    return _Announced(sent, posted)

  async def _send(self, chat: ChatTarget, text: str) -> SendResult:
    """Post a new message, tolerating a notifier that only hands back an id.

    :class:`BroadcastNotifier` reports a :class:`SendOutcome`; a double or an
    older notifier may only offer ``send_and_get_message_id``, in which case
    an id is OK and its absence is FAILED — the behaviour before the outcome
    existed.
    """
    sender = getattr(self._notifier, "send_message", None)
    if sender is not None:
      return SendResult(*await sender(chat, text))
    message_id = await self._notifier.send_and_get_message_id(chat, text)
    outcome = SendOutcome.OK if message_id else SendOutcome.FAILED
    return SendResult(outcome, message_id)

  async def _reply(self, chat: ChatTarget, message_id: str, notice: str) -> SendResult:
    """Post a reply notice, tolerating a notifier that does not hand back its id."""
    replier = getattr(self._notifier, "send_reply", None)
    if replier is not None:
      return SendResult(*await replier(chat, message_id, notice))
    outcome = await self._notifier.reply_message(chat, message_id, notice)
    return SendResult(outcome, None)

  def cooldown_remaining(self, chat: ChatTarget) -> float:
    """Seconds left of Telegram's last 429 window for *chat*, 0 when none.

    Read through ``getattr`` because a notifier double, or an older notifier,
    may not keep one — those simply never cool down.
    """
    getter = getattr(self._notifier, "cooldown_remaining", None)
    if not callable(getter):
      return 0.0
    try:
      return max(0.0, float(getter(chat)))
    except (TypeError, ValueError):
      return 0.0

  def failure_level(self, chat: ChatTarget) -> int:
    """Log level for a delivery to *chat* that did not land.

    WARNING normally. DEBUG while the chat is inside a 429 window: the notifier
    then refuses every call without reaching Telegram, the 429 that opened the
    window was logged when it came back, and a WARNING per call and per pass
    would bury the failures that are real.
    """
    return logging.DEBUG if self.cooldown_remaining(chat) > 0 else logging.WARNING
