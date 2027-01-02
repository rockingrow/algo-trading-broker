"""
broker/services/broadcast_collapse.py — Cuts a cycle's messages down to one line.

**A closed cycle's message does not keep the whole trade.** The transaction
that closes a cycle stamps it with ``expires_at`` (unless the feature is
switched off) and the body is cut down to three lines; once the deadline has
passed the dispatcher posts nothing new for the cycle — no message, no reply
notice, though a message still there is edited, so it cannot keep showing the
trade as live — and ``BroadcastExpiryJob`` has it **collapse** the message in
the public chats: one line, ``[CLOSED]Signal: <uxid>``
(:meth:`CycleCollapser.collapse_expired_cycle`). A chat whose message is
collapsed is finished, unless the cycle is reopened — the full body is then
edited back in.

Collapsing, not deleting: Telegram only lets a bot delete a message for 48 hours
after it was posted, and a closed trade's message is dealt with days later, so
every delete of a message worth clearing was refused. An edit has no deadline.
Collapsing removes a Rich Message's chart. A legacy photo keeps its picture
and only its caption changes. Reply notices are not touched here: see
``broadcast_notice_expiry_job``.

**An operator can collapse a trade on request.** A clean run has the dispatcher
cut a cycle's messages down to that line, running or closed
(:meth:`CycleCollapser.clean_cycle`). The cycle is stamped ``cleaned_at``
before the first edit and each chat is recorded ``CLEANED`` as its message goes
down. From then on nothing is posted about that trade in any chat, a reopen
included.

**Only the public chats are ever collapsed.** Both paths go through
:func:`broker.domain.broadcast_expiry.is_collapsible_chat`, which answers for
public rows alone, and so does the collapsed body an ordinary delivery sends
once the detail has expired (see :meth:`CycleCollapser.collapse_one`): the
private chats are the operator's own record of the trade and keep the whole
thing, which is what ``/signal`` and ``/admin_signal`` lead a reader back to.
"""

from __future__ import annotations

import asyncio
import uuid
from contextlib import AbstractAsyncContextManager
from datetime import datetime, timezone
from enum import Enum
from typing import Awaitable, Callable, NamedTuple

from broker.db.models import BroadcastMessageChat
from broker.domain.broadcast_clean import is_cleaned, is_in_scope
from broker.domain.broadcast_expiry import is_collapsible_chat, is_expired
from broker.helpers.message_formatter import format_collapsed_body
from broker.interfaces import BroadcastCycleView, BroadcastMessageRepository
from broker.logger import get_logger
from broker.schemas.core import BroadcastCleanScopeEnum, BroadcastTelegramStateEnum
from broker.services.broadcast_charts import CycleCharts
from broker.services.broadcast_chat_delivery import ChatDelivery
from broker.services.notification_service import (
  ChatTarget,
  EditOutcome,
  parse_chat_targets,
)

log = get_logger(__name__)


class CollapseOutcome(Enum):
  """Result of cutting a cycle's messages down to one line.

  A confirmed missing message is settled once its id has been cleared.
  Refusals keep the id so the edit can resume after permissions are restored.
  """

  OK = "OK"
  #: A timeout, a rate limit, or a database that did not answer: try again.
  FAILED = "FAILED"


class CycleCollapse(NamedTuple):
  """What collapsing one cycle's messages came to."""

  outcome: CollapseOutcome
  #: Messages cut down to their line and recorded as collapsed, counted one by
  #: one as the run goes.
  collapsed: int = 0
  #: Seconds until a chat that held the run up takes calls again (a 429's
  #: ``retry_after``); 0 when none said.
  retry_after: float = 0.0


class ChatCollapse(NamedTuple):
  """One chat's message of a cycle to cut down to its line."""

  row: BroadcastMessageChat
  chat: ChatTarget
  message_id: str


def _next_collapse(view: BroadcastCycleView, done: set[str]) -> ChatCollapse | None:
  """The cycle's next message to cut down, or None when none is left to try.

  *done* holds the chats this run has already answered for — collapsed, or
  failed and not worth asking again this pass — so each answer moves the run on
  instead of putting the same message up again.

  Only the public chats, and only the cycle's own message there: a private
  chat is never collapsed and the reply notices are left alone (see
  :meth:`CycleCollapser._collapse_cycle`).
  """
  for row in view.chats or []:
    if row.chat_id in done or not is_collapsible_chat(row):
      continue
    chats = parse_chat_targets(row.chat_id)
    if not chats:
      continue
    return ChatCollapse(row, chats[0], row.message_id)
  return None


class CycleCollapser:
  """Edits a cycle's public messages down to their one line, and records it."""

  def __init__(
    self,
    *,
    repository: BroadcastMessageRepository,
    delivery: ChatDelivery,
    charts: CycleCharts,
    cycle_lock: Callable[[uuid.UUID], AbstractAsyncContextManager[None]],
  ) -> None:
    self._repository = repository
    self._delivery = delivery
    self._charts = charts
    # The dispatcher's: a collapse and a delivery of one cycle never overlap.
    self._cycle_lock = cycle_lock

  async def collapse_expired_cycle(
    self,
    cycle_id: uuid.UUID,
    *,
    pause_seconds: float = 0.0,
    stuck: set[uuid.UUID] | None = None,
  ) -> CollapseOutcome:
    """Cut an expired cycle's message down to one line in every chat.

    Returns OK when every chat's message is down to its line (or the cycle
    turned out not to be expired after all) and FAILED when a chat is worth
    another try — a timeout, a rate limit, a database that did not answer. A
    trade that went live again is left alone.

    *stuck*, when given, collects the cycles holding a message under a chat id
    this broker cannot address: nothing here can move those on, and the
    outcome cannot say so — an edit that cannot be addressed is not a failure
    to retry, nor a message collapsed. The nightly job reports them, because
    only an operator can fix the setting they came from.
    """
    collapse = await self._collapse_cycle(
      cycle_id,
      is_due=lambda view, now: is_expired(view.message, now),
      state=BroadcastTelegramStateEnum.EXPIRED,
      pause_seconds=pause_seconds,
      stuck=stuck,
    )
    return collapse.outcome

  async def clean_cycle(
    self,
    cycle_id: uuid.UUID,
    *,
    scope: BroadcastCleanScopeEnum,
    pause_seconds: float = 0.0,
  ) -> CycleCollapse:
    """Cut a cycle's message down to one line on an operator's request.

    The cycle is stamped ``cleaned_at`` before the first edit, and each chat is
    recorded ``CLEANED`` as its message goes down to the line; between them they
    keep the trade's detail off Telegram from then on. The stamp comes first on
    purpose: an edit Telegram carries out without answering, or a run cut short
    by a restart, must not be followed by the full body going back up.

    *scope* is asked again for every message: a trade that closed while it
    waited its turn has left the running ones. Once the cycle carries the stamp
    it is collapsed to the end, whatever its status has become.
    """

    async def claim(cycle: uuid.UUID, now: datetime) -> bool:
      return await self._repository.mark_cycle_cleaning(cycle, cleaned_at=now)

    return await self._collapse_cycle(
      cycle_id,
      is_due=lambda view, _: (
        is_cleaned(view.message) or is_in_scope(view.message, scope)
      ),
      state=BroadcastTelegramStateEnum.CLEANED,
      pause_seconds=pause_seconds,
      claim=claim,
    )

  async def _collapse_cycle(
    self,
    cycle_id: uuid.UUID,
    *,
    is_due: Callable[[BroadcastCycleView, datetime], bool],
    state: BroadcastTelegramStateEnum,
    pause_seconds: float,
    claim: Callable[[uuid.UUID, datetime], Awaitable[bool]] | None = None,
    stuck: set[uuid.UUID] | None = None,
  ) -> CycleCollapse:
    """Edit what a cycle has in Telegram down to one line, while *is_due* says to.

    **One Telegram call per turn of the cycle's lock.** The lock is taken for
    each chat, like ``BroadcastDispatcher.dispatch``, so a delivery cannot
    rewrite a message while it is being collapsed — and released between them, with
    *pause_seconds* waited there rather than inside. Both halves matter: the
    listener hands notifications over one at a time, so a lock held across a
    channel full of messages stops every *other* cycle's broadcast as well, and
    a burst of edits with no gap is what opens the 429 window that the live
    broadcast shares with this.

    Each chat is recorded as it goes, so a run stopped by a rate limit resumes
    where it left off instead of spending its next allowance on messages that
    are already down to their line. The cycle is re-read, and *is_due* asked
    again, for every one: a reopen or a close is a database write that does not
    take this lock. *claim*, when given, records the operator's decision before
    anything is edited, and is what makes the run safe to interrupt.

    The chats come from the cycle's own rows rather than the configured targets
    — a chat since removed from the settings still holds its message — and only
    the **public** ones: the private chats keep the whole trade, whoever asked
    for the collapse (see :func:`
    broker.domain.broadcast_expiry.is_collapsible_chat`). *state* is what a chat
    whose message is down to its line is recorded as.

    The reply notices under the message are ``BroadcastNoticeExpiryJob``'s: it
    deletes each a day after its posting, because Telegram stops allowing that
    at 48 hours and this flow usually runs later. A clean makes them due at once.
    """
    outcome = CollapseOutcome.OK
    collapsed = 0
    retry_after = 0.0
    claimed = claim is None
    # Chats already answered for, this call only: a chat whose edit failed is
    # not asked again until the next pass, and one that is done is recorded.
    done: set[str] = set()
    complained: set[str] = set()
    while True:
      async with self._cycle_lock(cycle_id):
        view = await self._repository.load_cycle(cycle_id)
        if view is None:
          # Unreadable right now, or deleted. Only the first is worth a retry,
          # and a deleted cycle is not listed again, so both can ask for one.
          return CycleCollapse(CollapseOutcome.FAILED, collapsed, retry_after)
        now = datetime.now(timezone.utc)
        if not is_due(view, now):
          break
        if self._warn_unaddressable_chats(view, complained) and stuck is not None:
          stuck.add(cycle_id)
        target = _next_collapse(view, done)
        if target is None:
          break
        if not claimed:
          if not await claim(cycle_id, now):
            # Nothing is edited before the decision is recorded: a message
            # Telegram rewrites without answering must not get its body back.
            return CycleCollapse(CollapseOutcome.FAILED, collapsed, retry_after)
          claimed = True
        done.add(target.row.chat_id)
        chat_outcome, cut = await self.collapse_one(view, target, now, state)
      collapsed += cut
      if chat_outcome is CollapseOutcome.FAILED:
        outcome = CollapseOutcome.FAILED
        retry_after = max(retry_after, self._delivery.cooldown_remaining(target.chat))
      if pause_seconds > 0:
        await asyncio.sleep(pause_seconds)
    return CycleCollapse(outcome, collapsed, retry_after)

  def _warn_unaddressable_chats(
    self, view: BroadcastCycleView, complained: set[str]
  ) -> bool:
    """Log once per run each public chat holding a message under an unparseable id.

    True when the cycle has one. Nothing here can move such a row on: the id
    came from a setting, and only an operator can fix it. It is a warning
    rather than an outcome because an edit that cannot be addressed is not a
    message the channel still shows in full — the row simply cannot be proved
    either way. The caller passes the answer on to whoever can report it (see
    ``stuck`` in :meth:`collapse_expired_cycle`), so the cycle is not counted
    as one whose messages came down.
    """
    found = False
    for row in view.chats or []:
      if not is_collapsible_chat(row):
        continue
      if parse_chat_targets(row.chat_id):
        continue
      found = True
      if row.chat_id not in complained:
        complained.add(row.chat_id)
        log.warning("Broadcast chat id cannot be parsed: %r", row.chat_id)
    return found

  async def collapse_one(
    self,
    view: BroadcastCycleView,
    target: ChatCollapse,
    now: datetime,
    state: BroadcastTelegramStateEnum,
    *,
    attached: str | None = None,
  ) -> tuple[CollapseOutcome, int]:
    """Edit one chat's message down to the line and record that it is down.

    Count only a confirmed edit with a successful database write. A missing
    message leaves the work list once its id has been cleared.

    A plain text edit drops all rich blocks. A legacy photo keeps its chart
    and receives the same line as its caption.
    """
    body = format_collapsed_body(view.message)
    if attached is None and self._charts.enabled():
      attachments = await self._charts.attached(view.message)
      attached = attachments.get(target.row.chat_id)
    outcome, text, now_carries = await self._delivery.edit(
      target.chat, target.message_id, body, caption=body, image=None, attached=attached
    )
    if outcome is EditOutcome.OK and now_carries is not None and self._charts.enabled():
      # A reopened trade may need to restore the same chart from disk.
      await self._charts.mark_attached(view, target.row.chat_id, now_carries)
    if outcome is EditOutcome.MISSING:
      # Somebody deleted it by hand. The row stops naming a dead id, exactly as
      # a failed delivery edit records it.
      recorded = await self._repository.mark_chat_message_gone(
        view.message.id, chat_id=target.row.chat_id
      )
      return (CollapseOutcome.OK if recorded else CollapseOutcome.FAILED), 0
    if outcome is not EditOutcome.OK:
      log.log(
        self._delivery.failure_level(target.chat),
        "Broadcast message not collapsed chat_id=%s message_id=%s — retrying later",
        target.chat.label,
        target.message_id,
      )
      return CollapseOutcome.FAILED, 0
    recorded = await self._repository.mark_chat_collapsed(
      view.message.id,
      chat_id=target.row.chat_id,
      collapsed_at=now,
      state=state,
      message=text,
      event_count=sum(isinstance(event, dict) for event in view.message.events or []),
      delivered_seq=view.message.last_seq or 0,
    )
    if not recorded:
      # The message is down to its line but the row still calls it full. Asking
      # again is harmless — Telegram answers "message is not modified", which
      # this notifier reads as OK — so a later pass records it.
      return CollapseOutcome.FAILED, 0
    return CollapseOutcome.OK, 1
