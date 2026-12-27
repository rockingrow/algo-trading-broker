"""
broker/services/broadcast_dispatcher.py — Turns recorded cycle changes into Telegram
edits.

The reader half of the signal-cycle broadcast; the writer half, and what a cycle is,
are in :mod:`broker.services.broadcast_service`.

Two audiences run the same flow off the same cycle row: ``PRIVATE``
(``TELEGRAM_PRIVATE_BROADCAST_CHAT_IDS`` env var) and ``PUBLIC`` (the
``public_broadcast_chat_ids`` broker setting, editable from the admin API and
the bot). ``PUBLIC`` gets the bare price/level/timeline body; ``PRIVATE``
additionally carries the strategy name, signal id, the worker/status table and
(when enabled) the raw indicator/input dump — each chat stores the exact text
it holds, so the two can diverge further without a schema change.

Three collaborators do the rest, each in a module of its own: ``ChatDelivery`` brings
one chat's message up to date, ``CycleCollapser`` cuts a finished one down to its line,
``CycleCharts`` knows which picture belongs on it. The per-cycle lock they all work
under is this module's.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional

from broker.constants import (
  CLOSED_MESSAGE_EXPIRY_KEY,
  NOTIFICATION_INCLUDE_SIGNAL_RAW,
  NOTIFICATION_TIMEZONE_KEY,
  PRIVATE_REPLY_NOTIFY_KEY,
  PUBLIC_BROADCAST_CHAT_IDS_KEY,
  PUBLIC_REPLY_NOTIFY_KEY,
  SILENT_SIGNAL,
)
from broker.db.listener import BROADCAST_LOG_CHANNEL, PostgresChangeListener
from broker.db.models import BroadcastMessageChat
from broker.domain.broadcast_clean import is_cleaned
from broker.domain.broadcast_expiry import (
  is_closed,
  is_collapsed_chat,
  is_collapsible_chat,
  is_expired,
  is_expiry_enabled,
)
from broker.domain.broadcast_status import is_reopen_event
from broker.helpers.message_formatter import (
  format_broadcast_caption,
  format_broadcast_message,
  format_broadcast_update_notice,
)
from broker.interfaces import (
  BroadcastCycleView,
  BroadcastMessageRepository,
  SettingRepository,
)
from broker.logger import get_logger
from broker.schemas.chart_schema import ChartRedraw
from broker.schemas.core import (
  BroadcastAudienceEnum,
  BroadcastCleanScopeEnum,
  BroadcastTelegramStateEnum,
)
from broker.services.broadcast_charts import CycleCharts
from broker.services.broadcast_chat_delivery import ChatDelivery, raw_chat_id
from broker.services.broadcast_collapse import (
  ChatCollapse,
  CollapseOutcome,
  CycleCollapse,
  CycleCollapser,
)
from broker.services.chart_service import ChartRetry, ChartStore
from broker.services.notification_service import (
  BroadcastNotifier,
  ChatTarget,
  EditOutcome,
  parse_chat_targets,
)
from broker.settings import settings

log = get_logger(__name__)


def _parse(raw: str | list[str] | None) -> list[tuple[str, ChatTarget]]:
  """(raw entry, parsed ChatTarget) pairs for one chat-id setting.

  The raw entry is what gets stored on the ``broadcast_message_chats`` row so
  two topics of the same group get distinct rows (``-100…_924584`` vs
  ``-100…_924585``); the ChatTarget is what the notifier sends with.

  Accepts the setting in either shape it turns up in: the plain
  comma-separated string that env vars and the ``public_broadcast_chat_ids``
  broker setting carry, or the pre-split list of entries the tests (and the
  dispatcher's ``private_chat_ids`` override) pass in.
  """
  if not raw:
    return []
  entries = raw.split(",") if isinstance(raw, str) else list(raw)
  pairs: list[tuple[str, ChatTarget]] = []
  seen: set[str] = set()
  for entry in entries:
    entry = entry.strip()
    if not entry or entry in seen:
      continue
    parsed = parse_chat_targets(entry)
    if not parsed:
      continue
    seen.add(entry)
    pairs.append((entry, parsed[0]))
  return pairs


def _owed_after_reopen(message, chat) -> bool:
  """Whether *chat* lost its message altogether and the cycle has gone live since.

  Only rows the earlier delete flow left behind can answer True: collapsing
  keeps the ``message_id``, so a reopened cycle has its full body edited back
  into the message it already has. A row whose message was deleted carries the
  number of events the cycle had by then, so a reopen past that count is one
  this chat has never been shown. It is owed a message even if the trade has
  closed again by the time one can be posted.
  """
  if getattr(chat, "collapsed_at", None) is None or getattr(chat, "message_id", None):
    return False
  events = [event for event in (message.events or []) if isinstance(event, dict)]
  seen = getattr(chat, "notified_event_count", None) or 0
  return any(is_reopen_event(event) for event in events[seen:])


def _nothing_left_to_deliver(message, chat, *, cleaned: bool) -> bool:
  """Whether this chat's message is final: nothing a later pass could add.

  True once the message is down to its one line (or, on a row the earlier
  delete flow left behind, gone) and the trade is over or cleaned by an
  operator — the collapsed line is all that would be edited in. Only a reopen
  brings the full body back, and only of a trade nobody cleaned.
  """
  collapsed_at = getattr(chat, "collapsed_at", None)
  if collapsed_at is None:
    return False
  if cleaned:
    return True
  if not is_closed(message):
    return False
  if getattr(chat, "message_id", None):
    # A reopen clears the old deadline. A second close either stamps a new
    # one or leaves it unset when expiry is off. Comparing against the time of
    # the edit also works if silent mode already advanced the notice count.
    return is_expired(message, collapsed_at)
  return not _owed_after_reopen(message, chat)


@dataclass
class _CycleLock:
  """Serialises the dispatches of one cycle, so two notifications for the same
  trade are applied one after the other instead of racing into the same chat."""

  lock: asyncio.Lock = field(default_factory=asyncio.Lock)
  users: int = 0


class BroadcastDispatcher:
  """Reader half: turns committed cycle changes into Telegram edits.

  Woken by ``pg_notify`` (see :mod:`broker.db.listener`) and, as a safety net,
  by its own sweeper. Delivery for one cycle is serialised by a per-cycle lock,
  and every send carries the sequence it renders so an out-of-order delivery is
  dropped rather than shown.
  """

  def __init__(
    self,
    *,
    repository: BroadcastMessageRepository,
    setting_repository: SettingRepository,
    notifier: BroadcastNotifier | None = None,
    listener: PostgresChangeListener | None = None,
    private_chat_ids: list[str] | None = None,
    max_attempts: int = 10,
    sweep_interval_seconds: float = 30.0,
    stale_after_seconds: int = 60,
    charts: ChartStore | None = None,
  ) -> None:
    self._repository = repository
    self._settings = setting_repository
    self._listener = listener or PostgresChangeListener(
      BROADCAST_LOG_CHANNEL, self._on_change
    )
    # Override exists for tests; production reads the env on every dispatch so
    # the targets follow the process environment rather than a snapshot.
    self._private_chat_ids = private_chat_ids
    self._max_attempts = max_attempts
    self._sweep_interval = sweep_interval_seconds
    self._stale_after = stale_after_seconds
    # One entry per cycle being dispatched: its lock and how many dispatches
    # hold or await it. The count, not ``Lock.locked()``, decides when the
    # entry may go — between a release and the next waiter's wake-up the lock
    # reads as unlocked, and dropping it there let a third dispatch create a
    # fresh lock and run alongside the waiter on the same cycle.
    self._locks: dict[str, _CycleLock] = {}
    self._sweeper: Optional[asyncio.Task] = None
    self._stop = asyncio.Event()
    self._charts = CycleCharts(charts)
    self._delivery = ChatDelivery(
      repository=repository,
      notifier=notifier or BroadcastNotifier(),
      charts=self._charts,
    )
    self._collapser = CycleCollapser(
      repository=repository,
      delivery=self._delivery,
      charts=self._charts,
      cycle_lock=self._cycle_lock,
    )

  # ── lifecycle ──────────────────────────────────────────────────────

  async def start(self) -> None:
    """Subscribe to the change channel and start the sweeper.

    The first sweep runs immediately: anything appended while the broker was
    down never produced a notification this process could hear.
    """
    self._stop.clear()
    await self._listener.start()
    await self.sweep()
    self._sweeper = asyncio.create_task(self._sweep_loop(), name="broadcast-sweeper")
    log.info("Broadcast dispatcher started channel=%s", BROADCAST_LOG_CHANNEL)

  async def stop(self) -> None:
    self._stop.set()
    if self._sweeper is not None:
      self._sweeper.cancel()
      try:
        await self._sweeper
      except asyncio.CancelledError:
        pass
      self._sweeper = None
    await self._listener.stop()
    log.info("Broadcast dispatcher stopped.")

  # ── triggers ───────────────────────────────────────────────────────

  async def _on_change(self, payload: dict) -> None:
    """Handle one ``pg_notify`` payload from the write-log trigger."""
    raw_id = payload.get("broadcast_message_id")
    try:
      cycle_id = uuid.UUID(str(raw_id))
    except (TypeError, ValueError):
      log.warning("Broadcast change with unusable id: %r", raw_id)
      return
    await self.dispatch(cycle_id)

  async def _sweep_loop(self) -> None:
    while not self._stop.is_set():
      try:
        await asyncio.wait_for(self._stop.wait(), timeout=self._sweep_interval)
        return
      except asyncio.TimeoutError:
        pass
      try:
        await self.sweep()
      except asyncio.CancelledError:
        raise
      except Exception as exc:
        log.exception("Broadcast sweep failed: %s", exc)

  async def sweep(self) -> int:
    """Deliver every cycle with outstanding write-log entries.

    Covers the two things a notification cannot: entries written while nothing
    was listening, and entries left in ``SENDING`` by a dispatcher that died
    mid-delivery.
    """
    reclaimed = await self._repository.reclaim_stale_logs(
      stale_after_seconds=self._stale_after
    )
    if reclaimed:
      log.warning("Reclaimed %d stale broadcast log entries", reclaimed)

    cycle_ids = await self._repository.list_cycles_with_pending_logs(
      max_attempts=self._max_attempts, stale_after_seconds=self._stale_after
    )
    for cycle_id in cycle_ids:
      await self.dispatch(cycle_id)
    return len(cycle_ids)

  # ── delivery ───────────────────────────────────────────────────────

  @contextlib.asynccontextmanager
  async def _cycle_lock(self, cycle_id: uuid.UUID):
    """Hold the cycle's lock: one writer per cycle, dispatch or chart."""
    key = str(cycle_id)
    entry = self._locks.get(key)
    if entry is None:
      entry = self._locks[key] = _CycleLock()
    entry.users += 1
    try:
      async with entry.lock:
        yield
    finally:
      # Drop the entry once no dispatch holds or awaits it, so a long-running
      # broker does not accumulate one lock per trade it ever broadcast.
      entry.users -= 1
      if entry.users == 0:
        del self._locks[key]

  async def dispatch(self, cycle_id: uuid.UUID) -> None:
    """Claim a cycle's pending changes and push the cycle to every chat."""
    async with self._cycle_lock(cycle_id):
      await self._dispatch_locked(cycle_id)

  async def _load_settings(self) -> dict[str, str]:
    return await self._settings.get_many(
      [
        SILENT_SIGNAL,
        NOTIFICATION_TIMEZONE_KEY,
        NOTIFICATION_INCLUDE_SIGNAL_RAW,
        PUBLIC_BROADCAST_CHAT_IDS_KEY,
        PRIVATE_REPLY_NOTIFY_KEY,
        PUBLIC_REPLY_NOTIFY_KEY,
        CLOSED_MESSAGE_EXPIRY_KEY,
      ]
    )

  @staticmethod
  def _past_deadline(view: BroadcastCycleView, settings_values: dict[str, str]) -> bool:
    """Whether the cycle's body is due to be cut down, the feature being on."""
    return is_expiry_enabled(
      settings_values.get(CLOSED_MESSAGE_EXPIRY_KEY)
    ) and is_expired(view.message, datetime.now(timezone.utc))

  def _render(
    self,
    view: BroadcastCycleView,
    settings_values: dict[str, str],
    *,
    caption: bool,
  ) -> dict[BroadcastAudienceEnum, str]:
    """Render a regular delivery. Public collapses go through
    ``CycleCollapser.collapse_one``."""
    timezone_offset = settings_values.get(NOTIFICATION_TIMEZONE_KEY)
    include_raw = settings_values.get(NOTIFICATION_INCLUDE_SIGNAL_RAW) == "1"
    if caption:
      limit = settings.chart.CAPTION_LIMIT
      return {
        BroadcastAudienceEnum.PRIVATE: format_broadcast_caption(
          view.message,
          workers=view.workers,
          timezone_offset=timezone_offset,
          include_raw=include_raw,
          include_meta=True,
          limit=limit,
        ),
        BroadcastAudienceEnum.PUBLIC: format_broadcast_caption(
          view.message, timezone_offset=timezone_offset, limit=limit
        ),
      }
    return {
      # Private is the operator-facing copy: strategy name, signal id, the
      # worker/status table, and (when the setting asks for it) the raw
      # indicator/input dump.
      BroadcastAudienceEnum.PRIVATE: format_broadcast_message(
        view.message,
        workers=view.workers,
        timezone_offset=timezone_offset,
        include_raw=include_raw,
        include_meta=True,
      ),
      BroadcastAudienceEnum.PUBLIC: format_broadcast_message(
        view.message, timezone_offset=timezone_offset
      ),
    }

  async def attach_chart(
    self, *, symbol: str, strategy: str, signal_uxid: str
  ) -> bool | ChartRedraw:
    """Put the cycle's latest chart into every message that lacks it.

    Called by ``PositionChartConsumer`` when a chart arrives. True when there
    is nothing left to do — including when the cycle or a chat's message does
    not exist yet, because the cycle's first send includes the chart. False
    when Telegram refused an edit. A ChartRedraw asks for a replacement PNG
    outside the cycle lock, before the consumer retries.

    Takes the cycle's lock like :meth:`dispatch`. A chart edit replaces the
    entire body and needs the latest state.
    Touches neither the write log nor ``delivered_seq`` — the body is not newer,
    only its picture is.
    """
    if not self._charts.enabled():
      return True
    cycle_id = await self._repository.find_cycle_id(
      symbol=symbol, strategy=strategy, signal_uxid=signal_uxid
    )
    if cycle_id is None:
      return True
    async with self._cycle_lock(cycle_id):
      view = await self._repository.load_cycle(cycle_id)
      if view is None:
        return True
      image, attached, redraw = await self._charts.state(view)
      if image is None and redraw is None:
        return True
      settings_values = await self._load_settings()
      if settings_values.get(SILENT_SIGNAL) == "1":
        # The parked edit of the next pass attaches it once switched back on.
        return True
      if self._past_deadline(view, settings_values) or is_cleaned(view.message):
        return True
      chats = {chat.chat_id: chat for chat in view.chats}
      bodies: dict[BroadcastAudienceEnum, str] | None = None
      captions: dict[BroadcastAudienceEnum, str] | None = None
      done = True
      for audience, chat in self._targets(
        settings_values.get(PUBLIC_BROADCAST_CHAT_IDS_KEY)
      ):
        stored_chat_id = raw_chat_id(chat)
        existing = chats.get(stored_chat_id)
        message_id = getattr(existing, "message_id", None)
        # A delayed chart retry replaces the body too. Even if expiry was
        # disabled since, only a new delivery may restore a collapsed copy.
        if not message_id or is_collapsed_chat(existing):
          continue
        if redraw is not None:
          return redraw
        attachment = attached.get(stored_chat_id)
        if image.is_attached(attachment):
          continue
        if bodies is None or captions is None:
          bodies = self._render(view, settings_values, caption=False)
          captions = self._render(view, settings_values, caption=True)
        outcome, body, now_carries = await self._delivery.edit(
          chat,
          message_id,
          bodies[audience],
          caption=captions[audience],
          image=image,
          attached=attachment,
          chart_only=True,
        )
        if outcome is EditOutcome.OK and now_carries is not None:
          await self._charts.mark_attached(view, stored_chat_id, now_carries)
          await self._repository.upsert_chat(
            view.message.id,
            audience=audience,
            chat_id=stored_chat_id,
            message_id=None,
            message=body,
          )
        elif outcome is EditOutcome.MISSING:
          # The next pass sends the cycle again with its chart.
          if not await self._repository.mark_chat_message_gone(
            view.message.id, chat_id=stored_chat_id
          ):
            done = False
          log.warning(
            "Chart not attached chat_id=%s message_id=%s — message is gone",
            chat.label,
            message_id,
          )
        else:
          done = False
      return done

  async def _dispatch_locked(self, cycle_id: uuid.UUID) -> None:
    """Everything after the per-cycle lock is taken."""
    claimed = await self._repository.claim_pending_logs(
      cycle_id, max_attempts=self._max_attempts
    )
    if not claimed:
      return
    log_ids = [entry.id for entry in claimed]

    view = await self._repository.load_cycle(cycle_id)
    if view is None:
      # The cycle is gone (deleted, or a payload pointing at nothing). There
      # is nothing left to render, so retrying forever would be pointless.
      await self._repository.finish_logs(log_ids, delivered=True)
      return

    settings_values = await self._load_settings()
    if settings_values.get(SILENT_SIGNAL) == "1":
      log.debug("SILENT_SIGNAL is enabled; skipping broadcast delivery.")
      await self._park(view, log_ids, reason="silenced")
      return

    targets = self._targets(settings_values.get(PUBLIC_BROADCAST_CHAT_IDS_KEY))
    if not targets:
      log.debug("No broadcast chats configured; nothing to deliver.")
      await self._park(view, log_ids, reason="no broadcast chats configured")
      return

    ok, only_rate_limited = await self._deliver_all(view, targets, settings_values)
    if not ok and only_rate_limited:
      # A rate limit is Telegram saying "later", not a delivery that failed:
      # hand the entries back without spending the attempt, so a burst of
      # 429s cannot run a cycle's last event out of attempts and leave its
      # message showing the trade as live. Only when *every* chat that missed
      # out did so for a 429 — one that failed for any other reason (a bot
      # removed from the chat) still spends the attempt, so it reaches FAILED
      # instead of being retried for ever.
      await self._repository.defer_logs(log_ids, reason="rate limited")
    else:
      await self._repository.finish_logs(
        log_ids,
        delivered=ok,
        error=None if ok else "delivery failed",
        max_attempts=self._max_attempts,
      )
    await self._repository.mark_broadcast(cycle_id)

  async def _park(
    self, view: BroadcastCycleView, log_ids: list[uuid.UUID], *, reason: str
  ) -> None:
    """Close out a pass that deliberately broadcast nothing.

    A cycle nobody has seen yet is simply dropped: it stays recorded, so the
    first chat it ever reaches renders the whole history at once, and a body
    that was never sent is not owed to anyone.

    A cycle that *already has a message in a chat* is a different matter. That
    message is a live record of the trade, and an edit is the only way its
    reader learns the position hit TP1 or closed. Dropping the entry would
    leave it stale for good whenever no further event follows — a closed cycle
    silenced on its last event keeps showing the trade as running. So the
    entry is deferred instead, without spending an attempt, and the edit lands
    when broadcasting is switched back on.

    What the deferred pass does *not* owe is a reply notice per parked event.
    An edit is silent, so the body catching up on four events at once is one
    quiet correction; four notices would be a burst of chatter about a trade
    that is long over. The chats behind are caught up on notices here — the
    way ``ChatDelivery`` does when an audience has replies switched off —
    so switching broadcasting back on fixes the body without replaying the
    trade into the channel.
    """
    behind = self._chats_behind(view)
    if not behind:
      await self._repository.finish_logs(log_ids, delivered=True)
      return

    log.info(
      "Broadcast parked (%s) — %d chat(s) still owed an edit, deferring",
      reason,
      len(behind),
    )
    event_count = len(
      [event for event in (view.message.events or []) if isinstance(event, dict)]
    )
    for chat in behind:
      if not chat.message_id:
        # Deleted, then reopened: there is no message to park, and counting its
        # events as announced would hide the reopen it is owed a message for.
        continue
      await self._repository.upsert_chat(
        view.message.id,
        audience=chat.audience,
        chat_id=chat.chat_id,
        # Neither is changed: the message is still there, and its stored body
        # is still what the chat shows (see ``upsert_chat``).
        message_id=None,
        message=None,
        notified_event_count=event_count,
        last_error=f"parked: {reason}",
      )
    await self._repository.defer_logs(log_ids, reason=reason)

  @staticmethod
  def _chats_behind(view: BroadcastCycleView) -> list[BroadcastMessageChat]:
    """Chat rows owed a body newer than what they show.

    Either a posted message older than the cycle's latest seq, or a message
    deleted after an earlier close of a cycle that has been reopened since —
    unless an operator has cleaned the trade, which is owed no new message. A
    message already down to its one line is owed nothing either: there is
    nothing a later pass could edit in (:func:`_nothing_left_to_deliver`).
    """
    seq = view.message.last_seq or 0
    cleaned = is_cleaned(view.message)
    return [
      chat
      for chat in (view.chats or [])
      if (chat.delivered_seq or 0) < seq
      and not _nothing_left_to_deliver(view.message, chat, cleaned=cleaned)
      and (
        getattr(chat, "message_id", None)
        or (not cleaned and _owed_after_reopen(view.message, chat))
      )
    ]

  def _targets(
    self, public_raw: str | None
  ) -> list[tuple[BroadcastAudienceEnum, ChatTarget]]:
    """(audience, chat) pairs to broadcast into, private first.

    Private comes from ``TELEGRAM_PRIVATE_BROADCAST_CHAT_IDS`` (a deployment concern),
    public from the ``public_broadcast_chat_ids`` broker setting (edited at
    runtime). Both settings share the same shape — the comma-separated,
    topic-suffixed format ``parse_chat_targets`` understands — so a group with
    Topics enabled can address one specific topic (``-100…_924584``) in either
    audience.

    A chat listed under both audiences is kept once, under the audience that
    claimed it first: one chat holds a single message per cycle. ``chat_id``
    values on the ``broadcast_message_chats`` rows are the *raw* setting
    entries (topic suffix included), so unique-per-(cycle, chat_id) means
    unique per addressable destination — different topics of the same group
    stay distinct.
    """
    private_raw = (
      self._private_chat_ids
      if self._private_chat_ids is not None
      else settings.telegram.PRIVATE_BROADCAST_CHAT_IDS
    )
    private = _parse(private_raw)
    public = _parse(public_raw)

    targets: dict[str, tuple[BroadcastAudienceEnum, ChatTarget]] = {}
    for audience, chats in (
      (BroadcastAudienceEnum.PRIVATE, private),
      (BroadcastAudienceEnum.PUBLIC, public),
    ):
      for raw, chat in chats:
        targets.setdefault(raw, (audience, chat))
    return [(audience, chat) for audience, chat in targets.values()]

  async def _deliver_all(
    self,
    view: BroadcastCycleView,
    targets: list[tuple[BroadcastAudienceEnum, ChatTarget]],
    settings_values: dict[str, str],
  ) -> tuple[bool, bool]:
    """Render per audience and push to every chat.

    Returns ``(ok, only_rate_limited)``: *ok* when all chats are up to date
    (including chats that were already at this sequence), and
    *only_rate_limited* when every chat that is not owes it to an open 429
    window on that chat. A chat inside its window costs nothing to try — the
    notifier refuses the call without reaching Telegram — so it is not
    skipped here, which also lets a chat already at this sequence count as up
    to date.
    """
    seq = view.message.last_seq or 0
    # Past its deadline, or cleaned by an operator, the cycle is only corrected
    # and never posted: an edit that is still owed (the close itself may not
    # have landed yet, a clean may not have reached every chat) goes out as the
    # collapsed line in the public chats, a new message or a reply notice does
    # not. The private chats keep the whole trade either way — a delivery
    # collapses exactly what a collapse would, which is the public copy only
    # (see ``CycleCollapser.collapse_one``).
    cleaned = is_cleaned(view.message)
    # The switch is read for both halves: with collapsing switched off, a
    # message already past its deadline keeps its body — which is what the
    # switch promises — and goes on being updated like any other.
    edit_only = cleaned or self._past_deadline(view, settings_values)
    # Whatever the switch says now: a message of this cycle that has gone
    # missing may be one a collapse took down to its line without recording it,
    # so an expired cycle never puts a fresh copy of the trade in its place.
    replace_missing = not cleaned and not is_expired(
      view.message, datetime.now(timezone.utc)
    )

    bodies = self._render(view, settings_values, caption=False)
    image, attached, redraw = await self._charts.state(view)
    if redraw and not edit_only:
      self._charts.retry(view)
    # Even a missing chart index can hide a legacy Telegram photo.
    captions = self._render(view, settings_values, caption=True) if view.chats else {}
    chats = {chat.chat_id: chat for chat in view.chats}

    # One notice per event of the cycle, same for both audiences: an edit is
    # silent, so every event a chat has not been told about yet also gets a
    # two-line reply under that chat's message (see ``ChatDelivery``) —
    # unless that audience has turned reply notices off.
    events = [event for event in (view.message.events or []) if isinstance(event, dict)]
    notices = [
      format_broadcast_update_notice(view.message, index)
      for index in range(len(events))
    ]
    reply_enabled = {
      BroadcastAudienceEnum.PRIVATE: settings_values.get(PRIVATE_REPLY_NOTIFY_KEY)
      != "0",
      BroadcastAudienceEnum.PUBLIC: settings_values.get(PUBLIC_REPLY_NOTIFY_KEY) != "0",
    }

    ok = True
    only_rate_limited = True
    for audience, chat in targets:
      existing = chats.get(raw_chat_id(chat))
      if _nothing_left_to_deliver(view.message, existing, cleaned=cleaned):
        continue
      attachment = attached.get(raw_chat_id(chat))
      if edit_only and audience == BroadcastAudienceEnum.PUBLIC:
        # Late deliveries must persist the same final state as the job.
        # Otherwise a chart retry could restore the body after expiry is off.
        if not is_collapsible_chat(existing):
          continue
        outcome, _ = await self._collapser.collapse_one(
          view,
          ChatCollapse(existing, chat, existing.message_id),
          datetime.now(timezone.utc),
          BroadcastTelegramStateEnum.CLEANED
          if cleaned
          else BroadcastTelegramStateEnum.EXPIRED,
          attached=attachment,
        )
        delivered = outcome is CollapseOutcome.OK
      else:
        delivered = await self._delivery.deliver(
          record_id=view.message.id,
          audience=audience,
          chat=chat,
          text=bodies[audience],
          seq=seq,
          notices=notices,
          existing=existing,
          notify_enabled=reply_enabled[audience] and not edit_only,
          edit_only=edit_only,
          replace_missing=replace_missing,
          view=view,
          caption=captions.get(audience),
          image=image,
          attached=attachment,
        )
      if delivered:
        continue
      ok = False
      if self._delivery.cooldown_remaining(chat) <= 0:
        only_rate_limited = False
    return ok, only_rate_limited

  # ── what the chart consumer and the collapse jobs call ─────────────

  def set_chart_retry(self, callback: ChartRetry | None) -> None:
    """The chart consumer owns media retries, independently of body delivery."""
    self._charts.set_retry(callback)

  async def collapse_expired_cycle(
    self,
    cycle_id: uuid.UUID,
    *,
    pause_seconds: float = 0.0,
    stuck: set[uuid.UUID] | None = None,
  ) -> CollapseOutcome:
    """See :meth:`CycleCollapser.collapse_expired_cycle`."""
    return await self._collapser.collapse_expired_cycle(
      cycle_id, pause_seconds=pause_seconds, stuck=stuck
    )

  async def clean_cycle(
    self,
    cycle_id: uuid.UUID,
    *,
    scope: BroadcastCleanScopeEnum,
    pause_seconds: float = 0.0,
  ) -> CycleCollapse:
    """See :meth:`CycleCollapser.clean_cycle`."""
    return await self._collapser.clean_cycle(
      cycle_id, scope=scope, pause_seconds=pause_seconds
    )
