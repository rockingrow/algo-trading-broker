"""
broker/services/broadcast_expiry_job.py — Nightly collapse of expired broadcast
messages.

A broadcast cycle that closes is stamped with the moment its Telegram messages
become due to be cut down to one line
(``broadcast_messages.expires_at``). This job wakes at 00:00 in the notification
timezone, lists the cycles past their deadline and has the dispatcher collapse
each one's message — the dispatcher, because it is the only writer of a
broadcast message and holds the per-cycle lock.

The message is *edited*, not deleted. Telegram only lets a bot delete a message
for 48 hours after it was posted, and a closed trade is dealt with days later, so
every delete worth making was refused; an edit has no such deadline. What stays
behind is the picture of a message that carries a position chart (Telegram cannot
turn a photo back into text) and the reply notices under it.

Nothing runs at startup: a deploy at noon collapses nothing, the next midnight
does. An edit that failed — a timeout, a rate limit — is tried again a few times
the same night, and on later nights for as long as it takes; there is no refusal
to give up on, because a bot may always edit a message it posted itself.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Optional

from broker.constants import CLOSED_MESSAGE_EXPIRY_KEY, NOTIFICATION_TIMEZONE_KEY
from broker.domain.broadcast_expiry import is_expiry_enabled
from broker.helpers.timezone_helper import parse_offset_hours
from broker.interfaces import BroadcastMessageRepository, SettingRepository
from broker.logger import get_logger
from broker.services.broadcast_service import BroadcastDispatcher, CollapseOutcome
from broker.settings import settings

log = get_logger(__name__)

#: How long shutdown waits for the cycle being collapsed before cancelling it.
#: Well under the ten seconds Docker gives a container to stop.
STOP_TIMEOUT_SECONDS = 5.0
#: Passes of one night, and the gap between them, while something is left.
PASSES_PER_NIGHT = 3
PASS_GAP_SECONDS = 900.0
#: Wait after each Telegram call, so a backlog does not run the chats into the
#: flood control the live broadcast shares with this job.
PAUSE_SECONDS = 1.0
#: Longest single sleep. The loop wakes this often to notice a changed
#: notification timezone, and waits this long before retrying a night that
#: failed on the database.
RECHECK_SECONDS = 600.0


def next_midnight(now: datetime, offset_hours: float) -> datetime:
  """The first 00:00 at UTC+*offset_hours* strictly after *now*, in UTC."""
  local = now.astimezone(timezone(timedelta(hours=offset_hours)))
  start_of_day = local.replace(hour=0, minute=0, second=0, microsecond=0)
  return (start_of_day + timedelta(days=1)).astimezone(timezone.utc)


class BroadcastExpiryJob:
  """Background task that collapses expired broadcast messages every midnight."""

  def __init__(
    self,
    *,
    repository: BroadcastMessageRepository,
    setting_repository: SettingRepository,
    dispatcher: BroadcastDispatcher,
    clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    pause_seconds: float = PAUSE_SECONDS,
    pass_gap_seconds: float = PASS_GAP_SECONDS,
    recheck_seconds: float = RECHECK_SECONDS,
    stop_timeout_seconds: float = STOP_TIMEOUT_SECONDS,
  ) -> None:
    self._repository = repository
    self._settings = setting_repository
    self._dispatcher = dispatcher
    self._clock = clock
    self._pause = pause_seconds
    self._pass_gap = pass_gap_seconds
    self._recheck = recheck_seconds
    self._stop_timeout = stop_timeout_seconds
    self._task: Optional[asyncio.Task] = None
    self._stop = asyncio.Event()
    #: Cycles this night could not address a chat of; see :meth:`run_night`.
    self._stuck: set[uuid.UUID] = set()

  async def start(self) -> None:
    """Launch the scheduling loop; safe to call once per app lifetime."""
    if self._task is not None:
      return
    self._stop.clear()
    self._task = asyncio.create_task(self._run(), name="broadcast-expiry-job")
    log.info("Broadcast expiry job started.")

  async def stop(self) -> None:
    """Signal the loop to exit, and cancel it if it does not within seconds.

    A cycle being collapsed can wait on Telegram for longer than a container is
    given to shut down. Cutting it off is safe: a message already cut down is
    answered "message is not modified" the next time it is tried, and one that
    was not is listed again.
    """
    self._stop.set()
    if self._task is not None:
      try:
        await asyncio.wait_for(self._task, timeout=self._stop_timeout)
      except (asyncio.TimeoutError, asyncio.CancelledError):
        pass
      self._task = None
    log.info("Broadcast expiry job stopped.")

  async def _sleep(self, seconds: float) -> bool:
    """Wait *seconds*, or less if the job is stopped. True when it was."""
    try:
      await asyncio.wait_for(self._stop.wait(), timeout=seconds)
    except asyncio.TimeoutError:
      return False
    return True

  async def _offset_hours(self, fallback: float) -> float:
    """The notification timezone, or *fallback* when it cannot be read now."""
    try:
      return parse_offset_hours(
        await self._settings.get_strict(NOTIFICATION_TIMEZONE_KEY)
      )
    except Exception as exc:
      log.warning("Broadcast expiry: notification timezone not read: %s", exc)
      return fallback

  async def _run(self) -> None:
    offset = await self._offset_hours(parse_offset_hours(None))
    # What the next run is counted from: startup, then the end of each night.
    # A changed timezone is counted from here too, not from now — otherwise a
    # change that puts us just past the new midnight drops tonight's run.
    scheduled_from = self._clock()
    due_at = next_midnight(scheduled_from, offset)
    while not self._stop.is_set():
      remaining = (due_at - self._clock()).total_seconds()
      if remaining > 0:
        if await self._sleep(min(remaining, self._recheck)):
          return
        current = await self._offset_hours(offset)
        if current != offset:
          offset = current
          due_at = next_midnight(scheduled_from, offset)
        continue
      try:
        await self.run_night()
      except Exception as exc:
        # ``due_at`` stays in the past, so the night is tried again.
        log.exception("Broadcast expiry run failed: %s", exc)
        if await self._sleep(self._recheck):
          return
        continue
      scheduled_from = self._clock()
      due_at = next_midnight(scheduled_from, offset)

  async def run_night(self) -> None:
    """One night's work: a pass, and further passes while something is left."""
    # Cycles holding a message in a chat this broker cannot address are
    # collected across the night's passes: they are listed again night after
    # night, and nothing but an operator fixing the setting will change that.
    self._stuck = set()
    for attempt in range(1, PASSES_PER_NIGHT + 1):
      left = await self.run_once()
      if not left or attempt == PASSES_PER_NIGHT:
        break
      if await self._sleep(self._pass_gap):
        break
    if self._stuck:
      # ERROR, and once a night: that is the level forwarded to the operator,
      # who is the only one who can fix the chat id. Each unusable id itself
      # stays at WARNING, logged by the dispatcher.
      log.error(
        "%d trade(s) keep a broadcast message in a chat whose id cannot be "
        "used. Check public_broadcast_chat_ids and "
        "TELEGRAM_PRIVATE_BROADCAST_CHAT_IDS against the warnings above; until "
        "then these trades are listed again every night and nothing is cut "
        "down.",
        len(self._stuck),
      )

  async def _enabled(self) -> bool:
    # Strict: a switch that cannot be read must not read as "on". An edited
    # message cannot be put back, so this is as final as a delete was.
    return is_expiry_enabled(await self._settings.get_strict(CLOSED_MESSAGE_EXPIRY_KEY))

  async def run_once(self) -> int:
    """One pass over the expired cycles. Returns how many are worth another pass.

    Cycles whose message sits in a chat this broker cannot address go into
    ``self._stuck`` (see
    :meth:`BroadcastDispatcher.collapse_expired_cycle`), so a night reports
    them once instead of counting them as collapsed.
    """
    if not settings.telegram.ENABLED or not await self._enabled():
      return 0

    cycle_ids = await self._repository.list_expired_cycle_ids(now=self._clock())
    collapsed = left = unusable = 0
    for cycle_id in cycle_ids:
      # Asked per cycle: a pass can run for minutes, and an operator switching
      # the feature off in the middle of it means stop.
      if self._stop.is_set() or not await self._enabled():
        break
      try:
        outcome = await self._dispatcher.collapse_expired_cycle(
          cycle_id, pause_seconds=self._pause, stuck=self._stuck
        )
      except Exception as exc:
        log.exception(
          "Failed to collapse expired broadcast cycle id=%s: %s", cycle_id, exc
        )
        left += 1
        continue
      if outcome is CollapseOutcome.FAILED:
        left += 1
      elif cycle_id in self._stuck:
        # Not collapsed and not worth another pass: the chat id itself is the
        # problem, and it will be the same one in a quarter of an hour.
        unusable += 1
      else:
        collapsed += 1
    if cycle_ids:
      log.info(
        "Expired broadcast messages: %d cycle(s) collapsed, %d left to retry, "
        "%d waiting on a chat id that cannot be used",
        collapsed,
        left,
        unusable,
      )
    return left
