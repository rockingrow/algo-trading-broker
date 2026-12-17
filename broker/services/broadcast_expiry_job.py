"""
broker/services/broadcast_expiry_job.py — Nightly deletion of expired broadcast
messages.

A broadcast cycle that closes is stamped with the moment its Telegram messages
become due for deletion (``broadcast_messages.expires_at``). This job wakes at
00:00 in the notification timezone, lists the cycles past their deadline and
has the dispatcher delete each one's message and reply notices — the
dispatcher, because it is the only writer of a broadcast message and holds the
per-cycle lock.

Nothing runs at startup: a deploy at noon deletes nothing, the next midnight
does. A delete that failed — a timeout, a rate limit — is tried again a few times
the same night, and on later nights for as long as it takes. One Telegram
refused, as it does for a bot missing its "Delete messages" right, waits for the
next night, is reported to the operator, and is given up on ``GIVE_UP_AFTER``
the first refusal.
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
from broker.services.broadcast_service import BroadcastDispatcher
from broker.services.notification_service import DeleteOutcome
from broker.settings import settings

log = get_logger(__name__)

#: How long after Telegram first refused to delete a cycle's messages they are
#: still tried for.
GIVE_UP_AFTER = timedelta(days=14)
#: How long shutdown waits for the cycle being deleted before cancelling it.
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
  """Background task that deletes expired broadcast messages every midnight."""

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

  async def start(self) -> None:
    """Launch the scheduling loop; safe to call once per app lifetime."""
    if self._task is not None:
      return
    self._stop.clear()
    self._task = asyncio.create_task(self._run(), name="broadcast-expiry-job")
    log.info("Broadcast expiry job started.")

  async def stop(self) -> None:
    """Signal the loop to exit, and cancel it if it does not within seconds.

    A cycle being deleted can wait on Telegram for longer than a container is
    given to shut down. Cutting it off is safe: whatever it had already deleted
    is answered as missing the next time it is tried.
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
    refused: set[uuid.UUID] = set()
    # Wider than ``refused``: a trade refused in one chat and timed out in
    # another is retried tonight, and still has to be reported.
    reported: set[uuid.UUID] = set()
    for attempt in range(1, PASSES_PER_NIGHT + 1):
      left = await self.run_once(refused, reported)
      if not left or attempt == PASSES_PER_NIGHT:
        break
      if await self._sleep(self._pass_gap):
        break
    if reported:
      # ERROR, and once a night: that is the level forwarded to the operator,
      # who is the only one that can fix a refusal before the cycles are given
      # up on. The refusal of each message stays at WARNING.
      log.error(
        "Telegram refused to delete the expired broadcast messages of %d "
        "trade(s). Check that the bot is an admin with the 'Delete messages' "
        "right in every broadcast chat; they are tried again nightly for %d days.",
        len(reported),
        GIVE_UP_AFTER.days,
      )

  async def _enabled(self) -> bool:
    # Strict: deleting cannot be undone, so a switch that cannot be read must
    # not read as "on".
    return is_expiry_enabled(await self._settings.get_strict(CLOSED_MESSAGE_EXPIRY_KEY))

  async def run_once(
    self,
    refused: set[uuid.UUID] | None = None,
    reported: set[uuid.UUID] | None = None,
  ) -> int:
    """One pass over the expired cycles. Returns how many are worth another pass.

    A cycle Telegram refused to let go of is added to *refused* and skipped by
    the passes that share the set: asking again in a quarter of an hour gets
    the same answer. *reported* collects every cycle with a refusal in any chat,
    including those another chat keeps worth retrying.
    """
    if not settings.telegram.ENABLED or not await self._enabled():
      # Nothing is tried tonight, so nothing may come closer to being given up
      # on: a refused message is owed its full period once this is back on.
      await self._repository.clear_delete_refusals()
      return 0
    if refused is None:
      refused = set()
    if reported is None:
      reported = set()

    now = self._clock()
    listed = await self._repository.list_expired_cycle_ids(
      now=now, give_up_before=now - GIVE_UP_AFTER
    )
    cycle_ids = [cycle_id for cycle_id in listed if cycle_id not in refused]
    cleared = denied = left = 0
    for cycle_id in cycle_ids:
      # Asked per cycle: a pass can run for minutes, and an operator switching
      # the feature off in the middle of it means stop.
      if self._stop.is_set() or not await self._enabled():
        break
      try:
        outcome = await self._dispatcher.delete_expired_cycle(
          cycle_id, pause_seconds=self._pause, refusals=reported
        )
      except Exception as exc:
        log.exception(
          "Failed to delete expired broadcast cycle id=%s: %s", cycle_id, exc
        )
        left += 1
        continue
      if outcome is DeleteOutcome.FAILED:
        left += 1
      elif outcome is DeleteOutcome.REFUSED:
        refused.add(cycle_id)
        denied += 1
      else:
        cleared += 1
    if cycle_ids:
      log.info(
        "Expired broadcast messages: %d cycle(s) cleared, %d refused by Telegram, "
        "%d left to retry",
        cleared,
        denied,
        left,
      )
    return left
