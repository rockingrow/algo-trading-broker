"""
broker/services/broadcast_notice_expiry_job.py — Deletes old reply notices from
the public broadcast chats.

Every action of a trade posts a short reply under its message. The reply exists
to raise a notification; a day later it is clutter, so this job deletes it.

Each reply is timed from **its own posting**, not from the close or the collapse
of its trade: Telegram refuses to delete a message older than 48 hours, and the
TP1 reply of a trade that runs for days would be past that by the time the trade
ends. The sweep is hourly so a refused or unanswered delete gets several more
tries before that limit.

An operator's clean run makes the replies of the cleaned trades due at once and
calls :meth:`BroadcastNoticeExpiryJob.wake`. Private chats keep their replies:
only the public ones are ever queued (see ``upsert_chat``).

No cycle lock is taken. Nothing edits a reply, so a delete cannot race a
delivery of the same trade.

The job has a notifier of its own, so a 429 on a delete opens a window for the
deletes only and never holds back a live signal. The reverse does apply: a chat
the live broadcast is waiting on is left alone.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Optional

from broker.constants import PUBLIC_REPLY_TTL_KEY
from broker.domain.broadcast_expiry import resolve_notice_ttl_seconds
from broker.interfaces import BroadcastMessageRepository, SettingRepository
from broker.logger import get_logger
from broker.services.notification_service import (
  BroadcastNotifier,
  DeleteOutcome,
  parse_chat_targets,
)
from broker.settings import settings

log = get_logger(__name__)

SWEEP_SECONDS = 3600.0
#: Gap before the next sweep when a timeout, a rate limit or the database left
#: something undone.
RETRY_SECONDS = 300.0
#: Wait after each Telegram call. A group takes about 20 messages a minute and
#: Telegram does not say whether deletes count, so assume they do and leave at
#: least half of it to the live broadcast.
PAUSE_SECONDS = 6.0
#: Telegram refuses to delete a message older than this.
DELETE_WINDOW = timedelta(hours=48)
#: How long shutdown waits before cancelling. A delete cut off is asked again,
#: and Telegram answers that the message is gone.
STOP_TIMEOUT_SECONDS = 5.0


class BroadcastNoticeExpiryJob:
  """Background task that deletes public reply notices past their lifetime."""

  def __init__(
    self,
    *,
    repository: BroadcastMessageRepository,
    setting_repository: SettingRepository,
    notifier: BroadcastNotifier,
    live_notifier: BroadcastNotifier,
    clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    sweep_seconds: float = SWEEP_SECONDS,
    retry_seconds: float = RETRY_SECONDS,
    pause_seconds: float = PAUSE_SECONDS,
  ) -> None:
    self._repository = repository
    self._settings = setting_repository
    self._notifier = notifier
    self._live_notifier = live_notifier
    self._clock = clock
    self._sweep = sweep_seconds
    self._retry = retry_seconds
    self._pause = pause_seconds
    self._stopping = False
    self._wake = asyncio.Event()
    self._task: Optional[asyncio.Task] = None

  async def start(self) -> None:
    self._stopping = False
    self._task = asyncio.create_task(self._run(), name="broadcast-notice-expiry-job")
    log.info("Broadcast notice expiry job started.")

  async def stop(self) -> None:
    self._stopping = True
    self._wake.set()
    if self._task is not None:
      try:
        await asyncio.wait_for(self._task, timeout=STOP_TIMEOUT_SECONDS)
      except (asyncio.TimeoutError, asyncio.CancelledError):
        pass
      self._task = None
    log.info("Broadcast notice expiry job stopped.")

  def wake(self) -> None:
    """Sweep now, or once more right after the sweep in progress."""
    self._wake.set()

  async def _run(self) -> None:
    while not self._stopping:
      # Cleared before the sweep: a wake that arrives during it is kept.
      self._wake.clear()
      try:
        complete = await self.run_once()
      except Exception as exc:
        log.exception("Broadcast notice sweep failed: %s", exc)
        complete = False
      if self._stopping:
        return
      try:
        await asyncio.wait_for(
          self._wake.wait(), timeout=self._sweep if complete else self._retry
        )
      except asyncio.TimeoutError:
        pass

  async def _ttl_seconds(self) -> int:
    # Strict: a setting that cannot be read must not read as "on", because a
    # deleted message cannot be put back.
    return resolve_notice_ttl_seconds(
      await self._settings.get_strict(PUBLIC_REPLY_TTL_KEY)
    )

  async def run_once(self) -> bool:
    """One sweep. False when something is worth trying again soon."""
    if not settings.telegram.ENABLED:
      return True
    ttl_seconds = await self._ttl_seconds()
    now = self._clock()
    lapsed = await self._repository.drop_lapsed_notices(
      posted_before=now - DELETE_WINDOW
    )
    if not ttl_seconds:
      return True
    if lapsed:
      log.error(
        "%d public reply notice(s) stay in Telegram: they were not deleted within "
        "48 hours, after which Telegram refuses. Check that the bot can still "
        "post in the public broadcast chats.",
        lapsed,
      )

    notices = await self._repository.list_due_notices(
      posted_before=now - timedelta(seconds=ttl_seconds)
    )
    deleted = refused = failed = 0
    interrupted = False
    for notice in notices:
      # Asked per reply: a sweep can run for an hour, and an operator who
      # switches this off in the middle of it means stop.
      if self._stopping or await self._ttl_seconds() != ttl_seconds:
        interrupted = True
        break
      targets = parse_chat_targets(notice.chat_id)
      if not targets:
        refused += 1
        continue
      if any(
        notifier.cooldown_remaining(targets[0]) > 0
        for notifier in (self._notifier, self._live_notifier)
      ):
        # Asking inside the window only pushes it further out.
        failed += 1
        continue
      outcome = await self._notifier.delete_message(targets[0], notice.message_id)
      if outcome is DeleteOutcome.OK:
        await self._repository.forget_notice(notice.id)
        deleted += 1
      elif outcome is DeleteOutcome.REFUSED:
        refused += 1
      else:
        failed += 1
      if self._pause > 0:
        await asyncio.sleep(self._pause)
    if notices:
      log.info(
        "Public reply notices: %d deleted, %d refused, %d unanswered",
        deleted,
        refused,
        failed,
      )
    return failed == 0 and not interrupted
