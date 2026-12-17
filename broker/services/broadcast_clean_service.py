"""
broker/services/broadcast_clean_service.py — Deleting signal messages on request.

An operator can take the Telegram messages of past or running trades out of the
broadcast chats in one go (``POST /admin/broadcast-messages/clean``). A channel
can hold thousands of them and Telegram is called once per message, paced, so a
run takes minutes: the request only starts it, and the run carries on in the
background while the API reports how far it has come. Each trade is deleted by
the dispatcher, because it is the only writer of a broadcast message and holds
the per-cycle lock (:meth:`BroadcastDispatcher.clean_cycle`).

One run at a time, and at most ``TRADES_PER_RUN`` trades in it. The trades it
covers are listed when it starts, so what is posted afterwards is not touched. A
run cut short — by a restart, by the cap, or by Telegram not answering — is
finished by starting another: what is already gone is recorded as gone and not
listed again. Progress is kept in memory only.
"""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

from broker.domain.broadcast_clean import statuses_in
from broker.helpers import emoji_constants as em
from broker.interfaces import BroadcastMessageRepository, Notifier
from broker.interfaces.db_protocol import TelegramMessageCount
from broker.logger import get_logger
from broker.schemas.core import BroadcastCleanRunStateEnum, BroadcastCleanScopeEnum
from broker.services.broadcast_service import BroadcastDispatcher
from broker.services.notification_service import DeleteOutcome
from broker.settings import settings

log = get_logger(__name__)

#: Wait after each Telegram call, so a run does not push the chats into the
#: flood control the live broadcast shares with it.
PAUSE_SECONDS = 1.0
#: Tries at one trade while Telegram does not answer or asks for a wait, and the
#: shortest wait between two of them. A 429 sets its own, longer wait.
ATTEMPTS_PER_TRADE = 5
RETRY_WAIT_SECONDS = 5.0
#: Trades in a row that used up their tries before the run gives up: by then it
#: is Telegram or the database that is down, not one message.
MAX_FAILURES_IN_A_ROW = 5
#: How long shutdown waits for the trade being cleaned before cancelling it.
#: Well under the ten seconds Docker gives a container to stop.
STOP_TIMEOUT_SECONDS = 5.0
#: Trades one run takes, the oldest first. A trade averages three messages
#: (private and public bodies, a reply notice or two) and every message is a
#: paced Telegram call, so this is around half an hour of deleting: long enough
#: to clear a channel in a few runs, short enough that an operator can watch one
#: end, and bounded whatever the table holds. Raise it per request if you mean
#: to wait longer.
TRADES_PER_RUN = 500


class CleanInProgressError(Exception):
  """A clean run is already going."""


class CleanUnavailableError(Exception):
  """No clean run can start right now; the message says why."""


@dataclass
class CleanRun:
  """One clean run: what it was asked for and how far it has come."""

  scope: BroadcastCleanScopeEnum
  started_at: datetime
  state: BroadcastCleanRunStateEnum = BroadcastCleanRunStateEnum.RUNNING
  finished_at: datetime | None = None
  #: Trades listed when the run started, and how many it has been through.
  trades: int = 0
  processed: int = 0
  #: True when the cap left trades out: there is more to delete, and the next
  #: run picks up where this one stopped.
  capped: bool = False
  #: Messages and reply notices taken out of Telegram.
  deleted: int = 0
  #: Trades left with a message Telegram would not delete.
  refused: int = 0
  #: Trades left with a message because Telegram or the database did not answer.
  failed: int = 0


class BroadcastCleanService:
  """Runs an operator's clean of the broadcast chats in the background."""

  def __init__(
    self,
    *,
    repository: BroadcastMessageRepository,
    dispatcher: BroadcastDispatcher,
    notifier: Notifier,
    pause_seconds: float = PAUSE_SECONDS,
    retry_wait_seconds: float = RETRY_WAIT_SECONDS,
    stop_timeout_seconds: float = STOP_TIMEOUT_SECONDS,
    trades_per_run: int = TRADES_PER_RUN,
  ) -> None:
    self._repository = repository
    self._dispatcher = dispatcher
    self._notifier = notifier
    self._pause = pause_seconds
    self._retry_wait = retry_wait_seconds
    self._stop_timeout = stop_timeout_seconds
    self._trades_per_run = trades_per_run
    self._latest: CleanRun | None = None
    self._task: Optional[asyncio.Task] = None
    self._stop = asyncio.Event()

  @property
  def trades_per_run(self) -> int:
    """Trades one run takes unless the request asks for another number."""
    return self._trades_per_run

  @property
  def latest_run(self) -> CleanRun | None:
    """The run in progress, else the last one this process did, else None."""
    return self._latest

  async def counts(self) -> dict[BroadcastCleanScopeEnum, TelegramMessageCount]:
    """What each scope would find in Telegram right now."""
    per_status = await self._repository.count_messages_on_telegram()
    counts: dict[BroadcastCleanScopeEnum, TelegramMessageCount] = {}
    for scope in BroadcastCleanScopeEnum:
      covered = [
        per_status.get(status, TelegramMessageCount()) for status in statuses_in(scope)
      ]
      counts[scope] = TelegramMessageCount(
        trades=sum(count.trades for count in covered),
        messages=sum(count.messages for count in covered),
        unconfirmed=sum(count.unconfirmed for count in covered),
      )
    return counts

  async def start(self) -> None:
    """Accept clean runs. Nothing runs until one is asked for."""
    self._stop.clear()

  async def stop(self) -> None:
    """End the run in progress, cancelling it if it does not within seconds."""
    self._stop.set()
    if self._task is not None:
      try:
        await asyncio.wait_for(self._task, timeout=self._stop_timeout)
      except (asyncio.TimeoutError, asyncio.CancelledError):
        pass
      self._task = None

  async def start_clean(
    self,
    scope: BroadcastCleanScopeEnum,
    *,
    created_before: datetime | None = None,
    limit: int | None = None,
  ) -> CleanRun:
    """List the trades *scope* covers and start deleting their messages.

    *created_before* bounds the run to the trades that existed at a given
    moment — the moment an operator was shown what the clean would take. It is
    what keeps a confirmation answered later from covering trades broadcast
    since; without it, ``ALL`` would reach trades that were not even open when
    the question was asked.

    *limit* is how many trades this run takes, the oldest first
    (:data:`TRADES_PER_RUN` by default), and must be at least one: a run of no
    trades would report ``capped`` with nothing deleted, and a negative one is
    an error the database would raise. The run says in ``capped`` whether it
    left any out, so whoever started it knows to run it again rather than take
    "finished" for "nothing left".

    Returns as soon as the run is going. Raises :class:`ValueError` for a limit
    below one, :class:`CleanInProgressError` while another run is going, and
    :class:`CleanUnavailableError` when nothing could be deleted anyway.
    """
    if limit is not None and limit < 1:
      raise ValueError(f"A clean run takes at least one trade, not {limit}")
    if not settings.telegram.ENABLED:
      raise CleanUnavailableError("Telegram is switched off on the broker")
    if self._stop.is_set():
      raise CleanUnavailableError("The broker is shutting down")
    previous = self._latest
    if previous is not None and previous.state is BroadcastCleanRunStateEnum.RUNNING:
      raise CleanInProgressError

    cap = self._trades_per_run if limit is None else limit
    run = CleanRun(scope=scope, started_at=datetime.now(timezone.utc))
    # Claimed before the first await: a second request arriving while the trades
    # are being listed has to find a run going.
    self._latest = run
    try:
      cycle_ids = await self._repository.list_cycle_ids_on_telegram(
        statuses=statuses_in(scope),
        created_before=created_before,
        # One more than the cap, which is how the run knows there is a next one
        # to do without counting the whole table again.
        limit=cap + 1,
      )
    except BaseException:
      self._latest = previous
      raise

    run.capped = len(cycle_ids) > cap
    cycle_ids = cycle_ids[:cap]
    run.trades = len(cycle_ids)
    self._task = asyncio.create_task(
      self._work(run, cycle_ids), name="broadcast-clean-run"
    )
    log.info(
      "Broadcast clean started scope=%s trades=%d capped=%s",
      scope.value,
      run.trades,
      run.capped,
    )
    return run

  async def _work(self, run: CleanRun, cycle_ids: list[uuid.UUID]) -> None:
    final = BroadcastCleanRunStateEnum.STOPPED
    try:
      final = await self._clean_all(run, cycle_ids)
    except Exception as exc:
      log.exception("Broadcast clean run failed: %s", exc)
      final = BroadcastCleanRunStateEnum.FAILED
    finally:
      # Also on a cancellation, which leaves ``final`` at STOPPED: a run left
      # RUNNING would refuse every later one.
      run.state = final
      run.finished_at = datetime.now(timezone.utc)
    log.info(
      "Broadcast clean %s scope=%s trades=%d/%d deleted=%d refused=%d failed=%d",
      final.value.lower(),
      run.scope.value,
      run.processed,
      run.trades,
      run.deleted,
      run.refused,
      run.failed,
    )
    if final is not BroadcastCleanRunStateEnum.STOPPED:
      await self._report(run)

  async def _clean_all(
    self, run: CleanRun, cycle_ids: list[uuid.UUID]
  ) -> BroadcastCleanRunStateEnum:
    failures_in_a_row = 0
    for cycle_id in cycle_ids:
      if self._stop.is_set():
        return BroadcastCleanRunStateEnum.STOPPED
      outcome = await self._clean_trade(cycle_id, run)
      if outcome is None:
        return BroadcastCleanRunStateEnum.STOPPED
      run.processed += 1
      if outcome is DeleteOutcome.FAILED:
        run.failed += 1
        failures_in_a_row += 1
        if failures_in_a_row >= MAX_FAILURES_IN_A_ROW:
          return BroadcastCleanRunStateEnum.FAILED
        continue
      failures_in_a_row = 0
      if outcome is DeleteOutcome.REFUSED:
        run.refused += 1
    return BroadcastCleanRunStateEnum.FINISHED

  async def _clean_trade(
    self, cycle_id: uuid.UUID, run: CleanRun
  ) -> DeleteOutcome | None:
    """Clean one trade, waiting and trying again while that may help.

    None when the run was stopped during a wait.
    """
    for attempt in range(1, ATTEMPTS_PER_TRADE + 1):
      try:
        deletion = await self._dispatcher.clean_cycle(
          cycle_id, scope=run.scope, pause_seconds=self._pause
        )
      except Exception as exc:
        log.exception("Failed to clean broadcast cycle id=%s: %s", cycle_id, exc)
        return DeleteOutcome.FAILED
      run.deleted += deletion.deleted
      if deletion.outcome is not DeleteOutcome.FAILED:
        return deletion.outcome
      if attempt < ATTEMPTS_PER_TRADE and await self._sleep(
        max(deletion.retry_after, self._retry_wait)
      ):
        return None
    return DeleteOutcome.FAILED

  async def _sleep(self, seconds: float) -> bool:
    """Wait *seconds*, or less if the service is stopped. True when it was."""
    try:
      await asyncio.wait_for(self._stop.wait(), timeout=seconds)
    except asyncio.TimeoutError:
      return False
    return True

  async def _report(self, run: CleanRun) -> None:
    """Tell the management chat how the run ended."""
    lines = [
      f"{em.GEAR} <b>Signal messages clean: {run.state.value}</b>",
      f"Scope: <code>{run.scope.value}</code>",
      f"Trades: <b>{run.processed}/{run.trades}</b>",
      f"Deleted: <b>{run.deleted}</b> message(s)",
    ]
    if run.refused:
      lines.append(
        f"Refused by Telegram: <b>{run.refused}</b> trade(s). Check that the bot is "
        "an admin with the 'Delete messages' right in every broadcast chat."
      )
    if run.failed:
      lines.append(f"Failed: <b>{run.failed}</b> trade(s). Run the clean again.")
    if run.capped:
      lines.append(
        f"Only the oldest <b>{run.trades}</b> trade(s) were taken. There are "
        "more: run the clean again."
      )
    if run.state is BroadcastCleanRunStateEnum.FAILED:
      lines.append("The run stopped early. Run the clean again later.")
    try:
      await self._notifier.send_message("\n".join(lines))
    except Exception as exc:
      log.warning("Broadcast clean report not sent: %s", exc)
