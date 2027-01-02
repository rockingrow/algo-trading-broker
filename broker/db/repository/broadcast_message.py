"""
broker/db/repository/broadcast_message.py — broadcast cycles, per-chat messages and
their write log
(``SqlAlchemyBroadcastMessageRepository``).
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from typing import Optional

from sqlalchemy import and_, any_, case, cast, delete, distinct, func, or_, select
from sqlalchemy.dialects.postgresql import ARRAY, UUID
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from broker.constants import CLOSED_MESSAGE_EXPIRY_KEY, CLOSED_MESSAGE_TTL_KEY
from broker.db.models import (
  BroadcastMessage,
  BroadcastMessageChat,
  BroadcastMessageLog,
  BroadcastMessageWorker,
  BroadcastNotice,
  BrokerSetting,
)
from broker.domain.broadcast_expiry import (
  COLLAPSED_STATES,
  is_expiry_enabled,
  resolve_ttl_seconds,
)
from broker.domain.broadcast_status import (
  REOPEN_KEY,
  WORKERS_CLOSE_SOURCE,
  closing_action_for_workers,
  closing_event,
  fold_status,
  is_reopen_event,
  merge_status,
  status_for_action,
)
from broker.domain.trade_status import TradeStatusPolicy
from broker.db.repository import _session
from broker.logger import get_logger
from broker.schemas.account_schema import MarketTypeEnum
from broker.interfaces.db_protocol import (
  BroadcastCycleView,
  DueNotice,
  TelegramMessageCount,
)
from broker.schemas.core import (
  BroadcastAudienceEnum,
  BroadcastLogKindEnum,
  BroadcastLogStatusEnum,
  BroadcastStatusEnum,
  BroadcastTelegramStateEnum,
  SignalActionEnum,
)
from broker.schemas.trade_schema import TradeStatusEnum

log = get_logger(__name__)

#: Stateless lifecycle rules, shared the way ``merge_status`` above is: the
#: worker rows this module writes must rank statuses exactly as the trade rows
#: and the cycle header do, or the three disagree about one position.
_STATUS_POLICY = TradeStatusPolicy()


class SqlAlchemyBroadcastMessageRepository:
  """Owns every table behind the one-message-per-signal-cycle Telegram
  broadcast: the cycle itself, its per-chat messages, the workers that executed
  it, and the append-only write log that drives delivery.

  Nothing here talks to Telegram. Writers record a change and append a log row
  in the same transaction; a Postgres trigger notifies, and the dispatcher
  reads the log back out (see ``broker/services/broadcast_service.py``). Two
  rules make that safe under concurrency:

  * every write that touches a cycle takes a ``FOR UPDATE`` row lock on it, so
    two signals arriving together queue instead of both reading the same
    ``events`` list and one overwriting the other's append;
  * the lock also hands out ``last_seq``, the cycle's version, which the
    dispatcher compares against each chat's ``delivered_seq`` so a slow
    delivery can never replace a newer message body with an older one.
  """

  # ── Writers ────────────────────────────────────────────────────────

  async def record_event(
    self,
    *,
    strategy: str,
    signal_uxid: str,
    symbol: str,
    timeframe: str | None,
    action: SignalActionEnum,
    event: dict,
  ) -> BroadcastMessage | None:
    """Find-or-create the cycle for ``(symbol, strategy, signal_uxid)``, append
    *event* to it and log the change. Returns the up-to-date row, or None on
    failure.

    This is one call rather than a get + create/update pair because the unique
    key is exactly what makes the cycle idempotent: two signals of the same
    trade arriving close together (or a JetStream redelivery racing the retry
    job) must converge on one row. A losing insert raises ``IntegrityError``,
    which is retried once — the second pass finds the winner's row and takes
    the update branch.

    Replays are also de-duplicated inside the cycle: an event whose action and
    timestamp match the last recorded one is not appended a second time, and
    logs no change, so a redelivered signal costs nothing instead of doubling a
    line in the message.
    """
    for attempt in (1, 2):
      try:
        async with _session.get_session() as session:
          row = await self._locked_cycle(session, symbol, strategy, signal_uxid)

          if row is None:
            row = BroadcastMessage(
              id=uuid.uuid4(),
              strategy=strategy,
              signal_uxid=signal_uxid,
              symbol=symbol,
              timeframe=timeframe,
              actions=action.value,
              latest_action=action,
              status=status_for_action(action),
              events=[event],
              last_seq=1,
            )
            if row.status == BroadcastStatusEnum.CLOSED:
              await _stamp_expiry(session, [row])
            session.add(row)
            await session.flush()
            session.add(
              _log_entry(row, seq=1, kind=BroadcastLogKindEnum.SIGNAL, payload=event)
            )
            await session.flush()
            await session.refresh(row)
            log.info(
              "broadcast cycle opened symbol=%s strategy=%s signal_uxid=%s action=%s",
              symbol,
              strategy,
              signal_uxid,
              action.value,
            )
            return row

          if _is_duplicate_event(row.events, event):
            # A replay: the cycle already shows this line, so there is nothing
            # to deliver. Returning the row keeps the caller's flow uniform.
            log.debug(
              "broadcast cycle replay ignored symbol=%s strategy=%s signal_uxid=%s "
              "action=%s",
              symbol,
              strategy,
              signal_uxid,
              action.value,
            )
            return row

          was_closed = row.status == BroadcastStatusEnum.CLOSED
          _append_event(session, row, action, event)
          if not was_closed and row.status == BroadcastStatusEnum.CLOSED:
            await _stamp_expiry(session, [row])
          await session.flush()
          await session.refresh(row)
          log.debug(
            "broadcast cycle updated symbol=%s strategy=%s signal_uxid=%s "
            "action=%s seq=%d",
            symbol,
            strategy,
            signal_uxid,
            action.value,
            row.last_seq,
          )
          return row
      except IntegrityError:
        if attempt == 1:
          log.debug(
            "broadcast cycle insert raced symbol=%s strategy=%s signal_uxid=%s "
            "— retrying",
            symbol,
            strategy,
            signal_uxid,
          )
          continue
        log.exception(
          "Failed to record broadcast event symbol=%s strategy=%s signal_uxid=%s",
          symbol,
          strategy,
          signal_uxid,
        )
        return None
      except Exception as exc:
        log.exception(
          "Failed to record broadcast event symbol=%s strategy=%s signal_uxid=%s: %s",
          symbol,
          strategy,
          signal_uxid,
          exc,
        )
        return None
    return None

  async def count_open_cycles_without_workers(
    self, *, strategy: str | None = None, symbol: str | None = None
  ) -> int:
    """Open cycles that no worker took, or that every worker rejected.

    A market or gateway filter on a FLAT can never select these: the cycle does
    not record a market, only its workers do.
    """
    query = (
      select(func.count())
      .select_from(BroadcastMessage)
      .where(
        BroadcastMessage.status.in_(_OPEN_STATUSES),
        ~select(BroadcastMessageWorker.id)
        .where(
          BroadcastMessageWorker.broadcast_message_id == BroadcastMessage.id,
          BroadcastMessageWorker.latest_status != TradeStatusEnum.REJECTED,
        )
        .exists(),
      )
    )
    if strategy:
      query = query.where(BroadcastMessage.strategy == strategy)
    if symbol:
      query = query.where(BroadcastMessage.symbol == symbol)
    async with _session.get_session() as session:
      return (await session.execute(query)).scalar_one()

  async def close_open_cycles(
    self,
    *,
    event: dict,
    strategy: str | None = None,
    symbol: str | None = None,
    account_id: str | None = None,
    market: MarketTypeEnum | None = None,
    gateway: str | None = None,
    single_cycle: bool = False,
  ) -> list[BroadcastMessage]:
    """Append a FLAT *event* to every cycle still open in the given scope.

    This is how an operator's FLAT (admin API, Telegram ``/flat``, a trade
    card's Exit) reaches the broadcast: the directive itself only goes to the
    workers, so without it the header kept reading RUNNING until the strategy
    happened to send its own exit — which it never does for a position the
    operator closed. Writing a real event, through the same append the signal
    path uses, keeps the body rebuildable from ``events`` and lets the
    dispatcher announce the close like any other.

    Only ``RUNNING`` / ``TP1`` cycles are touched, so a repeated FLAT adds no
    second line. For a market, gateway or account filter, at least one
    matching worker must have taken the cycle and no worker outside the
    filter may still hold it. A strategy or symbol alone can also close
    cycles with no workers.

    *single_cycle* is for a FLAT aimed at one position (a trade card's Exit):
    the scope can match several concurrent cycles of one strategy + symbol and
    a trade row does not say which one is its own, so when more than one
    matches, none is closed rather than the wrong ones.

    Returns the closed cycles; an empty list on failure (logged).
    """
    try:
      async with _session.get_session() as session:
        query = select(BroadcastMessage).where(
          BroadcastMessage.status.in_(_OPEN_STATUSES)
        )
        if strategy:
          query = query.where(BroadcastMessage.strategy == strategy)
        if symbol:
          query = query.where(BroadcastMessage.symbol == symbol)
        if account_id is not None or market is not None or gateway is not None:
          on_cycle = BroadcastMessageWorker.broadcast_message_id == BroadcastMessage.id
          in_scope = _worker_in_scope(account_id, market, gateway)
          # A missing market or gateway cannot prove that a holder received
          # the FLAT. IS NOT TRUE includes SQL NULL as well as false.
          query = query.where(
            select(BroadcastMessageWorker.id)
            .where(
              on_cycle,
              in_scope,
              BroadcastMessageWorker.latest_status != TradeStatusEnum.REJECTED,
            )
            .exists(),
            ~select(BroadcastMessageWorker.id)
            .where(
              on_cycle,
              in_scope.is_not(True),
              BroadcastMessageWorker.latest_status.in_(_HOLDING_STATUSES),
            )
            .exists(),
          )
        # Same row lock the writers take, in a stable order so two FLATs
        # overlapping in scope queue instead of deadlocking.
        result = await session.execute(
          query.order_by(BroadcastMessage.id).with_for_update()
        )
        rows = list(result.scalars().all())
        if single_cycle and len(rows) > 1:
          log.warning(
            "admin FLAT matches %d broadcast cycles strategy=%s symbol=%s "
            "account_id=%s — none closed, the position's own cycle is ambiguous",
            len(rows),
            strategy,
            symbol,
            account_id,
          )
          return []
        for row in rows:
          _append_event(session, row, SignalActionEnum.FLAT, dict(event))
        await _stamp_expiry(session, rows)
        await session.flush()
        return rows
    except Exception as exc:
      log.exception(
        "Failed to close broadcast cycles strategy=%s symbol=%s account_id=%s: %s",
        strategy,
        symbol,
        account_id,
        exc,
      )
      return []

  async def record_worker_execution(
    self,
    *,
    symbol: str,
    strategy: str,
    signal_uxid: str,
    worker_id: str,
    account_id: str,
    market: MarketTypeEnum | None,
    gateway: str | None,
    latest_status: TradeStatusEnum,
    latest_action: str | None = None,
    reject_reason: str | None = None,
    event_at: datetime | None = None,
    closed_price: float | None = None,
  ) -> BroadcastMessage | None:
    """Record that *worker_id* executed the cycle, and log the change.

    Returns the cycle (so the caller can log it), or None when there is no
    cycle for ``(symbol, strategy, signal_uxid)`` — a worker can report a trade
    for a signal that was never broadcast (Telegram off at the time, an older signal
    predating the cycle tables), and that is not an error.

    A database error is **raised**, not logged and swallowed. The TRADE
    consumer acks a report once this returns, and the Workers table is rebuilt
    from these rows alone: a write lost to a connection blip on the closing
    report left the account showing ``OPENED`` for the rest of the cycle's
    life, with nothing to replay it from. Raising lets the consumer NAK the
    report so JetStream delivers it again.

    A repeat of the status a worker already showed is dropped without touching
    ``last_seq``: TRADE events are chatty, and re-rendering an identical table
    would spend a Telegram edit per event for no visible change. So is a
    report that would move the row *backwards* through the trade lifecycle —
    the row holds current state, and a redelivered older report must not
    advertise a closed position as live again.

    When this report takes the last holding account out of a cycle that is
    still open, the cycle is closed too (see :meth:`_close_if_workers_out`).
    *closed_price* is the price that report closed at, shown on that line.
    """
    async with _session.get_session() as session:
      row = await self._locked_cycle(session, symbol, strategy, signal_uxid)
      if row is None:
        return None

      result = await session.execute(
        select(BroadcastMessageWorker).where(
          BroadcastMessageWorker.broadcast_message_id == row.id,
          BroadcastMessageWorker.worker_id == worker_id,
        )
      )
      worker: Optional[BroadcastMessageWorker] = result.scalars().first()
      now = event_at or datetime.now(timezone.utc)

      if worker is not None:
        unchanged = (
          worker.latest_status == latest_status
          and worker.latest_action == latest_action
        )
        if unchanged:
          return row
        # The row's lifecycle only runs forward, the way the cycle's own
        # header does (``merge_status``) and the way the trade row does
        # (``TradeRepository.upsert_by_position_event``). A TRADE report
        # NAK-ed and redelivered after a later one landed would otherwise
        # take the account's Status column back to OPENED while the trade is
        # out, and a rejection arriving after the account took the cycle
        # would both deny it ever held the position and drop it out of an
        # operator FLAT's scope (``close_open_cycles``).
        if _STATUS_POLICY.is_downgrade(latest_status, worker.latest_status):
          log.debug(
            "broadcast worker report ignored as a downgrade symbol=%s "
            "strategy=%s signal_uxid=%s worker_id=%s %s -> %s",
            symbol,
            strategy,
            signal_uxid,
            worker_id,
            worker.latest_status,
            latest_status,
          )
          return row
        worker.latest_status = latest_status
        worker.latest_action = latest_action
        worker.reject_reason = reject_reason
        worker.last_event_at = now
        if market is not None:
          worker.market = market
        if gateway is not None:
          worker.gateway = gateway
      else:
        worker = BroadcastMessageWorker(
          id=uuid.uuid4(),
          broadcast_message_id=row.id,
          worker_id=worker_id,
          account_id=account_id,
          market=market,
          gateway=gateway,
          latest_status=latest_status,
          latest_action=latest_action,
          reject_reason=reject_reason,
          last_event_at=now,
        )
        session.add(worker)

      row.last_seq = (row.last_seq or 0) + 1
      session.add(
        _log_entry(
          row,
          seq=row.last_seq,
          kind=BroadcastLogKindEnum.EXECUTION,
          payload={
            "worker_id": worker_id,
            "account_id": account_id,
            "status": getattr(latest_status, "value", str(latest_status)),
            "action": latest_action,
          },
        )
      )
      self._reopen_for_late_holder(session, row, worker, now=now)
      await self._close_if_workers_out(
        session, row, worker, closed_price=closed_price, now=now
      )
      await session.flush()
      await session.refresh(row)
      log.debug(
        "broadcast worker recorded symbol=%s strategy=%s signal_uxid=%s "
        "worker_id=%s status=%s",
        symbol,
        strategy,
        signal_uxid,
        worker_id,
        latest_status,
      )
      return row

  def _reopen_for_late_holder(
    self,
    session: AsyncSession,
    row: BroadcastMessage,
    worker: BroadcastMessageWorker,
    *,
    now: datetime,
  ) -> None:
    """Undo a workers' close when *worker* now holds the cycle.

    The workers' close is decided from the accounts that have reported so
    far, and an account can take the trade after the others left it: a
    worker that was offline gets the signal replayed in its
    ``WORKER_CONNECTED_ACK`` and opens hours later, or its OPENED report is
    NAK-ed and lands after another account's close. Left CLOSED — which is
    terminal — the header and the PUBLIC channel would call the trade over
    while that account is in it, and an account-scoped FLAT would skip the
    cycle (it only closes ``RUNNING`` / ``TP1``).

    Only a close the workers made is undone, and only while it is the cycle's
    last event: a strategy exit or an operator FLAT is the trade's own end and
    stays final. The cycle goes back to the status its events had before the
    close, through an event of its own, so the body and the reply notices are
    still rebuilt from ``events`` alone and every chat is told the trade is
    live again. A redelivered OPENED of an account that has already closed is
    not a late holder: ``record_worker_execution`` drops it as a downgrade
    before this runs.
    """
    if worker.latest_status not in _HOLDING_STATUSES:
      return
    if row.status != BroadcastStatusEnum.CLOSED:
      return
    events = [event for event in (row.events or []) if isinstance(event, dict)]
    if len(events) < 2:
      return
    last = events[-1]
    if last.get("source") != WORKERS_CLOSE_SOURCE or is_reopen_event(last):
      return
    try:
      entry = SignalActionEnum(events[0].get("action"))
    except ValueError:
      return
    restored = fold_status(events[:-1]) or BroadcastStatusEnum.RUNNING
    if restored == BroadcastStatusEnum.CLOSED:
      return
    _append_event(
      session,
      row,
      entry,
      {
        "signal_id": None,
        "action": entry.value,
        "source": WORKERS_CLOSE_SOURCE,
        REOPEN_KEY: True,
        "status": restored.value,
        "price": None,
        "quantity": None,
        "sl": None,
        "tp1": None,
        "tp2": None,
        "risk_percent": None,
        "timestamp": now.isoformat(),
        "attempt": None,
      },
      status=restored,
    )
    # The trade is live again, so it no longer has a deadline; its next close
    # stamps a new one. Chats whose message was already collapsed have the full
    # body edited back in by the dispatcher.
    row.expires_at = None
    log.info(
      "broadcast cycle reopened by a late holder symbol=%s strategy=%s "
      "signal_uxid=%s worker_id=%s status=%s",
      row.symbol,
      row.strategy,
      row.signal_uxid,
      worker.worker_id,
      restored.value,
    )

  async def _close_if_workers_out(
    self,
    session: AsyncSession,
    row: BroadcastMessage,
    worker: BroadcastMessageWorker,
    *,
    closed_price: float | None,
    now: datetime,
  ) -> None:
    """Close *row* when *worker*'s report took the last holding account out.

    A strategy does not always send its own exit: when the broker or the
    terminal closes the position first (an SL hit on MT5, a liquidation), the
    header kept reading ``RUNNING`` until an operator FLAT swept it — a quarter
    of all cycles in production ended that way. So once the cycle has been
    taken by at least one account (a ``REJECTED`` row never held it) and no
    account still holds it (``OPENED`` / ``PARTIALLY_CLOSED``), a closing event
    is appended through the same :func:`_append_event` the strategy and the
    operator FLAT use, which flips the header, adds the Actions line and the
    reply notice in every chat. ``source`` marks it as the broker's own close.

    Runs under the caller's lock on *row*. The other workers are read from the
    table and *worker* from memory, since its change is not flushed yet. A
    cycle no account took — every worker refused it, or none reported — keeps
    waiting for the strategy, and a closed cycle is left alone: CLOSED is
    terminal, so a second close would only repeat the line.
    """
    if row.status not in _OPEN_STATUSES:
      return
    if worker.latest_status in _HOLDING_STATUSES:
      return
    result = await session.execute(
      select(BroadcastMessageWorker).where(
        BroadcastMessageWorker.broadcast_message_id == row.id,
        BroadcastMessageWorker.worker_id != worker.worker_id,
      )
    )
    workers = [*result.scalars().all(), worker]
    if any(other.latest_status in _HOLDING_STATUSES for other in workers):
      return
    takers = [
      other for other in workers if other.latest_status != TradeStatusEnum.REJECTED
    ]
    if not takers:
      return
    action = closing_action_for_workers(other.latest_action for other in takers)
    _append_event(
      session,
      row,
      action,
      {
        "signal_id": None,
        "action": action.value,
        "source": WORKERS_CLOSE_SOURCE,
        "price": closed_price,
        "quantity": None,
        "sl": None,
        "tp1": None,
        "tp2": None,
        "risk_percent": None,
        "timestamp": now.isoformat(),
        "attempt": None,
      },
    )
    await _stamp_expiry(session, [row])
    log.info(
      "broadcast cycle closed by its workers symbol=%s strategy=%s "
      "signal_uxid=%s action=%s workers=%d",
      row.symbol,
      row.strategy,
      row.signal_uxid,
      action.value,
      len(takers),
    )

  # ── Dispatcher side ────────────────────────────────────────────────

  async def claim_pending_logs(
    self, broadcast_message_id: uuid.UUID, *, max_attempts: int
  ) -> list[BroadcastMessageLog]:
    """Take ownership of a cycle's undelivered write-log entries.

    Flips them ``PENDING`` → ``SENDING`` and bumps their attempt counter inside
    one short transaction (no Telegram call is made while a lock is held), so a
    second dispatcher — or the sweeper running alongside the listener — cannot
    pick up the same entries. Entries past ``max_attempts`` are left alone;
    ``finish_logs`` is what marks them FAILED. So are entries still backing
    off from a failed pass (see :func:`_retry_due`): a notification for the
    cycle's next event claims that event, not a retry that is not due yet.
    """
    try:
      async with _session.get_session() as session:
        # Locking the cycle serialises against the writers, so a claim never
        # races an in-flight append of the next seq.
        await session.execute(
          select(BroadcastMessage)
          .where(BroadcastMessage.id == broadcast_message_id)
          .with_for_update()
        )
        result = await session.execute(
          select(BroadcastMessageLog)
          .where(
            BroadcastMessageLog.broadcast_message_id == broadcast_message_id,
            BroadcastMessageLog.status == BroadcastLogStatusEnum.PENDING,
            BroadcastMessageLog.attempts < max_attempts,
          )
          .order_by(BroadcastMessageLog.seq.asc())
          .with_for_update(skip_locked=True)
        )
        now = datetime.now(timezone.utc)
        rows = [
          row
          for row in result.scalars().all()
          if _retry_due(row.attempts, row.updatedAt, now)
        ]
        for row in rows:
          row.status = BroadcastLogStatusEnum.SENDING
          row.attempts += 1
        await session.flush()
        return rows
    except Exception as exc:
      log.exception(
        "Failed to claim broadcast logs broadcast_message_id=%s: %s",
        broadcast_message_id,
        exc,
      )
      return []

  async def finish_logs(
    self,
    log_ids: list[uuid.UUID],
    *,
    delivered: bool,
    error: str | None = None,
    max_attempts: int | None = None,
  ) -> bool:
    """Close out claimed entries: DELIVERED, or back to PENDING for another
    pass — FAILED once they have used up ``max_attempts``."""
    if not log_ids:
      return True
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(BroadcastMessageLog).where(BroadcastMessageLog.id.in_(log_ids))
        )
        for row in result.scalars().all():
          if delivered:
            row.status = BroadcastLogStatusEnum.DELIVERED
            row.delivered_at = datetime.now(timezone.utc)
            row.last_error = None
            continue
          row.last_error = (error or "")[:255] or None
          exhausted = max_attempts is not None and row.attempts >= max_attempts
          row.status = (
            BroadcastLogStatusEnum.FAILED
            if exhausted
            else BroadcastLogStatusEnum.PENDING
          )
      return True
    except Exception as exc:
      log.exception("Failed to finish broadcast logs: %s", exc)
      return False

  async def defer_logs(self, log_ids: list[uuid.UUID], *, reason: str) -> bool:
    """Hand claimed entries back as ``PENDING`` without spending an attempt.

    A deferral is not a failed delivery: nothing was tried, because the
    configuration said not to broadcast right now. The attempt counter is
    rolled back so a cycle parked for a day of silence is not quietly
    exhausted past ``max_attempts`` and dropped — it waits for the setting to
    change, then delivers the edit it owes.
    """
    if not log_ids:
      return True
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(BroadcastMessageLog).where(BroadcastMessageLog.id.in_(log_ids))
        )
        for row in result.scalars().all():
          row.status = BroadcastLogStatusEnum.PENDING
          row.attempts = max(0, (row.attempts or 0) - 1)
          row.last_error = (reason or "")[:255] or None
      return True
    except Exception as exc:
      log.exception("Failed to defer broadcast logs: %s", exc)
      return False

  async def list_cycles_with_pending_logs(
    self, *, max_attempts: int, stale_after_seconds: int, limit: int = 50
  ) -> list[uuid.UUID]:
    """Cycles holding work the dispatcher has not delivered.

    This is the safety net under ``pg_notify``: a notification is fire-and-
    forget, so anything appended while the broker was down (or while its
    listener connection was broken) would otherwise sit unseen. Entries stuck
    in ``SENDING`` past *stale_after_seconds* are picked up too — that state
    only survives a dispatcher that died mid-delivery.

    A ``PENDING`` entry that already failed a pass is only listed once its
    backoff has run out (:func:`_retry_due`). The rule is applied here in
    Python, on the handful of undelivered rows, so it stays one readable
    function rather than interval arithmetic in SQL; only the four columns it
    needs are read, never the entries' payloads. Cycles come oldest entry
    first — ``seq`` restarts at 1 in every cycle, so ordering by it said
    nothing about which cycle has waited longest.
    """
    now = datetime.now(timezone.utc)
    threshold = now - timedelta(seconds=stale_after_seconds)
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(
            BroadcastMessageLog.broadcast_message_id,
            BroadcastMessageLog.status,
            BroadcastMessageLog.attempts,
            BroadcastMessageLog.updatedAt,
          )
          .where(
            BroadcastMessageLog.attempts < max_attempts,
            or_(
              BroadcastMessageLog.status == BroadcastLogStatusEnum.PENDING,
              and_(
                BroadcastMessageLog.status == BroadcastLogStatusEnum.SENDING,
                BroadcastMessageLog.updatedAt < threshold,
              ),
            ),
          )
          .order_by(BroadcastMessageLog.createdAt.asc())
        )
        cycle_ids: list[uuid.UUID] = []
        for row in result.all():
          if row.broadcast_message_id in cycle_ids:
            continue
          if row.status == BroadcastLogStatusEnum.PENDING and not _retry_due(
            row.attempts, row.updatedAt, now
          ):
            continue
          cycle_ids.append(row.broadcast_message_id)
          if len(cycle_ids) >= limit:
            break
        return cycle_ids
    except Exception as exc:
      log.exception("Failed to list cycles with pending broadcast logs: %s", exc)
      return []

  async def reclaim_stale_logs(self, *, stale_after_seconds: int) -> int:
    """Return entries stranded in ``SENDING`` to ``PENDING`` so they can be
    claimed again. Called by the sweeper before it dispatches."""
    threshold = datetime.now(timezone.utc) - timedelta(seconds=stale_after_seconds)
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(BroadcastMessageLog).where(
            BroadcastMessageLog.status == BroadcastLogStatusEnum.SENDING,
            BroadcastMessageLog.updatedAt < threshold,
          )
        )
        rows = list(result.scalars().all())
        for row in rows:
          row.status = BroadcastLogStatusEnum.PENDING
        return len(rows)
    except Exception as exc:
      log.exception("Failed to reclaim stale broadcast logs: %s", exc)
      return 0

  async def load_cycle(
    self, broadcast_message_id: uuid.UUID
  ) -> BroadcastCycleView | None:
    """The cycle plus everything needed to render and deliver it.

    Read *after* claiming, so the body always reflects the newest state — even
    newer than the claimed entries. Any change that lands in between simply
    leaves its own entry pending, and the redundant edit it triggers is a no-op
    Telegram reports as "message is not modified".
    """
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(BroadcastMessage).where(BroadcastMessage.id == broadcast_message_id)
        )
        message: Optional[BroadcastMessage] = result.scalars().first()
        if message is None:
          return None

        result = await session.execute(
          select(BroadcastMessageChat)
          .where(BroadcastMessageChat.broadcast_message_id == broadcast_message_id)
          .order_by(BroadcastMessageChat.createdAt.asc())
        )
        chats = list(result.scalars().all())

        result = await session.execute(
          select(BroadcastMessageWorker)
          .where(BroadcastMessageWorker.broadcast_message_id == broadcast_message_id)
          .order_by(BroadcastMessageWorker.createdAt.asc())
        )
        workers = list(result.scalars().all())
        return BroadcastCycleView(message=message, chats=chats, workers=workers)
    except Exception as exc:
      log.exception(
        "Failed to load broadcast cycle broadcast_message_id=%s: %s",
        broadcast_message_id,
        exc,
      )
      return None

  async def find_cycle_by_uxid(self, signal_uxid: str) -> BroadcastCycleView | None:
    """The cycle a reader quoted by its ``signal_uxid``, or None if there is none.

    The uxid is the only handle a reader has on a trade — the public body
    carries it, and so does the one line a collapsed message is cut down to — so
    it is what ``/signal`` and ``/admin_signal`` look a cycle up by, with no
    symbol or strategy to narrow it. The table's key is
    ``(symbol, strategy, signal_uxid)``, so a uxid could in principle name more
    than one cycle; the newest wins, which is the one whoever is asking just
    copied out of a message.

    Errors are raised rather than answered as None, so a caller can tell "no
    such signal" from "could not look" — a 404 for a database outage would have
    an operator hunting for a trade that is there.

    ``signal_uxid`` carries its own index, so this is one lookup however many
    trades the table holds.
    """
    async with _session.get_session() as session:
      result = await session.execute(
        select(BroadcastMessage)
        .where(BroadcastMessage.signal_uxid == signal_uxid)
        .order_by(BroadcastMessage.createdAt.desc())
        .limit(1)
      )
      message: Optional[BroadcastMessage] = result.scalars().first()
      if message is None:
        return None

      result = await session.execute(
        select(BroadcastMessageChat)
        .where(BroadcastMessageChat.broadcast_message_id == message.id)
        .order_by(BroadcastMessageChat.createdAt.asc())
      )
      chats = list(result.scalars().all())

      result = await session.execute(
        select(BroadcastMessageWorker)
        .where(BroadcastMessageWorker.broadcast_message_id == message.id)
        .order_by(BroadcastMessageWorker.createdAt.asc())
      )
      workers = list(result.scalars().all())
      return BroadcastCycleView(message=message, chats=chats, workers=workers)

  async def find_cycle_id(
    self, *, symbol: str, strategy: str, signal_uxid: str
  ) -> uuid.UUID | None:
    """The id of the cycle a position chart belongs to; None when unrecorded.

    A chart may arrive before its signal is recorded. It is kept on disk, and
    the cycle's first dispatch posts it, so None here is not an error.
    """
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(BroadcastMessage.id).where(
            BroadcastMessage.symbol == symbol,
            BroadcastMessage.strategy == strategy,
            BroadcastMessage.signal_uxid == signal_uxid,
          )
        )
        return result.scalars().first()
    except Exception as exc:
      log.error(
        "Failed to look up cycle %s %s %s: %s", symbol, strategy, signal_uxid, exc
      )
      return None

  async def upsert_chat(
    self,
    broadcast_message_id: uuid.UUID,
    *,
    audience: BroadcastAudienceEnum,
    chat_id: str,
    message_id: str | None,
    message: str | None,
    delivered_seq: int | None = None,
    notified_event_count: int | None = None,
    last_error: str | None = None,
    notice_message_ids: list[str] | None = None,
  ) -> bool:
    """Record what a single chat currently holds for this cycle.

    ``message_id`` is only overwritten when a new one is supplied, so a failed
    edit (which passes None) never loses the id needed to edit that message
    again later. ``delivered_seq`` and ``notified_event_count`` only ever move
    forward, which is what makes a late delivery harmless: it cannot pull the
    chat back to an older body, nor make it repeat a reply notice it has
    already posted. ``notice_message_ids`` are the replies just posted and are
    added to the ones already recorded; those of a public chat are also queued
    for deletion (``BroadcastNotice``).

    ``telegram_state`` follows from the same two arguments: an id means the
    message is posted, and a delivered sequence without one is a send Telegram
    never answered.
    """
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(BroadcastMessageChat).where(
            BroadcastMessageChat.broadcast_message_id == broadcast_message_id,
            BroadcastMessageChat.chat_id == chat_id,
          )
        )
        row: Optional[BroadcastMessageChat] = result.scalars().first()
        if audience == BroadcastAudienceEnum.PUBLIC:
          posted_at = datetime.now(timezone.utc)
          for notice_message_id in notice_message_ids or []:
            session.add(
              BroadcastNotice(
                broadcast_message_id=broadcast_message_id,
                chat_id=chat_id,
                message_id=notice_message_id,
                posted_at=posted_at,
              )
            )
        if row is None:
          session.add(
            BroadcastMessageChat(
              id=uuid.uuid4(),
              broadcast_message_id=broadcast_message_id,
              audience=audience,
              chat_id=chat_id,
              message_id=message_id,
              message=message,
              telegram_state=_state_of_new_chat(message_id, delivered_seq),
              delivered_seq=delivered_seq or 0,
              notified_event_count=notified_event_count,
              notice_message_ids=list(notice_message_ids or []),
              last_error=last_error,
            )
          )
          return True

        row.audience = audience
        if message_id is not None:
          row.message_id = message_id
          row.telegram_state = BroadcastTelegramStateEnum.ON_TELEGRAM
        elif delivered_seq is not None and row.message_id is None:
          row.telegram_state = BroadcastTelegramStateEnum.UNCONFIRMED
        if message_id is not None or delivered_seq is not None:
          # A full body went out again after the chat's message had been cut
          # down (or, on an older row, deleted): a reopened cycle. That includes
          # a send Telegram never answered, which has no id but is probably in
          # the chat and owed the trade's close.
          row.collapsed_at = None
        if notice_message_ids:
          # Reassigned, not extended: SQLAlchemy does not track in-place
          # mutation of a JSONB list.
          row.notice_message_ids = [
            *(row.notice_message_ids or []),
            *notice_message_ids,
          ]
        if message is not None:
          row.message = message
        if delivered_seq is not None and delivered_seq > (row.delivered_seq or 0):
          row.delivered_seq = delivered_seq
        if notified_event_count is not None and notified_event_count > (
          row.notified_event_count or 0
        ):
          row.notified_event_count = notified_event_count
        row.last_error = last_error
      return True
    except Exception as exc:
      log.exception(
        "Failed to upsert broadcast chat broadcast_message_id=%s chat_id=%s: %s",
        broadcast_message_id,
        chat_id,
        exc,
      )
      return False

  async def list_due_notices(self, *, posted_before: datetime) -> list[DueNotice]:
    """Public reply notices to delete: posted by then, or of a cleaned trade.

    Oldest first, the ones closest to Telegram's limit. Errors are raised, so
    the job can tell "nothing due" from "could not look".
    """
    async with _session.get_session() as session:
      result = await session.execute(
        select(BroadcastNotice.id, BroadcastNotice.chat_id, BroadcastNotice.message_id)
        .join(
          BroadcastMessage, BroadcastMessage.id == BroadcastNotice.broadcast_message_id
        )
        .where(
          or_(
            BroadcastNotice.posted_at <= posted_before,
            BroadcastMessage.cleaned_at.is_not(None),
          )
        )
        .order_by(BroadcastNotice.posted_at.asc())
      )
      return [DueNotice(*row) for row in result.all()]

  async def forget_notice(self, notice_id: uuid.UUID) -> None:
    """Take a deleted reply notice off the queue. Errors are raised."""
    async with _session.get_session() as session:
      await session.execute(
        delete(BroadcastNotice).where(BroadcastNotice.id == notice_id)
      )

  async def drop_lapsed_notices(self, *, posted_before: datetime) -> int:
    """Give up on the notices Telegram no longer deletes. Returns how many."""
    async with _session.get_session() as session:
      result = await session.execute(
        delete(BroadcastNotice).where(BroadcastNotice.posted_at <= posted_before)
      )
      return result.rowcount

  async def mark_broadcast(self, broadcast_message_id: uuid.UUID) -> bool:
    """Stamp ``last_broadcast_at`` after a cycle has been pushed to Telegram."""
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(BroadcastMessage).where(BroadcastMessage.id == broadcast_message_id)
        )
        row: Optional[BroadcastMessage] = result.scalars().first()
        if row is None:
          return False
        row.last_broadcast_at = datetime.now(timezone.utc)
      return True
    except Exception as exc:
      log.exception(
        "Failed to stamp broadcast time broadcast_message_id=%s: %s",
        broadcast_message_id,
        exc,
      )
      return False

  # ── Expiry ─────────────────────────────────────────────────────────

  async def list_expired_cycle_ids(self, *, now: datetime) -> list[uuid.UUID]:
    """Closed cycles whose public message is due to be cut down to one line.

    Due means ``expires_at`` has passed and some public chat still shows the
    trade in full. A cycle is due however old its deadline — the feature may
    have been off, or Telegram unreachable — and stays listed until every public
    message is collapsed, because an edit, unlike a delete, never stops being
    allowed. The private chats are never counted: they keep the whole trade, so
    a cycle that has only those left is done. Oldest deadline first. Errors are
    raised, so the job can tell "nothing to collapse" from "could not look".
    """
    async with _session.get_session() as session:
      result = await session.execute(
        select(BroadcastMessage.id)
        .where(
          BroadcastMessage.status == BroadcastStatusEnum.CLOSED,
          BroadcastMessage.expires_at.is_not(None),
          BroadcastMessage.expires_at <= now,
          _cycle_has_full_messages(),
        )
        .order_by(BroadcastMessage.expires_at.asc())
      )
      return list(result.scalars().all())

  async def reschedule_expiry(self, *, ttl_seconds: int) -> int | None:
    """Give the closed cycles still waiting to be collapsed a new time to live.

    Each deadline is counted again from the trade's own close, so it does not
    matter which TTL the old one was stamped with. The close is timed by the
    write-log entry it was committed with: the event's own timestamp is the
    producer's, which may be the open of a bar. Returns how many cycles were
    given one, or None when they could not be updated (logged).

    Only a cycle that already has a deadline and still shows in full is moved.
    One that closed while the feature was off has none and keeps its message.
    One with a chat already cut down keeps its deadline: moved past the
    collapse, it would make the next delivery put the full body back.
    """
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(BroadcastMessage)
          .where(
            BroadcastMessage.status == BroadcastStatusEnum.CLOSED,
            BroadcastMessage.expires_at.is_not(None),
            BroadcastMessage.cleaned_at.is_(None),
            _cycle_has_full_messages(),
            ~_cycle_has_collapsed_messages(),
          )
          .order_by(BroadcastMessage.id)
          .with_for_update()
        )
        rows = list(result.scalars().all())
        if not rows:
          return 0
        # One array parameter: an IN list binds one per id, and asyncpg refuses
        # a statement with more than 32767.
        ids = any_(cast([row.id for row in rows], ARRAY(UUID(as_uuid=True))))
        # Asked again now that the rows are locked: a collapse recorded while
        # the query above waited for its lock is not in what that query saw.
        result = await session.execute(
          select(BroadcastMessageChat.broadcast_message_id).where(
            BroadcastMessageChat.broadcast_message_id == ids,
            _chat_is_cut_down(),
          )
        )
        collapsed = set(result.scalars().all())
        result = await session.execute(
          select(BroadcastMessageLog)
          .where(
            BroadcastMessageLog.broadcast_message_id == ids,
            BroadcastMessageLog.kind == BroadcastLogKindEnum.SIGNAL,
          )
          .order_by(BroadcastMessageLog.seq)
        )
        entries: dict[uuid.UUID, list[BroadcastMessageLog]] = {}
        for entry in result.scalars().all():
          entries.setdefault(entry.broadcast_message_id, []).append(entry)

        rescheduled = 0
        for row in rows:
          if row.id in collapsed:
            continue
          closing = closing_event(row.events)
          closed = next(
            (
              entry.createdAt
              for entry in reversed(entries.get(row.id, []))
              if entry.payload == closing
            ),
            None,
          )
          if closed is None:
            log.warning(
              "Expiry not rescheduled, no close time signal_uxid=%s", row.signal_uxid
            )
            continue
          row.expires_at = closed + timedelta(seconds=ttl_seconds)
          rescheduled += 1
      return rescheduled
    except Exception as exc:
      log.exception("Failed to reschedule closed broadcast messages: %s", exc)
      return None

  async def mark_chat_collapsed(
    self,
    broadcast_message_id: uuid.UUID,
    *,
    chat_id: str,
    collapsed_at: datetime,
    state: BroadcastTelegramStateEnum,
    message: str,
    event_count: int,
    delivered_seq: int,
  ) -> bool:
    """Record that a chat's message is down to its one line.

    *state* says who cut it down — the nightly job (``EXPIRED``) or an
    operator's clean run (``CLEANED``). ``CLEANED`` is never replaced: an
    operator's decision outlives a later nightly pass, because it is what keeps
    the trade from being posted again if it reopens.

    The ``message_id`` stays: the message is still in the chat, and a reopen
    edits the full body back into that same message rather than posting a new
    one. Advance both delivery counters through the snapshot that was collapsed
    so a reopen never replays notices from the previous close. Existing reply
    ids stay intact. False when the row could not be updated (logged).

    A longer TTL can move the deadline while the Telegram edit is in flight. A
    deadline left after *collapsed_at* would have the next delivery put the full
    body back and leave the other chats in full, so it is pulled back to the
    collapse. Not when the cycle has a new event since (*event_count*): that
    deadline belongs to a newer close. The cycle row is locked so this and
    ``reschedule_expiry`` cannot both miss each other.
    """
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(BroadcastMessageChat).where(
            BroadcastMessageChat.broadcast_message_id == broadcast_message_id,
            BroadcastMessageChat.chat_id == chat_id,
          )
        )
        row: Optional[BroadcastMessageChat] = result.scalars().first()
        if row is None:
          return False
        result = await session.execute(
          select(BroadcastMessage)
          .where(BroadcastMessage.id == broadcast_message_id)
          .with_for_update()
        )
        cycle: Optional[BroadcastMessage] = result.scalars().first()
        if (
          state == BroadcastTelegramStateEnum.EXPIRED
          and cycle is not None
          and cycle.expires_at is not None
          and cycle.expires_at > collapsed_at
          and sum(isinstance(event, dict) for event in cycle.events or [])
          == event_count
        ):
          cycle.expires_at = collapsed_at
        row.message = message
        row.collapsed_at = collapsed_at
        row.notified_event_count = max(row.notified_event_count or 0, event_count)
        row.delivered_seq = max(row.delivered_seq or 0, delivered_seq)
        if row.telegram_state != BroadcastTelegramStateEnum.CLEANED:
          row.telegram_state = state
        row.last_error = None
      return True
    except Exception as exc:
      log.exception(
        "Failed to mark broadcast chat collapsed broadcast_message_id=%s "
        "chat_id=%s: %s",
        broadcast_message_id,
        chat_id,
        exc,
      )
      return False

  # ── Clean runs ─────────────────────────────────────────────────────

  async def list_cycle_ids_to_collapse(
    self,
    *,
    statuses: Sequence[BroadcastStatusEnum],
    created_before: datetime | None = None,
    limit: int | None = None,
  ) -> list[uuid.UUID]:
    """Cycles in *statuses* whose public message still shows the trade in full.

    *created_before* bounds the list to cycles that already existed at a given
    moment — the moment an operator was shown what a clean would cover. Without
    it, a confirmation left on screen would cover whatever has been broadcast
    since, which for ``ALL`` means trades that were not even open then.

    *limit* caps how many come back. A channel can hold years of trades, and a
    clean is one Telegram call per message: the cap is what keeps a single run
    to a length an operator can wait out, and keeps this query and the id list
    it returns bounded whatever the table has grown to.

    Oldest first — so a capped run clears the oldest trades and the next one
    carries on where it stopped. Errors are raised, so a clean run can tell
    "nothing to collapse" from "could not look".
    """
    conditions = [
      BroadcastMessage.status.in_(statuses),
      _cycle_has_full_messages(),
    ]
    if created_before is not None:
      conditions.append(BroadcastMessage.createdAt <= created_before)
    async with _session.get_session() as session:
      statement = (
        select(BroadcastMessage.id)
        .where(*conditions)
        .order_by(BroadcastMessage.createdAt.asc())
      )
      if limit is not None:
        statement = statement.limit(limit)
      result = await session.execute(statement)
      return list(result.scalars().all())

  async def mark_cycle_cleaning(
    self, broadcast_message_id: uuid.UUID, *, cleaned_at: datetime
  ) -> bool:
    """Record that an operator has asked for this cycle to be cut to one line.

    Written before the first edit of a clean run, and the reason the run is safe
    to repeat: from here on the cycle is only ever corrected, never posted
    again, and its body renders as the collapsed line, so an edit Telegram
    carries out without answering cannot be followed by the full body going back
    up. The first stamp stands — a second run is not a second decision. False
    when it could not be written (logged), which holds the collapse back.
    """
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(BroadcastMessage).where(BroadcastMessage.id == broadcast_message_id)
        )
        row: Optional[BroadcastMessage] = result.scalars().first()
        if row is None:
          return False
        if row.cleaned_at is None:
          row.cleaned_at = cleaned_at
      return True
    except Exception as exc:
      log.exception(
        "Failed to record a clean broadcast_message_id=%s: %s",
        broadcast_message_id,
        exc,
      )
      return False

  async def mark_chat_message_gone(
    self, broadcast_message_id: uuid.UUID, *, chat_id: str
  ) -> bool:
    """Record that a chat's message is no longer in Telegram, and not by us.

    Telegram says so by answering an edit with "message to edit not found" —
    somebody deleted it by hand. The stored id is dropped with the state,
    because the two have to agree: a row that went on naming a dead id would
    count as a message still showing the trade in full, and a later clean run
    would "collapse" it and report a message cut down that was never there. The
    reply notices are kept: deleting a message does not take the replies under
    it.

    ``CLEANED`` is not overwritten — an operator's decision outlives this.
    False when the row is missing or could not be updated (logged).
    """
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(BroadcastMessageChat).where(
            BroadcastMessageChat.broadcast_message_id == broadcast_message_id,
            BroadcastMessageChat.chat_id == chat_id,
          )
        )
        row: Optional[BroadcastMessageChat] = result.scalars().first()
        if row is None:
          return False
        row.message_id = None
        if row.telegram_state != BroadcastTelegramStateEnum.CLEANED:
          row.telegram_state = BroadcastTelegramStateEnum.GONE
      return True
    except Exception as exc:
      log.exception(
        "Failed to mark a broadcast message gone broadcast_message_id=%s "
        "chat_id=%s: %s",
        broadcast_message_id,
        chat_id,
        exc,
      )
      return False

  async def count_full_messages(
    self,
  ) -> dict[BroadcastStatusEnum, TelegramMessageCount]:
    """What still shows a trade in full in the public chats, per cycle status.

    A status with nothing is absent from the result. Errors are raised: zeros
    would read as an empty channel. What a clean run leaves alone is not counted:
    the private chats, which keep the whole trade, and the reply notices. The
    unconfirmed sends are public as well — an operator is told about them so
    they can deal with the ones a clean cannot reach, and a private message is
    not one of those.
    """
    full = _chat_has_full_message()
    unconfirmed = and_(
      BroadcastMessageChat.audience == BroadcastAudienceEnum.PUBLIC,
      BroadcastMessageChat.telegram_state == BroadcastTelegramStateEnum.UNCONFIRMED,
    )
    async with _session.get_session() as session:
      result = await session.execute(
        select(
          BroadcastMessage.status,
          func.count(distinct(case((full, BroadcastMessage.id)))),
          func.coalesce(func.sum(case((full, 1), else_=0)), 0),
          func.coalesce(func.sum(case((unconfirmed, 1), else_=0)), 0),
        )
        .join(
          BroadcastMessageChat,
          BroadcastMessageChat.broadcast_message_id == BroadcastMessage.id,
        )
        .where(or_(full, unconfirmed))
        .group_by(BroadcastMessage.status)
      )
      return {
        status: TelegramMessageCount(
          trades=int(trades), messages=int(held), unconfirmed=int(unanswered)
        )
        for status, trades, held, unanswered in result.all()
      }

  # ── Internals ──────────────────────────────────────────────────────

  async def _locked_cycle(
    self, session: AsyncSession, symbol: str, strategy: str, signal_uxid: str
  ) -> Optional[BroadcastMessage]:
    """The cycle row for the key, locked ``FOR UPDATE`` for the transaction.

    The lock is the whole point: ``events`` is a JSONB list that is read,
    extended and written back, so two concurrent writers without it would each
    append to the same snapshot and the second commit would silently drop the
    first one's line.

    The key is the full ``(symbol, strategy, signal_uxid)`` triple — the same
    columns as the table's unique constraint — so one symbol + strategy can
    carry several live cycles at once and each one locks only its own row.
    """
    result = await session.execute(
      select(BroadcastMessage)
      .where(
        BroadcastMessage.symbol == symbol,
        BroadcastMessage.strategy == strategy,
        BroadcastMessage.signal_uxid == signal_uxid,
      )
      .with_for_update()
    )
    return result.scalars().first()


def _chat_has_full_message():
  """A chat row naming a message a collapse may still cut down to one line.

  The SQL half of :func:`broker.domain.broadcast_expiry.is_collapsible_chat`:
  public, an id to edit by, and a state that is not one of the two collapses.

  **Public only.** A private chat keeps the whole trade for ever, so counting
  one here would leave every closed cycle on the nightly list and in the clean
  run's numbers for ever — work neither of them will ever do. The reply notices
  are not part of it either: they stay in the chat whatever happens to the
  message they hang under.
  """
  return and_(
    BroadcastMessageChat.audience == BroadcastAudienceEnum.PUBLIC,
    BroadcastMessageChat.message_id.is_not(None),
    BroadcastMessageChat.telegram_state.not_in(COLLAPSED_STATES),
  )


def _cycle_has_full_messages():
  """A cycle with at least one such chat row."""
  return (
    select(BroadcastMessageChat.id)
    .where(
      BroadcastMessageChat.broadcast_message_id == BroadcastMessage.id,
      _chat_has_full_message(),
    )
    .exists()
  )


def _chat_is_cut_down():
  """A chat row whose message was already cut down."""
  return or_(
    BroadcastMessageChat.collapsed_at.is_not(None),
    BroadcastMessageChat.telegram_state.in_(COLLAPSED_STATES),
  )


def _cycle_has_collapsed_messages():
  """A cycle with at least one chat whose message was already cut down."""
  return (
    select(BroadcastMessageChat.id)
    .where(
      BroadcastMessageChat.broadcast_message_id == BroadcastMessage.id,
      _chat_is_cut_down(),
    )
    .exists()
  )


def _state_of_new_chat(
  message_id: str | None, delivered_seq: int | None
) -> BroadcastTelegramStateEnum:
  """``telegram_state`` of a chat row written for the first time."""
  if message_id:
    return BroadcastTelegramStateEnum.ON_TELEGRAM
  if delivered_seq:
    return BroadcastTelegramStateEnum.UNCONFIRMED
  return BroadcastTelegramStateEnum.NOT_SENT


#: Backoff between two delivery passes of one write-log entry: the first retry
#: waits this long, each later one twice the one before, up to the cap. With
#: the dispatcher's ten attempts that spreads an entry over about two and a
#: half hours — a Telegram outage or a long flood ban, not a 30-second blip,
#: is what it now takes to give up on an event. Rate limits spend no attempt
#: at all (``BroadcastDispatcher`` defers them).
RETRY_BACKOFF_BASE_SECONDS = 30.0
RETRY_BACKOFF_MAX_SECONDS = 1800.0


def retry_backoff_seconds(attempts: int) -> float:
  """How long an entry that has failed *attempts* passes waits for the next."""
  if attempts <= 0:
    return 0.0
  return min(
    RETRY_BACKOFF_BASE_SECONDS * (2 ** (attempts - 1)), RETRY_BACKOFF_MAX_SECONDS
  )


def _retry_due(
  attempts: int | None, updated_at: datetime | None, now: datetime
) -> bool:
  """True when a write-log entry may be claimed for another pass.

  An entry never tried is always due. One that failed is due once its backoff
  has run since the pass handed it back (``updatedAt``) — without this, every
  notification of the cycle and every sweep spent an attempt, and a burst of
  failures used them all up inside two minutes. A row with no timestamp (a
  fake, a hand-written row) is treated as due rather than stuck for good.
  """
  if not attempts or updated_at is None:
    return True
  return updated_at <= now - timedelta(seconds=retry_backoff_seconds(attempts))


def _is_duplicate_event(events: list | None, event: dict) -> bool:
  """True when the cycle has already recorded *event*.

  Keyed on ``signal_id`` when the event carries one, and matched against
  **every** stored event rather than only the last. A replay does not always
  arrive last: an entry whose publish failed is re-fired by the retry job
  after its own TP has been recorded, and comparing against the final event
  alone appended the entry a second time — a duplicate line in the message,
  plus a notice announcing the entry after the trade had already taken profit.

  Events written before the id existed, and drills (which have no persisted
  row), carry none; for those it falls back to the last event's action +
  payload timestamp. That pair identifies one TradingView alert, so a genuine
  second TP1 at a later timestamp still lands.
  """
  if not events:
    return False

  signal_id = event.get("signal_id")
  if signal_id is not None:
    return any(
      isinstance(stored, dict) and stored.get("signal_id") == signal_id
      for stored in events
    )

  last = events[-1]
  if not isinstance(last, dict):
    return False
  return (last.get("action"), last.get("timestamp")) == (
    event.get("action"),
    event.get("timestamp"),
  )


#: Cycles an operator FLAT can still close. CLOSED is terminal (see
#: ``merge_status``), so closing it again would only add a duplicate line.
_OPEN_STATUSES = (BroadcastStatusEnum.RUNNING, BroadcastStatusEnum.TP1)


#: Worker statuses meaning that account still holds the position.
_HOLDING_STATUSES = (TradeStatusEnum.OPENED, TradeStatusEnum.PARTIALLY_CLOSED)


def _worker_in_scope(
  account_id: str | None, market: MarketTypeEnum | None, gateway: str | None
):
  """Match all supplied dimensions of a worker-scoped FLAT."""
  clauses = []
  if account_id is not None:
    clauses.append(BroadcastMessageWorker.account_id == account_id)
  if market is not None:
    clauses.append(BroadcastMessageWorker.market == market)
  if gateway is not None:
    clauses.append(BroadcastMessageWorker.gateway == gateway)
  return and_(*clauses)


def _append_event(
  session: AsyncSession,
  row: BroadcastMessage,
  action: SignalActionEnum,
  event: dict,
  *,
  status: BroadcastStatusEnum | None = None,
) -> None:
  """Append *event* to a locked cycle *row* and log the change.

  Shared by the signal path and the operator FLAT so a cycle moves the same
  way whichever of them closes it. The caller holds the row lock and flushes.

  *status* replaces the forward-only merge, for the one event allowed to step
  back: a reopen (see ``_reopen_for_late_holder``).
  """
  # Reassign rather than append: SQLAlchemy does not track in-place
  # mutation of a JSONB list, so an ``.append`` would never be flushed.
  row.events = list(row.events or []) + [event]
  row.actions = ",".join(
    [part for part in (row.actions or "").split(",") if part] + [action.value]
  )
  row.latest_action = action
  row.status = (
    status
    if status is not None
    else merge_status(row.status, status_for_action(action))
  )
  row.last_seq = (row.last_seq or 0) + 1
  session.add(
    _log_entry(row, seq=row.last_seq, kind=BroadcastLogKindEnum.SIGNAL, payload=event)
  )


async def _stamp_expiry(session: AsyncSession, rows: list[BroadcastMessage]) -> None:
  """Give the cycles in *rows*, closed by this transaction, their expiry time.

  Written in the same transaction as the close, so a cycle is never seen closed
  without the deadline its body is cut down at. The switch and the TTL
  are read here rather than cached: an operator's change applies to the next
  trade that closes (``reschedule_expiry`` moves the ones already waiting).
  With the feature off nothing is stamped, and the cycle's messages stay as
  they always did.

  The rows are share-locked until the close commits: a new TTL is then saved
  either before this read or after the commit, where ``reschedule_expiry`` finds
  the trade. Closes do not wait for each other.
  """
  if not rows:
    return
  result = await session.execute(
    select(BrokerSetting)
    .where(BrokerSetting.key.in_((CLOSED_MESSAGE_EXPIRY_KEY, CLOSED_MESSAGE_TTL_KEY)))
    .with_for_update(read=True)
  )
  values = {setting.key: setting.value for setting in result.scalars().all()}
  if not is_expiry_enabled(values.get(CLOSED_MESSAGE_EXPIRY_KEY)):
    return
  ttl = timedelta(seconds=resolve_ttl_seconds(values.get(CLOSED_MESSAGE_TTL_KEY)))
  expires_at = datetime.now(timezone.utc) + ttl
  for row in rows:
    row.expires_at = expires_at


def _log_entry(
  row: BroadcastMessage, *, seq: int, kind: BroadcastLogKindEnum, payload: dict
) -> BroadcastMessageLog:
  """A write-log entry for a change just made to *row*, in the same transaction.

  Committing the change and its log entry together is what makes delivery
  recoverable: the Telegram edit can fail, the process can die, the
  notification can be missed — the entry is still on disk for the dispatcher
  (or its sweeper) to pick up.
  """
  return BroadcastMessageLog(
    id=uuid.uuid4(),
    broadcast_message_id=row.id,
    seq=seq,
    kind=kind,
    payload=payload,
    status=BroadcastLogStatusEnum.PENDING,
    attempts=0,
  )
