"""
broker/db/repository/signal.py — the persisted inbound signals
(``SqlAlchemySignalRepository``).
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from sqlalchemy import and_, or_, select, true
from sqlalchemy.orm import aliased

from broker.db.models import Signal
from broker.db.repository import _session
from broker.helpers.signal_helper import bare_symbol, payload_idempotency_key
from broker.logger import get_logger
from broker.schemas.core import SignalActionEnum, SignalStatusEnum
from broker.schemas.webhook_schema import WebhookPayload
from broker.settings import settings

log = get_logger(__name__)

_ENTRY_ACTIONS = [SignalActionEnum.LONG, SignalActionEnum.SHORT]


class SqlAlchemySignalRepository:
  """Persists inbound TradingView webhook signals to the ``signals`` table."""

  async def log_signal(
    self,
    payload: WebhookPayload,
    *,
    delivery_key: str | None = None,
    attempts: int | None = None,
    status: SignalStatusEnum = SignalStatusEnum.QUEUED,
  ) -> str | None:
    """
    Persist a received TradingView webhook signal.

    *delivery_key* identifies the JetStream message the payload came from; it
    is unique on the table, so a second insert for the same message fails
    (and returns ``None``) instead of creating a second ``signal_id``.
    *attempts* seeds the row's attempt budget — the service passes its own, so
    the row and the service count from the same number; defaults to
    ``settings.signal.MAX_ATTEMPTS``.

    The row also carries ``idempotency_key``, the digest of the payload itself
    (``payload_idempotency_key``), under its own unique constraint: that is
    what stops two *different* JetStream messages carrying one alert from
    minting two ``signal_id`` values and opening two positions.

    *status* is ``QUEUED`` for a signal about to be fanned out, and
    ``REJECTED`` for one the broker refused — the caller passes ``attempts=0``
    with it, so the retry job's ``attempts > 0`` filter and the reconnect
    replay's status filter both leave the row alone. A rejection is written
    through this same method on purpose: it is the same alert, audited the
    same way, and its ``idempotency_key`` is what makes a JetStream redelivery
    of a refused signal recognise the decision instead of re-running the gate.

    Returns
    -------
    str | None
        The UUID of the inserted row, or None if the insert failed.
    """
    pos = payload.position
    new_id = uuid.uuid4()
    row = Signal(
      id=new_id,
      strategy=payload.strategy,
      symbol=payload.symbol,
      timeframe=payload.timeframe,
      timestamp=payload.timestamp,
      signal_uxid=payload.signal_uxid,
      action=pos.action,
      price=pos.price or 0.0,
      quantity=pos.quantity or 0.0,
      sl=pos.sl,
      tp1=pos.tp1,
      tp2=pos.tp2,
      tp=pos.tp,
      is_running=pos.is_running if pos.is_running is not None else False,
      # Mirror parse_signal's precedence: position-level risk_percent wins,
      # then inputs.risk_percent, else 0.0. Keeping these in sync ensures the
      # persisted audit row matches the signal that was actually published.
      risk_percent=pos.risk_percent
      if pos.risk_percent is not None
      else (
        payload.inputs.risk_percent
        if payload.inputs is not None and payload.inputs.risk_percent is not None
        else 0.0
      ),
      is_scale_position=bool(pos.is_scale_position),
      scale_strategy=pos.scale_strategy,
      status=status,
      attempts=attempts if attempts is not None else settings.signal.MAX_ATTEMPTS,
      last_attempt=None,
      delivery_key=delivery_key,
      idempotency_key=payload_idempotency_key(payload),
      indicators=payload.indicators.model_dump(mode="json")
      if payload.indicators is not None
      else {},
      inputs=payload.inputs.model_dump(mode="json")
      if payload.inputs is not None
      else {},
      # ``token`` is WEBHOOK_SECRET. It was verified before the envelope was
      # queued and nothing downstream needs it, so it is never written to the
      # table — every row would otherwise hold the key to the webhook. Readers
      # rebuild the payload with ``payload_from_stored``.
      raw=payload.model_dump(mode="json", exclude={"token"}),
    )
    try:
      async with _session.get_session() as session:
        session.add(row)
      log.debug("signals written for symbol=%s id=%s", payload.symbol, str(new_id))
      return str(new_id)
    except Exception as exc:
      log.exception("Failed to write signals: %s", exc)
      return None

  async def cycle_entry_was_rejected(
    self, *, strategy: str, signal_uxid: str | None
  ) -> bool:
    """Whether this cycle's entry exists in the table and was refused.

    A close is only worth forwarding when something was opened for it to
    close. ``True`` says every entry (LONG/SHORT) persisted for the cycle is
    ``REJECTED``, so no worker was ever told to open it and the close has to be
    refused as well — otherwise a worker that tracks positions per
    ``(strategy, symbol)`` rather than per cycle would read the orphan ``FLAT``
    as a close-everything directive and flatten an unrelated live position.

    ``False`` whenever the answer is not certain: a cycle with no persisted
    entry at all — a producer that only ever sends closes, a cycle opened
    before these rows existed, an entry that arrived over a path the gate does
    not cover — is left alone, because dropping a close that does have a
    position behind it is the worse failure of the two. A cycle whose entry was
    rejected and then re-sent fresh (the second entry ``QUEUED`` or
    ``PUBLISHED``) is live again, so its closes pass.

    Matched on ``strategy`` + ``signal_uxid``, deliberately not on ``symbol``:
    the column stores the symbol exactly as the producer spelled it
    (``OANDA:XAUUSD`` from a TradingView alert, ``XAUUSD`` from QTE), while a
    ``signal_uxid`` already names one cycle on its own.

    Raises on a database error rather than answering ``False``, like
    :meth:`get_by_idempotency_key`: "could not look" must not be read as "the
    entry is fine", which is how an orphan close reaches a worker.
    """
    if not signal_uxid:
      return False

    async with _session.get_session() as session:
      result = await session.execute(
        select(Signal.status)
        .where(Signal.strategy == strategy)
        .where(Signal.signal_uxid == signal_uxid)
        .where(Signal.action.in_([SignalActionEnum.LONG, SignalActionEnum.SHORT]))
      )
      statuses = list(result.scalars().all())

    return bool(statuses) and all(
      status == SignalStatusEnum.REJECTED for status in statuses
    )

  async def cycle_exited_since(
    self, *, strategy: str, signal_uxid: str, symbol: str, since: datetime
  ) -> bool:
    """Whether a TP, SL or FLAT of this trade was taken on after *since*.

    Asked before an entry stored at *since* is sent again. The exits of a cycle
    are sent once, so an entry that goes out behind one opens a position nothing
    will close. Any exit counts, a partial one too: the entry's levels belong to
    a trade that has already moved past it.

    An exit belongs to the trade when it carries its *signal_uxid*. A producer
    may leave that out, and then every payload is given one of its own, so an
    exit whose id no entry carries belongs to whatever is open on *symbol*. That
    is also how a worker holding one position per symbol reads it.

    Bounded by *since* rather than asking for any exit of the cycle, so that a
    producer reusing a ``signal_uxid`` is not refused over an older trade. A
    ``REJECTED`` exit reached nobody and does not count.

    Raises on a database error, like :meth:`cycle_entry_was_rejected`: "could
    not look" must not be read as "still open".
    """
    entry = aliased(Signal)
    has_an_entry = (
      select(entry.id)
      .where(entry.strategy == strategy)
      .where(entry.signal_uxid == Signal.signal_uxid)
      .where(entry.action.in_(_ENTRY_ACTIONS))
      .exists()
    )
    async with _session.get_session() as session:
      result = await session.execute(
        select(Signal.signal_uxid, Signal.symbol)
        .where(Signal.strategy == strategy)
        .where(Signal.action.not_in(_ENTRY_ACTIONS))
        .where(Signal.status != SignalStatusEnum.REJECTED)
        .where(Signal.createdAt > since)
        .where(or_(Signal.signal_uxid == signal_uxid, ~has_an_entry))
      )
      exits = list(result.all())
    # Compared here, because the column holds the symbol as the producer spelled it.
    return any(
      exit_uxid == signal_uxid or bare_symbol(exit_symbol) == bare_symbol(symbol)
      for exit_uxid, exit_symbol in exits
    )

  async def list_owed_exits(self, strategy: str) -> list[Signal]:
    """The exits of *strategy* whose publish failed so far, oldest first.

    The rows :meth:`list_retryable` would hand out for it, without the wait
    between two attempts. By strategy and not by symbol: the column holds the
    symbol exactly as the producer spelled it.

    Raises on a database error, like :meth:`cycle_entry_was_rejected`: "could
    not look" must not be read as "nothing owed".
    """
    async with _session.get_session() as session:
      result = await session.execute(
        select(Signal)
        .where(Signal.strategy == strategy)
        .where(Signal.action.not_in(_ENTRY_ACTIONS))
        .where(Signal.status == SignalStatusEnum.QUEUED)
        .where(Signal.attempts > 0)
        .where(Signal.last_attempt.is_not(None))
        .order_by(Signal.createdAt.asc())
      )
      return list(result.scalars().all())

  async def mark_published(self, signal_id: str) -> bool:
    """Flip a row from QUEUED to PUBLISHED once the JetStream handler is done.

    Returns ``True`` when the row exists and the update lands, ``False`` if the
    row is missing or the update fails. Missing is treated as ``False`` — the
    caller can log it, but this is best-effort audit metadata that never blocks
    the acknowledgment on JetStream.
    """
    try:
      row_id = uuid.UUID(signal_id)
    except (TypeError, ValueError):
      log.error("mark_published: invalid signal_id=%r", signal_id)
      return False

    try:
      async with _session.get_session() as session:
        result = await session.execute(select(Signal).where(Signal.id == row_id))
        row: Optional[Signal] = result.scalars().first()
        if row is None:
          log.warning("mark_published: signal_id=%s not found", signal_id)
          return False
        row.status = SignalStatusEnum.PUBLISHED
      return True
    except Exception as exc:
      log.exception("Failed to mark signal published id=%s: %s", signal_id, exc)
      return False

  async def mark_broadcast_recorded(self, signal_id: str) -> bool:
    """Stamp ``broadcast_at`` once this signal's line is on its cycle.

    The companion to ``mark_published``: together they say which half of the
    fan-out has settled. A ``PUBLISHED`` row with ``broadcast_at IS NULL``
    still owes its cycle write, and that is the only state a redelivery
    resumes without publishing to the workers again.

    Best-effort, like ``mark_published``: a failure here leaves the row
    reading as owed, and re-recording the event is a no-op because the cycle
    de-duplicates on ``signal_id``.
    """
    try:
      row_id = uuid.UUID(signal_id)
    except (TypeError, ValueError):
      log.error("mark_broadcast_recorded: invalid signal_id=%r", signal_id)
      return False

    try:
      async with _session.get_session() as session:
        result = await session.execute(select(Signal).where(Signal.id == row_id))
        row: Optional[Signal] = result.scalars().first()
        if row is None:
          log.warning("mark_broadcast_recorded: signal_id=%s not found", signal_id)
          return False
        row.broadcast_at = datetime.now(timezone.utc)
      return True
    except Exception as exc:
      log.exception("Failed to stamp signal broadcast_at id=%s: %s", signal_id, exc)
      return False

  async def get_by_delivery_key(self, delivery_key: str) -> Signal | None:
    """Return the row persisted from JetStream message *delivery_key*.

    Raises on a database error instead of answering ``None``: the caller is
    deciding whether a redelivered message was already fanned out, and
    "unknown" must not be read as "not yet" — that is how a redelivery turns
    into a second position.
    """
    async with _session.get_session() as session:
      result = await session.execute(
        select(Signal).where(Signal.delivery_key == delivery_key)
      )
      return result.scalars().first()

  async def get_by_idempotency_key(self, idempotency_key: str) -> Signal | None:
    """Return the row already persisted for this *alert*, if there is one.

    Raises on a database error rather than answering ``None``, for the same
    reason as :meth:`get_by_delivery_key`: the caller is deciding whether this
    alert has already been fanned out, and "unknown" must not be read as "not
    yet" — that is how one alert becomes two positions.

    Rows written before the column existed carry ``NULL``, which this equality
    lookup never matches, so they are simply invisible to it.
    """
    async with _session.get_session() as session:
      result = await session.execute(
        select(Signal).where(Signal.idempotency_key == idempotency_key)
      )
      return result.scalars().first()

  async def mark_failed(self, signal_id: str) -> bool:
    """Flip a row straight to ``FAILED`` with no attempts left.

    For failures that no retry can fix — a payload that cannot be turned into
    a ``TradingSignal`` fails the same way every time — so the retry job stops
    re-picking the row immediately instead of burning its remaining attempts.
    """
    try:
      row_id = uuid.UUID(signal_id)
    except (TypeError, ValueError):
      log.error("mark_failed: invalid signal_id=%r", signal_id)
      return False

    try:
      async with _session.get_session() as session:
        result = await session.execute(select(Signal).where(Signal.id == row_id))
        row: Optional[Signal] = result.scalars().first()
        if row is None:
          log.warning("mark_failed: signal_id=%s not found", signal_id)
          return False
        row.status = SignalStatusEnum.FAILED
        row.attempts = 0
        row.last_attempt = datetime.now(timezone.utc)
      return True
    except Exception as exc:
      log.exception("Failed to mark signal failed id=%s: %s", signal_id, exc)
      return False

  async def get_by_id(
    self, signal_id: str, *, raise_on_error: bool = False
  ) -> Signal | None:
    """Return the persisted row for *signal_id*, or ``None`` when missing.

    Used by the retry job to rebuild a ``WebhookPayload`` from ``row.raw``
    before re-running the fan-out.

    *raise_on_error* re-raises a database error instead of answering
    ``None``, for a caller that must tell "no such signal" from "could not
    look": the broadcast worker path NAKs a TRADE report on the latter, where
    reading it as the former dropped the report's update for good.
    """
    try:
      row_id = uuid.UUID(signal_id)
    except (TypeError, ValueError):
      log.error("get_by_id: invalid signal_id=%r", signal_id)
      return None

    try:
      async with _session.get_session() as session:
        result = await session.execute(select(Signal).where(Signal.id == row_id))
        return result.scalars().first()
    except Exception as exc:
      if raise_on_error:
        raise
      log.exception("Failed to fetch signal id=%s: %s", signal_id, exc)
      return None

  async def record_attempt_failure(self, signal_id: str) -> Signal | None:
    """Consume one attempt on a failed fan-out.

    Decrements ``attempts`` and stamps ``last_attempt`` on the row. When the
    row was already at ``attempts == 1`` this call flips it to ``FAILED`` and
    zeroes the counter — the retry job's ``attempts > 0`` filter then stops
    re-picking it. Returns the updated row (or ``None`` if missing / invalid
    id) so the caller can log the transition.
    """
    try:
      row_id = uuid.UUID(signal_id)
    except (TypeError, ValueError):
      log.error("record_attempt_failure: invalid signal_id=%r", signal_id)
      return None

    try:
      async with _session.get_session() as session:
        result = await session.execute(select(Signal).where(Signal.id == row_id))
        row: Optional[Signal] = result.scalars().first()
        if row is None:
          log.warning("record_attempt_failure: signal_id=%s not found", signal_id)
          return None
        row.last_attempt = datetime.now(timezone.utc)
        if row.attempts <= 1:
          row.attempts = 0
          row.status = SignalStatusEnum.FAILED
        else:
          row.attempts -= 1
        await session.flush()
        await session.refresh(row)
      log.info(
        "signal attempt failure id=%s attempts=%d status=%s",
        signal_id,
        row.attempts,
        row.status,
      )
      return row
    except Exception as exc:
      log.exception("Failed to record attempt failure id=%s: %s", signal_id, exc)
      return None

  async def list_retryable(self, retry_interval_seconds: int) -> list[Signal]:
    """Return ``QUEUED`` signals eligible for another attempt, oldest first.

    A row is eligible when it is still ``QUEUED``, has attempts remaining, and
    recorded a failed attempt (``last_attempt``) older than
    ``retry_interval_seconds`` — the same interval the retry job polls at, so a
    row that just failed is not re-picked before the next tick.

    Rows with ``last_attempt IS NULL`` are deliberately *excluded*. A NULL
    ``last_attempt`` never means "ready to retry": it is a signal whose *first*
    fan-out is still in flight (or was interrupted). Only ``record_attempt_failure``
    ever stamps ``last_attempt``; the happy path flips the row straight to
    ``PUBLISHED``. Selecting NULL rows let this job race the in-flight first
    attempt and fan the signal out a second time — re-sending the Telegram
    notification, which is the "one TradingView alert, two Telegram messages"
    duplicate. A first attempt that genuinely crashed before recording anything
    is replayed by JetStream redelivery (the envelope was never acked), not by
    this job, so nothing is dropped by excluding NULL here.

    ``is_not(None)`` is redundant with the ``< threshold`` comparison (SQL
    ``NULL < ts`` is already false) but kept explicit so the intent survives
    future edits.
    """
    threshold = datetime.now(timezone.utc) - timedelta(seconds=retry_interval_seconds)
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(Signal)
          .where(Signal.status == SignalStatusEnum.QUEUED)
          .where(Signal.attempts > 0)
          .where(Signal.last_attempt.is_not(None))
          .where(Signal.last_attempt < threshold)
          .order_by(Signal.createdAt.asc())
        )
        return list(result.scalars().all())
    except Exception as exc:
      log.exception("Failed to list retryable signals: %s", exc)
      return []

  async def list_recent_by_strategies(
    self, strategies: list[str] | None, since_seconds: int
  ) -> list[dict]:
    """Return raw webhook payloads for recent signals matching *strategies*
    (``None`` for every strategy).

    Backs the ``retry_signals`` replay a worker gets on connect: rows
    whose ``strategy`` is in *strategies* and whose ``createdAt`` is within the
    last *since_seconds*, oldest first. Only the persisted ``raw`` JSON is
    returned so callers can feed it straight through ``parse_signal`` — the
    same code path the JetStream handler uses to produce the SIGNAL payload.

    Only rows the broker sent, or still means to send, are replayed:
    ``PUBLISHED``, and ``QUEUED`` (a first fan-out in flight, or an exit owned
    by the retry job — workers de-duplicate it by ``signal_id``). An *entry* the
    retry job owns is left to it: it may only go out after the gates of
    ``retry_signal``, and none of them runs here. A ``FAILED`` row is never
    replayed: it is a signal the broker gave up on or refused, including a
    redelivery the block gate dropped, and replaying it on reconnect would let
    a worker execute what the gate stopped.
    """
    if strategies == [] or since_seconds <= 0:
      return []
    of_strategies = true() if strategies is None else Signal.strategy.in_(strategies)

    since_dt = datetime.now(timezone.utc) - timedelta(seconds=since_seconds)
    try:
      async with _session.get_session() as session:
        # Two columns rather than whole rows: the replay needs nothing else,
        # and a row also carries the indicators/inputs JSONB.
        result = await session.execute(
          select(Signal.id, Signal.raw)
          .where(of_strategies)
          .where(Signal.createdAt >= since_dt)
          .where(
            or_(
              Signal.status == SignalStatusEnum.PUBLISHED,
              and_(
                Signal.status == SignalStatusEnum.QUEUED,
                or_(
                  Signal.last_attempt.is_(None),
                  Signal.action.not_in(_ENTRY_ACTIONS),
                ),
              ),
            )
          )
          .order_by(Signal.createdAt.asc())
        )
        rows = list(result.all())
    except Exception as exc:
      log.exception("Failed to list recent signals: %s", exc)
      return []

    envelopes: list[dict] = []
    for row_id, raw in rows:
      if not raw:
        continue
      envelopes.append(
        {
          "signal_id": str(row_id),
          "payload": raw,
        }
      )
    return envelopes
