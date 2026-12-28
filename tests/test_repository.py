"""Unit tests for the SQLAlchemy repositories.

A real Postgres engine isn't available in CI, so ``broker.db.repository._session.get_session``
is monkeypatched with an in-memory fake session. The fakes implement just
enough of the SQLAlchemy AsyncSession surface (execute/add/flush/refresh) for
the repository code paths under test — these tests target the repository's
own logic (field mapping, lifecycle rules), not SQLAlchemy itself.
"""

from __future__ import annotations

import contextlib
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.dialects import postgresql

from broker.db import engine as db_engine
from broker.db import repository as repo_mod
from broker.db.models import (
  Account,
  AccountBotLink,
  AccountLinkToken,
  BotSession,
  BroadcastMessage,
  BroadcastMessageChat,
  BroadcastMessageLog,
  BroadcastMessageWorker,
  BrokerSetting,
  Signal,
  Trade,
)
from broker.db.repository.broadcast_message import (
  _retry_due,
  retry_backoff_seconds,
)
from broker.db.repository import (
  SqlAlchemyAccountRepository,
  SqlAlchemyBroadcastMessageRepository,
  SqlAlchemySettingRepository,
  SqlAlchemySignalRepository,
  SqlAlchemyTradeBroadcastRepository,
  SqlAlchemyTradeRepository,
)
from broker.schemas.core import (
  BotPlatformTypeEnum,
  BroadcastAudienceEnum,
  BroadcastLogKindEnum,
  BroadcastLogStatusEnum,
  BroadcastStatusEnum,
  SignalActionEnum,
  SignalStatusEnum,
)
from broker.schemas.trade_event_schema import PositionEvent
from broker.schemas.trade_schema import TradeStatusEnum
from broker.schemas.account_schema import MarketTypeEnum
from broker.schemas.webhook_schema import InputsSchema, PositionSchema, WebhookPayload


# ── Fake session machinery ──────────────────────────────────────────


class _Result:
  def __init__(self, rows):
    self._rows = rows

  @property
  def rowcount(self) -> int:
    """What an UPDATE/DELETE reports: seed one row to mean "one row matched"."""
    return len(self._rows)

  def scalars(self):
    return self

  def first(self):
    return self._rows[0] if self._rows else None

  def all(self):
    return list(self._rows)


class FakeSession:
  """Minimal AsyncSession stand-in. ``execute`` returns rows from a queue of
  pre-seeded results (one per execute call, FIFO). Every statement it is
  handed is kept in ``statements`` so a test can inspect what was asked."""

  def __init__(self, results: list[list]):
    self._results = list(results)
    self.statements = []
    self.added = []
    self.flushed = 0
    self.refreshed = []

  async def execute(self, stmt):
    self.statements.append(stmt)
    rows = self._results.pop(0) if self._results else []
    return _Result(rows)

  def add(self, obj):
    self.added.append(obj)

  async def flush(self):
    self.flushed += 1

  async def refresh(self, obj):
    self.refreshed.append(obj)


def _patch_session(monkeypatch, session: FakeSession):
  @contextlib.asynccontextmanager
  async def fake_get_session():
    yield session

  monkeypatch.setattr(repo_mod._session, "get_session", fake_get_session)


# ── SignalRepository.log_signal ─────────────────────────────────────


def _payload(**overrides) -> WebhookPayload:
  base = dict(
    strategy="strat",
    symbol="OANDA:XAUUSD",
    timeframe="60",
    timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc),
    position=PositionSchema(action=SignalActionEnum.LONG, price=100.0, quantity=1.0),
    token="t",
  )
  base.update(overrides)
  return WebhookPayload(**base)


async def test_log_signal_persists_row_and_returns_id(monkeypatch):
  session = FakeSession(results=[])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemySignalRepository().log_signal(_payload())

  assert result is not None
  assert len(session.added) == 1
  row = session.added[0]
  assert row.symbol == "OANDA:XAUUSD"
  assert row.action == SignalActionEnum.LONG
  assert str(row.id) == result


async def test_log_signal_never_stores_the_webhook_token(monkeypatch):
  """``token`` is WEBHOOK_SECRET: it was verified on the way in and must not
  sit in every persisted row."""
  session = FakeSession(results=[])
  _patch_session(monkeypatch, session)

  await SqlAlchemySignalRepository().log_signal(_payload(token="super-secret"))

  row = session.added[0]
  assert "token" not in row.raw
  assert "super-secret" not in repr(row.raw)
  # Everything else the retry path rebuilds from is still there.
  assert row.raw["strategy"] == "strat"
  assert row.raw["position"]["action"] == "LONG"
  assert row.raw["signal_uxid"] == row.signal_uxid


async def test_list_recent_by_strategies_replays_only_sent_or_in_flight_rows(
  monkeypatch,
):
  """A FAILED row (given up on, or dropped by the block gate) is never
  replayed to a reconnecting worker."""
  row_id = uuid.uuid4()
  session = FakeSession(results=[[(row_id, {"strategy": "S"}), (uuid.uuid4(), None)]])
  _patch_session(monkeypatch, session)

  envelopes = await SqlAlchemySignalRepository().list_recent_by_strategies(
    strategies=["S"], since_seconds=60
  )

  assert envelopes == [{"signal_id": str(row_id), "payload": {"strategy": "S"}}]
  sql, params = _compiled(session.statements[0])
  # Nor is an entry whose publish failed: the retry job sends it, once it has
  # passed the gates. An exit in the same state is replayed.
  where = " ".join(sql.split("WHERE")[1].split())
  assert (
    "(signals.status = %(status_1)s OR signals.status = %(status_2)s AND "
    "(signals.last_attempt IS NULL OR (signals.action NOT IN" in where
  )
  assert SignalStatusEnum.PUBLISHED in params.values()
  assert SignalStatusEnum.QUEUED in params.values()
  assert SignalStatusEnum.FAILED not in params.values()
  # A REJECTED row is a signal the broker decided not to send; replaying it on
  # reconnect would hand a worker exactly what a gate refused.
  assert SignalStatusEnum.REJECTED not in params.values()
  # Only the two columns the replay needs, not the JSONB-heavy row.
  assert sql.split("\n")[0].strip() == "SELECT signals.id, signals.raw"


async def test_only_a_new_trade_takes_the_claim_to_its_exits(monkeypatch):
  session = FakeSession(results=[[], []])
  _patch_session(monkeypatch, session)
  await SqlAlchemyTradeRepository().upsert_by_position_event(
    _event(), follow_exits=False
  )
  trades = [row for row in session.added if isinstance(row, Trade)]
  assert [trade.follow_exits for trade in trades] == [False]


@pytest.mark.parametrize("followed_only", [False, True])
async def test_open_strategies_can_leave_out_unfollowed_trades(
  monkeypatch, followed_only
):
  session = FakeSession(results=[[("FOREX", "MT5", "1", "GOLD")]])
  _patch_session(monkeypatch, session)
  held = await SqlAlchemyTradeRepository().list_open_strategies(
    followed_only=followed_only
  )

  assert held == {"FOREX-MT5-1": ["GOLD"]}
  assert ("follow_exits" in _compiled(session.statements[0])[0]) is followed_only


async def test_open_magics_are_those_the_positions_carry(monkeypatch):
  rows = [("1", "GOLD"), ("1", "SILVER"), ("7", "FX")]
  session = FakeSession(results=[rows])
  _patch_session(monkeypatch, session)

  magics = await SqlAlchemyTradeRepository().list_open_magics()

  assert magics == {"1": {"GOLD", "SILVER"}, "7": {"FX"}}


@pytest.mark.parametrize(("strategies", "asks"), [(None, True), ([], False)])
async def test_every_strategy_and_no_strategy_are_different_questions(
  monkeypatch, strategies, asks
):
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)

  await SqlAlchemySignalRepository().list_recent_by_strategies(
    strategies=strategies, since_seconds=60
  )

  assert bool(session.statements) is asks
  if asks:
    assert "signals.strategy" not in _compiled(session.statements[0])[0]


async def test_log_signal_defaults_to_queued(monkeypatch):
  session = FakeSession(results=[])
  _patch_session(monkeypatch, session)

  await SqlAlchemySignalRepository().log_signal(_payload())

  assert session.added[0].status == SignalStatusEnum.QUEUED


async def test_log_signal_writes_a_rejection_as_a_terminal_row(monkeypatch):
  """The refusal has to be auditable: a producer publishing onto NATS is never
  told, so the row is the only place the decision can be read back from."""
  session = FakeSession(results=[])
  _patch_session(monkeypatch, session)

  signal_id = await SqlAlchemySignalRepository().log_signal(
    _payload(), attempts=0, status=SignalStatusEnum.REJECTED
  )

  row = session.added[0]
  assert signal_id == str(row.id)
  assert row.status == SignalStatusEnum.REJECTED
  # No attempts, so neither the retry job nor the reconnect replay touches it.
  assert row.attempts == 0
  # Still a full audit row, and still keyed by the alert.
  assert row.idempotency_key
  assert row.raw["position"]["action"] == "LONG"


async def test_cycle_entry_was_rejected_is_true_when_the_entry_was_refused(
  monkeypatch,
):
  session = FakeSession(results=[[SignalStatusEnum.REJECTED]])
  _patch_session(monkeypatch, session)

  assert (
    await SqlAlchemySignalRepository().cycle_entry_was_rejected(
      strategy="strat", signal_uxid="9F2C4B7E18A3D605"
    )
    is True
  )

  sql, params = _compiled(session.statements[0])
  # Keyed on the cycle and its strategy, never on the symbol: the column holds
  # the symbol exactly as the producer spelled it.
  assert "signals.signal_uxid" in sql
  assert "signals.strategy" in sql
  assert "signals.symbol" not in sql
  # Only the entries decide — a close carries no position of its own.
  action_values = [value for value in params.values() if isinstance(value, list)]
  assert [SignalActionEnum.LONG, SignalActionEnum.SHORT] in action_values


async def test_cycle_entry_was_rejected_is_false_when_an_entry_is_live(monkeypatch):
  """A cycle whose entry was refused and then re-sent fresh is live again."""
  session = FakeSession(
    results=[[SignalStatusEnum.REJECTED, SignalStatusEnum.PUBLISHED]]
  )
  _patch_session(monkeypatch, session)

  assert (
    await SqlAlchemySignalRepository().cycle_entry_was_rejected(
      strategy="strat", signal_uxid="9F2C4B7E18A3D605"
    )
    is False
  )


async def test_cycle_entry_was_rejected_is_false_when_no_entry_was_persisted(
  monkeypatch,
):
  """Dropping a close that does have a position behind it is the worse
  failure, so an unknown cycle is left alone."""
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)

  assert (
    await SqlAlchemySignalRepository().cycle_entry_was_rejected(
      strategy="strat", signal_uxid="9F2C4B7E18A3D605"
    )
    is False
  )


async def test_cycle_entry_was_rejected_does_not_query_without_a_cycle_id(
  monkeypatch,
):
  session = FakeSession(results=[])
  _patch_session(monkeypatch, session)

  assert (
    await SqlAlchemySignalRepository().cycle_entry_was_rejected(
      strategy="strat", signal_uxid=None
    )
    is False
  )
  assert session.statements == []


async def test_cycle_entry_was_rejected_raises_rather_than_guessing(monkeypatch):
  """Reading "could not look" as "the entry is fine" is how an orphan close
  reaches a worker."""

  class BrokenSession(FakeSession):
    async def execute(self, stmt):
      raise RuntimeError("database unavailable")

  _patch_session(monkeypatch, BrokenSession(results=[]))

  with pytest.raises(RuntimeError, match="database unavailable"):
    await SqlAlchemySignalRepository().cycle_entry_was_rejected(
      strategy="strat", signal_uxid="9F2C4B7E18A3D605"
    )


async def test_cycle_exited_since_asks_for_accepted_exits_after_the_entry(monkeypatch):
  since = datetime(2026, 1, 1, tzinfo=timezone.utc)
  session = FakeSession(results=[[("9F2C4B7E18A3D605", "XAUUSD")], []])
  _patch_session(monkeypatch, session)
  cycle = dict(
    strategy="strat", signal_uxid="9F2C4B7E18A3D605", symbol="XAUUSD", since=since
  )

  assert await SqlAlchemySignalRepository().cycle_exited_since(**cycle) is True
  assert await SqlAlchemySignalRepository().cycle_exited_since(**cycle) is False

  sql, params = _compiled(session.statements[0])
  assert "NOT IN" in sql and "signals.status !=" in sql
  assert '"createdAt" >' in sql
  assert [SignalActionEnum.LONG, SignalActionEnum.SHORT] in params.values()
  assert SignalStatusEnum.REJECTED in params.values() and since in params.values()


ENTRY_CYCLE, OTHER_CYCLE, NO_CYCLE = "A" * 16, "B" * 16, "C" * 16


@pytest.mark.parametrize(
  ("exits", "exited"),
  [
    # The entry's own cycle, whatever the spelling of the symbol.
    ([(ENTRY_CYCLE, "XAUUSD", "TP1", "QUEUED", 1)], True),
    ([(ENTRY_CYCLE, "XAUUSD", "FLAT", "REJECTED", 1)], False),
    ([(ENTRY_CYCLE, "XAUUSD", "FLAT", "PUBLISHED", -1)], False),
    # Another trade that has an entry of its own.
    ([(OTHER_CYCLE, "OANDA:XAUUSD", "FLAT", "PUBLISHED", 1)], False),
    # An exit no entry belongs to: its producer names no cycles.
    ([(NO_CYCLE, "OANDA:XAUUSD", "FLAT", "PUBLISHED", 1)], True),
    ([(NO_CYCLE, "xauusd", "SL", "PUBLISHED", 1)], True),
    ([(None, "OANDA:XAUUSD", "FLAT", "PUBLISHED", 1)], True),
    ([(NO_CYCLE, "OANDA:EURUSD", "FLAT", "PUBLISHED", 1)], False),
    ([(NO_CYCLE, "OANDA:XAUUSD", "FLAT", "REJECTED", 1)], False),
    ([(NO_CYCLE, "OANDA:XAUUSD", "FLAT", "PUBLISHED", -1)], False),
    ([], False),
  ],
)
async def test_which_exits_rule_out_sending_an_entry_again(monkeypatch, exits, exited):
  """Run on SQLite, because which rows match is the whole point here."""
  since = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
  rows = [
    (ENTRY_CYCLE, "OANDA:XAUUSD", "LONG", "QUEUED", 0),
    (OTHER_CYCLE, "OANDA:XAUUSD", "SHORT", "PUBLISHED", -5),
    *exits,
  ]
  engine = create_engine("sqlite://")
  with engine.begin() as connection:
    connection.execute(
      text(
        "CREATE TABLE signals (id INTEGER PRIMARY KEY, strategy TEXT, "
        "signal_uxid TEXT, symbol TEXT, action TEXT, status TEXT, "
        '"createdAt" TIMESTAMP)'
      )
    )
    for uxid, symbol, action, status, seconds in rows:
      connection.execute(
        text("INSERT INTO signals VALUES (NULL, 'strat', :u, :s, :a, :st, :at)"),
        {
          "u": uxid,
          "s": symbol,
          "a": action,
          "st": status,
          "at": f"{since + timedelta(seconds=seconds):%Y-%m-%d %H:%M:%S.%f}",
        },
      )

    class SqliteSession(FakeSession):
      async def execute(self, stmt):
        return connection.execute(stmt)

    _patch_session(monkeypatch, SqliteSession(results=[]))
    repository = SqlAlchemySignalRepository()
    entry = dict(signal_uxid=ENTRY_CYCLE, symbol="OANDA:XAUUSD", since=since)

    assert await repository.cycle_exited_since(strategy="strat", **entry) is exited
    assert await repository.cycle_exited_since(strategy="other", **entry) is False
  engine.dispose()


async def test_owed_exits_are_the_retry_jobs_exits_of_one_strategy(monkeypatch):
  row = object()
  session = FakeSession(results=[[row]])
  _patch_session(monkeypatch, session)

  assert await SqlAlchemySignalRepository().list_owed_exits("strat") == [row]

  sql, params = _compiled(session.statements[0])
  assert "NOT IN" in sql and "last_attempt IS NOT NULL" in sql
  assert "signals.attempts >" in sql
  assert 'ORDER BY signals."createdAt" ASC' in sql
  assert [SignalActionEnum.LONG, SignalActionEnum.SHORT] in params.values()
  assert SignalStatusEnum.QUEUED in params.values() and "strat" in params.values()


async def test_owed_exits_raise_on_a_failed_read(monkeypatch):
  class BrokenSession(FakeSession):
    async def execute(self, stmt):
      raise RuntimeError("database unavailable")

  _patch_session(monkeypatch, BrokenSession(results=[]))
  with pytest.raises(RuntimeError, match="database unavailable"):
    await SqlAlchemySignalRepository().list_owed_exits("strat")


async def test_cycle_exited_since_raises_on_a_failed_read(monkeypatch):
  class BrokenSession(FakeSession):
    async def execute(self, stmt):
      raise RuntimeError("database unavailable")

  _patch_session(monkeypatch, BrokenSession(results=[]))
  since = datetime(2026, 1, 1, tzinfo=timezone.utc)
  with pytest.raises(RuntimeError, match="database unavailable"):
    await SqlAlchemySignalRepository().cycle_exited_since(
      strategy="strat", signal_uxid="9F2C4B7E18A3D605", symbol="XAUUSD", since=since
    )


async def test_log_signal_persists_the_cycle_id(monkeypatch):
  session = FakeSession(results=[])
  _patch_session(monkeypatch, session)

  await SqlAlchemySignalRepository().log_signal(
    _payload(signal_uxid="9f2c4b7e18a3d605")
  )
  assert session.added[0].signal_uxid == "9F2C4B7E18A3D605"


async def test_log_signal_risk_percent_prefers_position(monkeypatch):
  """Regression: persisted risk_percent must match the published signal,
  taking the position-level value over inputs."""
  session = FakeSession(results=[])
  _patch_session(monkeypatch, session)

  payload = _payload(
    position=PositionSchema(
      action=SignalActionEnum.LONG, price=1, quantity=1, risk_percent=2.5
    ),
    inputs=InputsSchema(risk_percent=9.9),
  )
  await SqlAlchemySignalRepository().log_signal(payload)
  assert session.added[0].risk_percent == 2.5


async def test_log_signal_risk_percent_falls_back_to_inputs(monkeypatch):
  session = FakeSession(results=[])
  _patch_session(monkeypatch, session)

  payload = _payload(
    position=PositionSchema(action=SignalActionEnum.LONG, price=1, quantity=1),
    inputs=InputsSchema(risk_percent=3.3),
  )
  await SqlAlchemySignalRepository().log_signal(payload)
  assert session.added[0].risk_percent == 3.3


async def test_log_signal_risk_percent_defaults_zero(monkeypatch):
  session = FakeSession(results=[])
  _patch_session(monkeypatch, session)

  await SqlAlchemySignalRepository().log_signal(_payload())
  assert session.added[0].risk_percent == 0.0


async def test_log_signal_returns_none_on_error(monkeypatch):
  class BoomSession(FakeSession):
    def add(self, obj):
      raise RuntimeError("db down")

  _patch_session(monkeypatch, BoomSession(results=[]))
  result = await SqlAlchemySignalRepository().log_signal(_payload())
  assert result is None


async def test_log_signal_seeds_status_queued_and_max_attempts(monkeypatch):
  from broker.schemas.core import SignalStatusEnum
  from broker.settings import settings

  session = FakeSession(results=[])
  _patch_session(monkeypatch, session)

  await SqlAlchemySignalRepository().log_signal(_payload())
  row = session.added[0]
  assert row.status == SignalStatusEnum.QUEUED
  assert row.attempts == settings.signal.MAX_ATTEMPTS
  assert row.last_attempt is None


# ── SignalRepository.record_attempt_failure ─────────────────────────


class _SignalRow:
  def __init__(self, attempts: int, status):
    import uuid as _uuid

    self.id = _uuid.uuid4()
    self.attempts = attempts
    self.status = status
    self.last_attempt = None


async def test_record_attempt_failure_decrements_and_stamps_time(monkeypatch):
  from broker.schemas.core import SignalStatusEnum

  row = _SignalRow(attempts=3, status=SignalStatusEnum.QUEUED)
  session = FakeSession(results=[[row]])
  _patch_session(monkeypatch, session)

  updated = await SqlAlchemySignalRepository().record_attempt_failure(str(row.id))
  assert updated is not None
  assert updated.attempts == 2
  assert updated.status == SignalStatusEnum.QUEUED
  assert updated.last_attempt is not None


async def test_record_attempt_failure_flips_to_failed_on_last_attempt(monkeypatch):
  from broker.schemas.core import SignalStatusEnum

  row = _SignalRow(attempts=1, status=SignalStatusEnum.QUEUED)
  session = FakeSession(results=[[row]])
  _patch_session(monkeypatch, session)

  updated = await SqlAlchemySignalRepository().record_attempt_failure(str(row.id))
  assert updated is not None
  assert updated.attempts == 0
  assert updated.status == SignalStatusEnum.FAILED


async def test_record_attempt_failure_missing_row_returns_none(monkeypatch):
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)
  import uuid as _uuid

  assert (
    await SqlAlchemySignalRepository().record_attempt_failure(str(_uuid.uuid4()))
    is None
  )


async def test_record_attempt_failure_rejects_bad_id():
  assert await SqlAlchemySignalRepository().record_attempt_failure("not-a-uuid") is None


async def test_list_retryable_returns_rows(monkeypatch):
  from broker.schemas.core import SignalStatusEnum

  row = _SignalRow(attempts=2, status=SignalStatusEnum.QUEUED)
  session = FakeSession(results=[[row]])
  _patch_session(monkeypatch, session)

  rows = await SqlAlchemySignalRepository().list_retryable(15)
  assert rows == [row]


async def test_list_retryable_excludes_never_attempted_rows(monkeypatch):
  """Regression: a QUEUED row whose first fan-out is still in flight has
  ``last_attempt IS NULL``. It must NOT be selected for retry — otherwise the
  retry job races the in-flight first attempt and re-sends the signal's
  Telegram notification (one TradingView alert, two Telegram messages).

  The FakeSession ignores the WHERE clause, so we assert on the compiled SQL:
  eligibility must key off a recorded ``last_attempt`` (``IS NOT NULL`` and a
  freshness comparison), never treat NULL as retryable.
  """
  captured: dict = {}

  class CapturingSession(FakeSession):
    async def execute(self, _stmt):
      captured["stmt"] = _stmt
      return await super().execute(_stmt)

  session = CapturingSession(results=[[]])
  _patch_session(monkeypatch, session)

  await SqlAlchemySignalRepository().list_retryable(15)

  sql = str(captured["stmt"]).lower()
  # NULL rows are excluded (the bug was a `last_attempt IS NULL` disjunction
  # that made in-flight first attempts immediately retryable)...
  assert "is not null" in sql
  # ...and eligibility is gated on the last recorded attempt being old enough.
  assert "last_attempt <" in sql


async def test_list_retryable_swallows_db_error(monkeypatch):
  class BoomSession(FakeSession):
    async def execute(self, _stmt):
      raise RuntimeError("db down")

  _patch_session(monkeypatch, BoomSession(results=[]))
  assert await SqlAlchemySignalRepository().list_retryable(15) == []


# ── TradeRepository.upsert_by_position_event ────────────────────────


def _event(**overrides) -> PositionEvent:
  base = dict(
    event="CREATED",
    market="FOREX",
    strategy="strat",
    id=1,
    ref_source_id="rs-1",
    ref_id="r-1",
    symbol="XAUUSD",
    action="long",
    volume=0.1,
    opened_price=100.0,
    status="OPENED",
    account_id="acc-1",
    account_balance=1000.0,
  )
  base.update(overrides)
  return PositionEvent(**base)


async def test_upsert_unknown_status_returns_none(monkeypatch):
  session = FakeSession(results=[])
  _patch_session(monkeypatch, session)
  result = await SqlAlchemyTradeRepository().upsert_by_position_event(
    _event(status="WAT")
  )
  assert result is None


async def test_upsert_inserts_new_trade_and_account(monkeypatch):
  # execute #1: account lookup (none) -> insert account
  # execute #2: trade lookup (none) -> insert trade
  session = FakeSession(results=[[], []])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyTradeRepository().upsert_by_position_event(_event())

  assert isinstance(result, Trade)
  assert result.account_id == "acc-1"
  assert result.action == "LONG"  # upper-cased
  assert result.status == TradeStatusEnum.OPENED
  assert result.is_running is True
  assert result.price == 100.0  # opened_price when no closed_price
  # both an Account and a Trade were added
  assert any(isinstance(o, Account) for o in session.added)
  assert any(isinstance(o, Trade) for o in session.added)


async def test_upsert_persists_gateway_on_new_account(monkeypatch):
  session = FakeSession(results=[[], []])
  _patch_session(monkeypatch, session)

  await SqlAlchemyTradeRepository().upsert_by_position_event(
    _event(market="CRYPTO", gateway="BINANCE")
  )

  account = next(o for o in session.added if isinstance(o, Account))
  assert account.gateway == "BINANCE"
  assert account.market == MarketTypeEnum.CRYPTO


async def test_upsert_updates_gateway_on_existing_account(monkeypatch):
  existing_account = Account(
    account_id="acc-1", market=MarketTypeEnum.CRYPTO, gateway="OLD"
  )
  existing_trade = Trade(
    account_id="acc-1",
    ref_id="rs-1",
    strategy="strat",
    strategy_code="",
    symbol="XAUUSD",
    action="LONG",
    price=100.0,
    quantity=0.1,
    is_running=True,
    risk_percent=1.0,
    status=TradeStatusEnum.OPENED,
  )
  session = FakeSession(results=[[existing_account], [existing_trade]])
  _patch_session(monkeypatch, session)

  await SqlAlchemyTradeRepository().upsert_by_position_event(
    _event(status="TP1", gateway="BINANCE")
  )
  assert existing_account.gateway == "BINANCE"


async def test_upsert_uses_closed_price_when_present(monkeypatch):
  session = FakeSession(results=[[], []])
  _patch_session(monkeypatch, session)
  result = await SqlAlchemyTradeRepository().upsert_by_position_event(
    _event(status="TP2", closed_price=120.0)
  )
  assert result.price == 120.0
  assert result.status == TradeStatusEnum.CLOSED
  assert result.is_running is False


async def test_upsert_falls_back_to_open_price_when_closed_price_is_zero(monkeypatch):
  # FLATTED events arrive with closed_price=0, which is not a real price —
  # persisting it surfaces as "Close price: 0" in the owner's broadcast DM.
  session = FakeSession(results=[[], []])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyTradeRepository().upsert_by_position_event(
    _event(status="FLATTED", closed_price=0.0)
  )

  assert result.price == 100.0
  assert result.status == TradeStatusEnum.FLAT


async def test_upsert_inserts_rejected_trade_with_reason(monkeypatch):
  # A worker that hits its MAX ORDER limit still persists the order and fires a
  # TRADE with status REJECTED; the broker records it as a terminal, non-running
  # trade carrying the reject reason.
  session = FakeSession(results=[[], []])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyTradeRepository().upsert_by_position_event(
    _event(status="REJECTED", reject_reason="MAX ORDER limit reached")
  )

  assert isinstance(result, Trade)
  assert result.status == TradeStatusEnum.REJECTED
  assert result.is_running is False
  assert result.reject_reason == "MAX ORDER limit reached"


async def test_upsert_inserts_rejected_trade_for_open_position(monkeypatch):
  # When the broker fires a SIGNAL but the worker already holds an open
  # position, the worker rejects it and fires a TRADE with status REJECTED.
  # The broker records it as a terminal, non-running trade carrying the reason.
  session = FakeSession(results=[[], []])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyTradeRepository().upsert_by_position_event(
    _event(
      status="REJECTED",
      reject_reason="Open position already exists for XAUUSD",
    )
  )

  assert isinstance(result, Trade)
  assert result.status == TradeStatusEnum.REJECTED
  assert result.is_running is False
  assert result.reject_reason == "Open position already exists for XAUUSD"


async def test_upsert_updates_existing_trade(monkeypatch):
  existing_account = Account(account_id="acc-1", market=MarketTypeEnum.FOREX)
  existing_trade = Trade(
    account_id="acc-1",
    ref_id="rs-1",
    strategy="strat",
    strategy_code="",
    symbol="XAUUSD",
    action="LONG",
    price=100.0,
    quantity=0.1,
    is_running=True,
    risk_percent=1.0,
    status=TradeStatusEnum.OPENED,
  )
  session = FakeSession(results=[[existing_account], [existing_trade]])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyTradeRepository().upsert_by_position_event(
    _event(status="TP1", volume=0.2)
  )
  assert result is existing_trade
  assert result.status == TradeStatusEnum.PARTIALLY_CLOSED
  assert result.quantity == 0.2
  assert result.is_running is True


@pytest.mark.parametrize("known", [False, True], ids=["insert", "update"])
@pytest.mark.parametrize(
  "sent, stored",
  [
    ("", ""),
    ("x" * 255, "x" * 255),
    ("x" * 256, "x" * 254 + "…"),
    ("x" * 284, "x" * 254 + "…"),
  ],
  ids=["empty", "255", "256", "284"],
)
async def test_upsert_stores_long_worker_text_cut_to_the_column(
  monkeypatch, known, sent, stored
):
  """Postgres refuses the whole row over one character too many, and the report
  was then redelivered for an hour and given up on. Nothing here enforces the
  length, so what is checked is the value handed to the row."""
  account = Account(account_id="acc-1", market=MarketTypeEnum.FOREX)
  trade = Trade(
    account_id="acc-1",
    ref_id="rs-1",
    status=TradeStatusEnum.OPENED,
    comment="before",
    reject_reason="before",
  )
  session = FakeSession(results=[[account], [trade]] if known else [[], []])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyTradeRepository().upsert_by_position_event(
    _event(
      status="SL" if known else "REJECTED",
      comment=sent,
      reject_reason=sent,
      account_name=sent,
    )
  )

  if known:
    assert result is trade
  else:
    account = next(row for row in session.added if isinstance(row, Account))
  assert result.comment == stored
  assert result.reject_reason == stored
  assert account.account_name == stored


async def test_upsert_keeps_the_stored_text_when_the_report_has_none(monkeypatch):
  account = Account(
    account_id="acc-1", market=MarketTypeEnum.FOREX, account_name="Main"
  )
  trade = Trade(
    account_id="acc-1",
    ref_id="rs-1",
    status=TradeStatusEnum.OPENED,
    comment="before",
    reject_reason="before",
  )
  _patch_session(monkeypatch, FakeSession(results=[[account], [trade]]))

  await SqlAlchemyTradeRepository().upsert_by_position_event(
    _event(status="SL", comment=None, reject_reason=None, account_name=None)
  )

  assert (trade.comment, trade.reject_reason) == ("before", "before")
  assert account.account_name == "Main"


async def test_upsert_ignores_status_downgrade(monkeypatch):
  existing_account = Account(account_id="acc-1", market=MarketTypeEnum.FOREX)
  existing_trade = Trade(
    account_id="acc-1",
    ref_id="rs-1",
    strategy="strat",
    strategy_code="",
    symbol="XAUUSD",
    action="LONG",
    price=120.0,
    quantity=0.1,
    is_running=False,
    risk_percent=1.0,
    status=TradeStatusEnum.CLOSED,
  )
  session = FakeSession(results=[[existing_account], [existing_trade]])
  _patch_session(monkeypatch, session)

  # CLOSED -> OPENED is a downgrade; the row must be returned unchanged.
  result = await SqlAlchemyTradeRepository().upsert_by_position_event(
    _event(status="OPENED")
  )
  assert result is existing_trade
  assert result.status == TradeStatusEnum.CLOSED
  assert result.is_running is False


# ── TradeRepository list/count error handling ───────────────────────


async def test_list_by_account_returns_empty_on_error(monkeypatch):
  class BoomSession(FakeSession):
    async def execute(self, _stmt):
      raise RuntimeError("db down")

  _patch_session(monkeypatch, BoomSession(results=[]))
  result = await SqlAlchemyTradeRepository().list_by_account(
    "acc-1", limit=10, offset=0
  )
  assert result == []


async def test_count_by_account_returns_zero_on_error(monkeypatch):
  class BoomSession(FakeSession):
    async def execute(self, _stmt):
      raise RuntimeError("db down")

  _patch_session(monkeypatch, BoomSession(results=[]))
  result = await SqlAlchemyTradeRepository().count_by_account("acc-1")
  assert result == 0


# ── SettingRepository.get_many ───────────────────────────────────────


def _setting(key: str, value: str) -> BrokerSetting:
  return BrokerSetting(key=key, value=value)


async def test_get_many_returns_found_keys(monkeypatch):
  session = FakeSession(results=[[_setting("a", "1"), _setting("b", "2")]])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemySettingRepository().get_many(["a", "b"])
  assert result == {"a": "1", "b": "2"}


async def test_get_many_omits_missing_keys(monkeypatch):
  # Only "a" has a row; the query legitimately returns just that one.
  session = FakeSession(results=[[_setting("a", "1")]])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemySettingRepository().get_many(["a", "b"])
  assert result == {"a": "1"}


async def test_get_many_returns_empty_dict_on_error(monkeypatch):
  class BoomSession(FakeSession):
    async def execute(self, _stmt):
      raise RuntimeError("db down")

  _patch_session(monkeypatch, BoomSession(results=[]))
  result = await SqlAlchemySettingRepository().get_many(["a", "b"])
  assert result == {}


# ── AccountRepository.upsert_gateway (WORKER_CONNECTED handshake) ─────


async def test_upsert_gateway_backfills_existing_account(monkeypatch):
  # The row predates the gateway column (or has only ever seen gateway-less
  # TRADE events), so the handshake is what fills it in.
  existing = Account(account_id="acc-1", market=MarketTypeEnum.CRYPTO, gateway=None)
  session = FakeSession(results=[[existing]])
  _patch_session(monkeypatch, session)

  await SqlAlchemyAccountRepository().upsert_gateway(
    "acc-1", MarketTypeEnum.CRYPTO, "BINANCE"
  )

  assert existing.gateway == "BINANCE"
  assert session.added == []


async def test_upsert_gateway_inserts_unknown_account(monkeypatch):
  # A worker that has connected but never traded is still addressable.
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)

  await SqlAlchemyAccountRepository().upsert_gateway(
    "acc-2", MarketTypeEnum.FOREX, "MT5"
  )

  row = next(o for o in session.added if isinstance(o, Account))
  assert row.account_id == "acc-2"
  assert row.market == MarketTypeEnum.FOREX
  assert row.gateway == "MT5"
  assert row.last_activity_at is not None

  # Implicitly created accounts get a claimable token too — this used to be
  # the ``telegram_link_token`` column default.
  token = next(o for o in session.added if isinstance(o, AccountLinkToken))
  assert token.account_id == row.id


async def test_upsert_gateway_is_noop_when_unchanged(monkeypatch):
  existing = Account(
    account_id="acc-1", market=MarketTypeEnum.CRYPTO, gateway="BINANCE"
  )
  session = FakeSession(results=[[existing]])
  _patch_session(monkeypatch, session)

  await SqlAlchemyAccountRepository().upsert_gateway(
    "acc-1", MarketTypeEnum.CRYPTO, "BINANCE"
  )

  assert existing.gateway == "BINANCE"
  assert session.added == []


async def test_upsert_gateway_swallows_db_error(monkeypatch):
  class BoomSession(FakeSession):
    async def execute(self, _stmt):
      raise RuntimeError("db down")

  _patch_session(monkeypatch, BoomSession(results=[]))
  # Bookkeeping only — a DB failure must never break the handshake reply.
  await SqlAlchemyAccountRepository().upsert_gateway(
    "acc-1", MarketTypeEnum.CRYPTO, "BINANCE"
  )


async def test_upsert_gateway_prefers_the_exact_gateway_row(monkeypatch):
  """Both an exact-gateway row and a legacy NULL-gateway one can match. Without
  an explicit order Postgres picks either, so repeated handshakes could write
  the gateway onto the legacy row and leave two rows for one account."""
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)

  await SqlAlchemyAccountRepository().upsert_gateway(
    "acc-1", MarketTypeEnum.CRYPTO, "BINANCE"
  )

  sql, _ = _compiled(session.statements[0])
  order_by = sql.split("ORDER BY")[1]
  assert "accounts.gateway" in order_by and order_by.endswith("IS NULL")


async def test_upsert_gateway_retries_once_when_another_writer_inserts_first(
  monkeypatch,
):
  """This runs on the SYSTEM subscription while ``_upsert_account`` runs on the
  TRADES consumer, so a worker that connects and reports a trade at once drives
  both: one insert loses on the unique key, and the retry finds the winner."""
  winner = Account(account_id="acc-1", market=MarketTypeEnum.CRYPTO, gateway=None)
  # First pass finds nothing and inserts; its commit then loses the unique key,
  # which is where a real IntegrityError surfaces. Second pass sees the winner.
  sessions = [FakeSession(results=[[]]), FakeSession(results=[[winner]])]
  commits: list[int] = []

  @contextlib.asynccontextmanager
  async def fake_get_session():
    yield sessions.pop(0)
    commits.append(1)
    if len(commits) == 1:
      raise IntegrityError("insert", None, Exception("duplicate key"))

  monkeypatch.setattr(repo_mod._session, "get_session", fake_get_session)

  await SqlAlchemyAccountRepository().upsert_gateway(
    "acc-1", MarketTypeEnum.CRYPTO, "BINANCE"
  )

  # Second pass took the update branch on the row the winner inserted.
  assert winner.gateway == "BINANCE"
  assert sessions == []


# ── AccountRepository settings (accounts.settings JSONB) ──────────────


async def test_get_settings_returns_the_blob(monkeypatch):
  session = FakeSession(results=[[{"signal_blocked": True}]])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyAccountRepository().get_settings(
    "acc-1", MarketTypeEnum.CRYPTO, "BINANCE"
  )
  assert result == {"signal_blocked": True}


async def test_get_settings_empty_for_unknown_account(monkeypatch):
  _patch_session(monkeypatch, FakeSession(results=[[]]))

  result = await SqlAlchemyAccountRepository().get_settings(
    "nope", MarketTypeEnum.FOREX, "MT5"
  )
  # The worker gets the schema defaults rather than a failed handshake.
  assert result == {}


async def test_get_settings_raises_a_db_error(monkeypatch):
  class BoomSession(FakeSession):
    async def execute(self, _stmt):
      raise RuntimeError("db down")

  _patch_session(monkeypatch, BoomSession(results=[]))

  # Not {}: that is an owner who set nothing, and it would lift a /prevent.
  with pytest.raises(RuntimeError, match="db down"):
    await SqlAlchemyAccountRepository().get_settings(
      "acc-1", MarketTypeEnum.FOREX, "MT5"
    )


async def test_update_settings_returns_the_merged_blob(monkeypatch):
  # The merge itself is Postgres' `||`, so what the repository must get right
  # is returning what came back rather than what it sent.
  session = FakeSession(
    results=[[{"signal_blocked": True, "kept_by_the_merge": "yes"}]]
  )
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyAccountRepository().update_settings(
    uuid.uuid4(), {"signal_blocked": True}
  )
  assert result == {"signal_blocked": True, "kept_by_the_merge": "yes"}


async def test_update_settings_none_for_unknown_account(monkeypatch):
  # UPDATE ... RETURNING matched no row.
  _patch_session(monkeypatch, FakeSession(results=[[]]))

  result = await SqlAlchemyAccountRepository().update_settings(
    uuid.uuid4(), {"signal_blocked": True}
  )
  # None is what makes the command endpoint answer 500 instead of silently
  # dropping the user's setting.
  assert result is None


async def test_update_settings_none_on_db_error(monkeypatch):
  class BoomSession(FakeSession):
    async def execute(self, _stmt):
      raise RuntimeError("db down")

  _patch_session(monkeypatch, BoomSession(results=[]))

  result = await SqlAlchemyAccountRepository().update_settings(
    uuid.uuid4(), {"signal_blocked": True}
  )
  assert result is None


async def test_update_settings_merges_server_side(monkeypatch):
  """The statement must be a jsonb merge, not a read-modify-write: two
  commands landing together would otherwise drop each other's keys."""
  captured: list[str] = []

  class CapturingSession(FakeSession):
    async def execute(self, stmt):
      captured.append(str(stmt))
      return await super().execute(stmt)

  session = CapturingSession(results=[[{"signal_blocked": True}]])
  _patch_session(monkeypatch, session)

  await SqlAlchemyAccountRepository().update_settings(
    uuid.uuid4(), {"signal_blocked": True}
  )

  assert len(captured) == 1
  sql = captured[0]
  assert sql.startswith("UPDATE accounts SET settings=")
  assert "||" in sql
  assert "RETURNING accounts.settings" in sql


# ── AccountRepository.create_account (admin manual registration) ──────


async def test_create_account_inserts_new_row(monkeypatch):
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)

  account = await SqlAlchemyAccountRepository().create_account(
    "7654321", MarketTypeEnum.CRYPTO, "BINANCE", "Main Crypto"
  )

  row = next(o for o in session.added if isinstance(o, Account))
  assert row.account_id == "7654321"
  assert row.market == MarketTypeEnum.CRYPTO
  assert row.gateway == "BINANCE"
  assert row.account_name == "Main Crypto"
  assert row.last_activity_at is not None
  assert account is row
  assert session.refreshed == [row]

  # The admin can hand out a link token immediately after creation.
  token = next(o for o in session.added if isinstance(o, AccountLinkToken))
  assert token.account_id == row.id
  assert token.revoked_at is None
  assert token.expires_at is None


async def test_create_account_returns_none_when_account_id_taken(monkeypatch):
  # Same (market, gateway, account_id) triple already exists.
  existing = Account(
    account_id="7654321", market=MarketTypeEnum.CRYPTO, gateway="BINANCE"
  )
  session = FakeSession(results=[[existing]])
  _patch_session(monkeypatch, session)

  account = await SqlAlchemyAccountRepository().create_account(
    "7654321", MarketTypeEnum.CRYPTO, "BINANCE"
  )

  assert account is None
  assert session.added == []


async def test_create_account_swallows_db_error(monkeypatch):
  class BoomSession(FakeSession):
    async def execute(self, _stmt):
      raise RuntimeError("db down")

  _patch_session(monkeypatch, BoomSession(results=[]))
  account = await SqlAlchemyAccountRepository().create_account(
    "7654321", MarketTypeEnum.CRYPTO, "BINANCE"
  )
  assert account is None


# ── AccountRepository bot linking ───────────────────────────────────
#
# The bot binding now spans three tables, so each of these seeds the exact
# sequence of ``execute()`` calls the method under test makes. Note that
# ``platform_user_id`` is a *string* on the row even though callers pass an int.


from sqlalchemy.exc import IntegrityError  # noqa: E402


def _linked(account: Account, platform_user_id: str = "555") -> AccountBotLink:
  return AccountBotLink(
    id=uuid.uuid4(),
    account_id=account.id,
    platform=BotPlatformTypeEnum.TELEGRAM,
    platform_user_id=platform_user_id,
  )


async def test_link_telegram_links_user_and_activates_first_account(monkeypatch):
  token = uuid.uuid4()
  account = Account(id=uuid.uuid4(), account_id="acc-1", market=MarketTypeEnum.FOREX)
  link_token = AccountLinkToken(account_id=account.id, token=token)
  # token lookup → account lookup → existing link (none) → session (none)
  session = FakeSession(results=[[link_token], [account], [], []])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyAccountRepository().link_telegram(token, 555)
  assert result is account

  new_link = next(o for o in session.added if isinstance(o, AccountBotLink))
  assert new_link.account_id == account.id
  assert new_link.platform_user_id == "555"
  assert new_link.platform is BotPlatformTypeEnum.TELEGRAM

  new_session = next(o for o in session.added if isinstance(o, BotSession))
  assert new_session.platform_user_id == "555"
  assert new_session.active_account_id == account.id

  assert link_token.last_used_at is not None


async def test_link_telegram_second_user_on_same_account(monkeypatch):
  """The whole point of the join table: a second person may link an account
  someone else already holds, without displacing them."""
  token = uuid.uuid4()
  account = Account(id=uuid.uuid4(), account_id="acc-1", market=MarketTypeEnum.FOREX)
  link_token = AccountLinkToken(account_id=account.id, token=token)
  first_user_link = _linked(account, "555")
  # User 777 links: no *existing link for 777* (the 555 row is invisible to
  # that query), so a second AccountBotLink row is added.
  session = FakeSession(results=[[link_token], [account], [], []])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyAccountRepository().link_telegram(token, 777)
  assert result is account

  added = [o for o in session.added if isinstance(o, AccountBotLink)]
  assert len(added) == 1
  assert added[0].platform_user_id == "777"
  assert added[0].account_id == account.id
  # Nothing about the first user's link was touched.
  assert first_user_link.platform_user_id == "555"
  assert first_user_link.account_id == account.id


async def test_link_telegram_is_idempotent_for_existing_link(monkeypatch):
  """Re-linking an account the user already holds must not insert a duplicate
  row — that would violate uq_account_bot_links_platform_user_account."""
  token = uuid.uuid4()
  account = Account(id=uuid.uuid4(), account_id="acc-1", market=MarketTypeEnum.FOREX)
  link_token = AccountLinkToken(account_id=account.id, token=token)
  existing_link = _linked(account)
  existing_session = BotSession(
    platform=BotPlatformTypeEnum.TELEGRAM,
    platform_user_id="555",
    active_account_id=account.id,
  )
  session = FakeSession(
    results=[[link_token], [account], [existing_link], [existing_session]]
  )
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyAccountRepository().link_telegram(token, 555)
  assert result is account
  assert [o for o in session.added if isinstance(o, AccountBotLink)] == []


async def test_link_telegram_does_not_disturb_active_account(monkeypatch):
  """Linking a 2nd account leaves the existing active selection alone."""
  token = uuid.uuid4()
  target = Account(id=uuid.uuid4(), account_id="acc-2", market=MarketTypeEnum.FOREX)
  previous_id = uuid.uuid4()
  link_token = AccountLinkToken(account_id=target.id, token=token)
  existing_session = BotSession(
    platform=BotPlatformTypeEnum.TELEGRAM,
    platform_user_id="555",
    active_account_id=previous_id,
  )
  session = FakeSession(results=[[link_token], [target], [], [existing_session]])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyAccountRepository().link_telegram(token, 555)
  assert result is target
  assert existing_session.active_account_id == previous_id


async def test_link_telegram_activates_when_session_has_no_active(monkeypatch):
  token = uuid.uuid4()
  account = Account(id=uuid.uuid4(), account_id="acc-1", market=MarketTypeEnum.FOREX)
  link_token = AccountLinkToken(account_id=account.id, token=token)
  # Session row exists (e.g. after a full unlink) but has no active account.
  empty_session = BotSession(
    platform=BotPlatformTypeEnum.TELEGRAM,
    platform_user_id="555",
    active_account_id=None,
  )
  session = FakeSession(results=[[link_token], [account], [], [empty_session]])
  _patch_session(monkeypatch, session)

  await SqlAlchemyAccountRepository().link_telegram(token, 555)
  assert empty_session.active_account_id == account.id


async def test_link_telegram_invalid_token_returns_none(monkeypatch):
  # A revoked/expired/unknown token is filtered out by the query itself.
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyAccountRepository().link_telegram(uuid.uuid4(), 555)
  assert result is None
  assert session.added == []


# ── AccountRepository.list_by_telegram_user_id / get_active_account /
#    set_active_account ────────────────────────────────────────────


async def test_list_by_telegram_user_id_returns_rows(monkeypatch):
  a1 = Account(account_id="acc-1", market=MarketTypeEnum.FOREX)
  a2 = Account(account_id="acc-2", market=MarketTypeEnum.CRYPTO)
  session = FakeSession(results=[[a1, a2]])
  _patch_session(monkeypatch, session)

  rows = await SqlAlchemyAccountRepository().list_by_telegram_user_id(555)
  assert rows == [a1, a2]


async def test_get_active_account_fast_path(monkeypatch):
  account = Account(id=uuid.uuid4(), account_id="acc-1", market=MarketTypeEnum.FOREX)
  bot_session = BotSession(
    platform=BotPlatformTypeEnum.TELEGRAM,
    platform_user_id="555",
    active_account_id=account.id,
  )
  session = FakeSession(results=[[bot_session], [account]])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyAccountRepository().get_active_account(555)
  assert result is account


async def test_get_active_account_falls_back_and_self_heals(monkeypatch):
  # No session row at all → fall back to the first linked account (its own
  # list_by_telegram_user_id call) and self-heal a new session row.
  account = Account(id=uuid.uuid4(), account_id="acc-1", market=MarketTypeEnum.FOREX)
  session = FakeSession(results=[[], [account], []])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyAccountRepository().get_active_account(555)
  assert result is account
  healed = next(o for o in session.added if isinstance(o, BotSession))
  assert healed.active_account_id == account.id
  assert healed.platform_user_id == "555"


async def test_get_active_account_returns_none_when_unlinked(monkeypatch):
  session = FakeSession(results=[[], []])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyAccountRepository().get_active_account(555)
  assert result is None
  assert session.added == []


async def test_set_active_account_owned(monkeypatch):
  account = Account(id=uuid.uuid4(), account_id="acc-2", market=MarketTypeEnum.CRYPTO)
  bot_session = BotSession(
    platform=BotPlatformTypeEnum.TELEGRAM,
    platform_user_id="555",
    active_account_id=uuid.uuid4(),
  )
  session = FakeSession(results=[[account], [bot_session]])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyAccountRepository().set_active_account(555, account.id)
  assert result is account
  assert bot_session.active_account_id == account.id


async def test_set_active_account_not_owned_returns_none(monkeypatch):
  # The ownership join returns nothing for an account this user has no link to.
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyAccountRepository().set_active_account(555, uuid.uuid4())
  assert result is None


# ── AccountRepository.unlink_telegram ───────────────────────────────


async def test_unlink_telegram_drops_link_and_reassigns(monkeypatch):
  active = Account(id=uuid.uuid4(), account_id="acc-1", market=MarketTypeEnum.FOREX)
  remaining = Account(id=uuid.uuid4(), account_id="acc-2", market=MarketTypeEnum.CRYPTO)
  bot_session_a = BotSession(
    platform=BotPlatformTypeEnum.TELEGRAM,
    platform_user_id="555",
    active_account_id=active.id,
  )
  bot_session_b = BotSession(
    platform=BotPlatformTypeEnum.TELEGRAM,
    platform_user_id="555",
    active_account_id=active.id,
  )
  session = FakeSession(
    results=[
      [bot_session_a],  # get_active_account: session lookup
      [active],  # get_active_account: link-validated account lookup
      [],  # unlink: DELETE the link row
      [remaining],  # unlink: accounts still linked to this user
      [bot_session_b],  # unlink: session lookup to re-point active
    ]
  )
  _patch_session(monkeypatch, session)

  ok = await SqlAlchemyAccountRepository().unlink_telegram(555)
  assert ok is True
  assert bot_session_b.active_account_id == remaining.id


async def test_unlink_telegram_clears_session_when_last_account(monkeypatch):
  active = Account(id=uuid.uuid4(), account_id="acc-1", market=MarketTypeEnum.FOREX)
  bot_session_a = BotSession(
    platform=BotPlatformTypeEnum.TELEGRAM,
    platform_user_id="555",
    active_account_id=active.id,
  )
  bot_session_b = BotSession(
    platform=BotPlatformTypeEnum.TELEGRAM,
    platform_user_id="555",
    active_account_id=active.id,
  )
  session = FakeSession(
    results=[
      [bot_session_a],
      [active],
      [],  # DELETE
      [],  # no remaining accounts
      [bot_session_b],
    ]
  )
  _patch_session(monkeypatch, session)

  ok = await SqlAlchemyAccountRepository().unlink_telegram(555)
  assert ok is True
  assert bot_session_b.active_account_id is None


async def test_unlink_telegram_no_account(monkeypatch):
  session = FakeSession(results=[[], []])  # get_active_account finds nothing
  _patch_session(monkeypatch, session)
  assert await SqlAlchemyAccountRepository().unlink_telegram(555) is False


async def test_rotate_link_token_revokes_old_and_issues_new(monkeypatch):
  account = Account(id=uuid.uuid4(), account_id="acc-1", market=MarketTypeEnum.FOREX)
  old_a = AccountLinkToken(account_id=account.id, token=uuid.uuid4())
  old_b = AccountLinkToken(account_id=account.id, token=uuid.uuid4())
  session = FakeSession(results=[[account], [old_a, old_b]])
  _patch_session(monkeypatch, session)

  rotated = await SqlAlchemyAccountRepository().rotate_link_token(account.id)
  assert rotated is not None
  rotated_account, new_token = rotated
  assert rotated_account is account
  assert new_token not in (old_a.token, old_b.token)
  # Every previously valid token is revoked, not deleted.
  assert old_a.revoked_at is not None
  assert old_b.revoked_at is not None

  issued = next(o for o in session.added if isinstance(o, AccountLinkToken))
  assert issued.token == new_token
  assert issued.account_id == account.id
  assert issued.revoked_at is None


async def test_rotate_link_token_unknown_account(monkeypatch):
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)
  assert await SqlAlchemyAccountRepository().rotate_link_token(uuid.uuid4()) is None


async def test_rotate_link_token_unlinks_users_and_clears_active(monkeypatch):
  account = Account(id=uuid.uuid4(), account_id="acc-1", market=MarketTypeEnum.FOREX)
  old = AccountLinkToken(account_id=account.id, token=uuid.uuid4())
  bot_session = BotSession(
    platform=BotPlatformTypeEnum.TELEGRAM,
    platform_user_id="42",
    active_account_id=account.id,
  )
  session = FakeSession(
    results=[
      [account],
      [old],
      [],  # DELETE account_bot_links
      [bot_session],  # sessions pointing at this account
    ]
  )
  _patch_session(monkeypatch, session)

  rotated = await SqlAlchemyAccountRepository().rotate_link_token(account.id)
  assert rotated is not None
  # Old token revoked and the active-session pointer cleared.
  assert old.revoked_at is not None
  assert bot_session.active_account_id is None


async def test_a_failed_link_keeps_the_token_out_of_the_log(monkeypatch, caplog):
  """The rollback leaves the token valid, and errors reach the operator chat."""
  token = uuid.uuid4()

  @contextlib.asynccontextmanager
  async def refused():
    raise ConnectionError("connection refused")
    yield

  monkeypatch.setattr(repo_mod._session, "get_session", refused)
  with caplog.at_level("ERROR"):
    assert await SqlAlchemyAccountRepository().link_telegram(token, 555) is None

  assert "connection refused" in caplog.text
  assert str(token) not in caplog.text


async def test_the_engine_keeps_statement_parameters_out_of_error_texts(monkeypatch):
  """An error that names its parameters would repeat a link token in the log."""
  # Put back afterwards, so no later test finds a database to connect to.
  monkeypatch.setattr(db_engine, "_engine", None)
  monkeypatch.setattr(db_engine, "_session_factory", None)
  await db_engine.init_db()  # opens no connection
  try:
    assert db_engine._engine.sync_engine.hide_parameters is True
  finally:
    await db_engine.close_db()


def _lock_clause(statement) -> str:
  """What follows the WHERE of *statement*, as PostgreSQL gets it."""
  sql = str(statement.compile(dialect=postgresql.dialect()))
  return sql.partition(" FOR ")[2]


async def test_rotating_and_linking_lock_the_rows_they_both_decide_on(monkeypatch):
  """Without these, two rotations at once leave two valid tokens, and a token
  being revoked still links its sender. SQLite and the fake session ignore row
  locks, so only the statements can be checked here."""
  account = Account(id=uuid.uuid4(), account_id="acc-1", market=MarketTypeEnum.FOREX)
  rotation = FakeSession(results=[[account], []])
  _patch_session(monkeypatch, rotation)
  await SqlAlchemyAccountRepository().rotate_link_token(account.id)
  link = FakeSession(results=[[]])
  _patch_session(monkeypatch, link)
  await SqlAlchemyAccountRepository().link_telegram(uuid.uuid4(), 555)

  account_read, tokens_read = rotation.statements[:2]
  # Not a plain UPDATE lock: that deadlocks with the link's foreign key check.
  assert _lock_clause(account_read) == "NO KEY UPDATE"
  assert _lock_clause(tokens_read) == "UPDATE"
  assert _lock_clause(link.statements[0]) == "UPDATE"


# ── AccountRepository.admin_link_telegram ───────────────────────────


async def test_admin_link_telegram_creates_link_and_session(monkeypatch):
  account = Account(id=uuid.uuid4(), account_id="acc-1", market=MarketTypeEnum.FOREX)
  session = FakeSession(
    results=[
      [account],  # select account by uuid
      [],  # no existing bot link
      [],  # no existing bot session
    ]
  )
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyAccountRepository().admin_link_telegram(account.id, 42)
  assert result is account

  link = next(o for o in session.added if isinstance(o, AccountBotLink))
  assert link.account_id == account.id
  assert link.platform_user_id == "42"
  sess = next(o for o in session.added if isinstance(o, BotSession))
  assert sess.active_account_id == account.id


async def test_admin_link_telegram_unknown_account(monkeypatch):
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)
  assert (
    await SqlAlchemyAccountRepository().admin_link_telegram(uuid.uuid4(), 42) is None
  )


async def test_admin_link_telegram_idempotent(monkeypatch):
  account = Account(id=uuid.uuid4(), account_id="acc-1", market=MarketTypeEnum.FOREX)
  existing = AccountBotLink(
    account_id=account.id, platform=BotPlatformTypeEnum.TELEGRAM, platform_user_id="42"
  )
  active = BotSession(
    platform=BotPlatformTypeEnum.TELEGRAM,
    platform_user_id="42",
    active_account_id=account.id,
  )
  session = FakeSession(results=[[account], [existing], [active]])
  _patch_session(monkeypatch, session)

  result = await SqlAlchemyAccountRepository().admin_link_telegram(account.id, 42)
  assert result is account
  # No duplicate link added; existing active selection untouched.
  assert not any(isinstance(o, AccountBotLink) for o in session.added)
  assert active.active_account_id == account.id


# ── TradeBroadcastRepository ────────────────────────────────────────


def _compiled(stmt):
  """The statement as Postgres would receive it, plus its bound values."""
  compiled = stmt.compile(dialect=postgresql.dialect())
  return str(compiled), compiled.params


async def test_broadcast_subscribe_flags_the_link_of_that_account(monkeypatch):
  account_uuid = uuid.uuid4()
  session = FakeSession(results=[["matched"]])
  _patch_session(monkeypatch, session)

  ok = await SqlAlchemyTradeBroadcastRepository().subscribe(42, account_uuid)

  assert ok is True
  sql, params = _compiled(session.statements[0])
  assert sql.startswith("UPDATE account_bot_links SET trade_cards_enabled=")
  # Scoped to one (user, account) link — never to every link the user holds.
  assert "account_bot_links.account_id =" in sql
  assert "account_bot_links.platform_user_id =" in sql
  assert params["trade_cards_enabled"] is True
  assert params["platform_user_id_1"] == "42"
  assert params["account_id_1"] == account_uuid


async def test_broadcast_unsubscribe_clears_the_flag_of_that_account(monkeypatch):
  account_uuid = uuid.uuid4()
  session = FakeSession(results=[["matched"]])
  _patch_session(monkeypatch, session)

  ok = await SqlAlchemyTradeBroadcastRepository().unsubscribe(42, account_uuid)

  assert ok is True
  _, params = _compiled(session.statements[0])
  assert params["trade_cards_enabled"] is False
  assert params["account_id_1"] == account_uuid


async def test_broadcast_toggle_without_a_link_reports_failure(monkeypatch):
  """The link was deleted (unlink / rotation) after the active account was
  resolved: no row matches, and the caller must not be told it worked."""
  session = FakeSession(results=[[]])  # rowcount 0
  _patch_session(monkeypatch, session)
  repo = SqlAlchemyTradeBroadcastRepository()
  assert await repo.subscribe(42, uuid.uuid4()) is False

  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)
  assert await repo.unsubscribe(42, uuid.uuid4()) is False


async def test_broadcast_subscribe_all_updates_every_link_of_the_user(monkeypatch):
  session = FakeSession(results=[["a", "b", "c"]])  # rowcount 3
  _patch_session(monkeypatch, session)

  links = await SqlAlchemyTradeBroadcastRepository().subscribe_all(42)

  assert links == 3
  sql, params = _compiled(session.statements[0])
  assert sql.startswith("UPDATE account_bot_links SET trade_cards_enabled=")
  # Scoped to the user, never to one account — that is the whole point.
  assert "account_bot_links.platform_user_id =" in sql
  assert "account_bot_links.account_id" not in sql
  assert params["trade_cards_enabled"] is True
  assert params["platform_user_id_1"] == "42"


async def test_broadcast_unsubscribe_all_clears_every_link_of_the_user(monkeypatch):
  session = FakeSession(results=[["a", "b"]])
  _patch_session(monkeypatch, session)

  links = await SqlAlchemyTradeBroadcastRepository().unsubscribe_all(42)

  assert links == 2
  sql, params = _compiled(session.statements[0])
  assert "account_bot_links.account_id" not in sql
  assert params["trade_cards_enabled"] is False
  assert params["platform_user_id_1"] == "42"


async def test_broadcast_all_with_no_link_reports_zero_not_failure(monkeypatch):
  """Zero is "nothing to switch" (the API turns it into a 404); only a failed
  write is None."""
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)
  repo = SqlAlchemyTradeBroadcastRepository()

  assert await repo.subscribe_all(42) == 0

  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)
  assert await repo.unsubscribe_all(42) == 0


async def test_broadcast_all_reports_none_when_the_write_fails(monkeypatch):
  class ExplodingSession(FakeSession):
    async def execute(self, stmt):
      raise RuntimeError("db is down")

  _patch_session(monkeypatch, ExplodingSession(results=[]))
  repo = SqlAlchemyTradeBroadcastRepository()

  assert await repo.subscribe_all(42) is None
  assert await repo.unsubscribe_all(42) is None


async def test_broadcast_is_subscribed_reads_the_flag_of_that_account(monkeypatch):
  account_uuid = uuid.uuid4()
  # on, off, and no link at all (an empty result reads as not subscribed).
  session = FakeSession(results=[[True], [False], []])
  _patch_session(monkeypatch, session)
  repo = SqlAlchemyTradeBroadcastRepository()

  assert await repo.is_subscribed(42, account_uuid) is True
  assert await repo.is_subscribed(42, account_uuid) is False
  assert await repo.is_subscribed(43, account_uuid) is False
  _, params = _compiled(session.statements[0])
  assert params["account_id_1"] == account_uuid


async def test_broadcast_targets_dedupes(monkeypatch):
  session = FakeSession(results=[["111", "222", "111"]])
  _patch_session(monkeypatch, session)
  targets = await SqlAlchemyTradeBroadcastRepository().list_broadcast_targets(
    "acc-1", MarketTypeEnum.FOREX, "MT5"
  )
  assert targets == ["111", "222"]


async def test_broadcast_targets_only_ask_for_links_with_cards_enabled(monkeypatch):
  """The recipient query must filter on the per-link flag, not on a per-user
  table: a user linked to the account but opted in only for another one must
  not be returned."""
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)

  await SqlAlchemyTradeBroadcastRepository().list_broadcast_targets(
    "acc-1", MarketTypeEnum.FOREX, "MT5"
  )

  sql, _ = _compiled(session.statements[0])
  assert "account_bot_links.trade_cards_enabled IS true" in sql
  assert "trade_broadcast_subscriptions" not in sql


# ── AccountRepository.get_link_summaries ────────────────────────────


async def test_get_link_summaries_groups_tokens_and_users(monkeypatch):
  acc_a, acc_b = uuid.uuid4(), uuid.uuid4()
  tokens = [
    AccountLinkToken(account_id=acc_a, token=uuid.uuid4()),
    AccountLinkToken(account_id=acc_b, token=uuid.uuid4()),
  ]
  links = [
    AccountBotLink(
      account_id=acc_a,
      platform=BotPlatformTypeEnum.TELEGRAM,
      platform_user_id="555",
    ),
    AccountBotLink(
      account_id=acc_a,
      platform=BotPlatformTypeEnum.TELEGRAM,
      platform_user_id="777",
    ),
  ]
  session = FakeSession(results=[tokens, links])
  _patch_session(monkeypatch, session)

  summaries = await SqlAlchemyAccountRepository().get_link_summaries([acc_a, acc_b])
  assert summaries[acc_a].link_token == tokens[0].token
  assert summaries[acc_a].linked_user_ids == ["555", "777"]
  assert summaries[acc_b].link_token == tokens[1].token
  assert summaries[acc_b].linked_user_ids == []


async def test_get_link_summaries_short_circuits_on_empty(monkeypatch):
  session = FakeSession(results=[])
  _patch_session(monkeypatch, session)
  assert await SqlAlchemyAccountRepository().get_link_summaries([]) == {}


# ── BroadcastMessageRepository ──────────────────────────────────────


def _cycle(**overrides) -> BroadcastMessage:
  base = dict(
    id=uuid.uuid4(),
    strategy="strat",
    signal_uxid="9f2c4b7e18a3d605",
    symbol="XAUUSD",
    timeframe="60",
    actions="LONG",
    latest_action=SignalActionEnum.LONG,
    status=BroadcastStatusEnum.RUNNING,
    events=[{"action": "LONG", "timestamp": "2026-01-01T00:00:00+00:00"}],
    last_seq=1,
  )
  base.update(overrides)
  return BroadcastMessage(**base)


def _added_logs(session: FakeSession) -> list:
  return [row for row in session.added if isinstance(row, BroadcastMessageLog)]


async def _record(monkeypatch, session, action=SignalActionEnum.TP1, **event_overrides):
  _patch_session(monkeypatch, session)
  event = {"action": action.value, "timestamp": "2026-01-01T01:00:00+00:00"}
  event.update(event_overrides)
  return await SqlAlchemyBroadcastMessageRepository().record_event(
    strategy="strat",
    signal_uxid="9f2c4b7e18a3d605",
    symbol="XAUUSD",
    timeframe="60",
    action=action,
    event=event,
  )


async def test_record_event_opens_a_new_cycle(monkeypatch):
  session = FakeSession(results=[[]])  # no existing row
  row = await _record(monkeypatch, session, action=SignalActionEnum.LONG)

  assert row is session.added[0]
  assert row.strategy == "strat"
  assert row.signal_uxid == "9f2c4b7e18a3d605"
  assert row.actions == "LONG"
  assert row.latest_action == SignalActionEnum.LONG
  assert row.status == BroadcastStatusEnum.RUNNING
  assert len(row.events) == 1
  assert row.last_seq == 1


async def test_record_event_appends_to_an_open_cycle(monkeypatch):
  existing = _cycle()
  session = FakeSession(results=[[existing]])
  row = await _record(monkeypatch, session)

  assert row is existing  # updated in place, not re-inserted
  assert row.actions == "LONG,TP1"
  assert row.latest_action == SignalActionEnum.TP1
  # A partial take-profit does not close the cycle, but it does move its
  # status off RUNNING so the message header can name the level reached.
  assert row.status == BroadcastStatusEnum.TP1
  assert len(row.events) == 2


async def test_record_event_appends_a_write_log_entry(monkeypatch):
  """The change and its log entry are committed together — that is what makes
  the Telegram delivery recoverable."""
  existing = _cycle()
  session = FakeSession(results=[[existing]])
  await _record(monkeypatch, session)

  logs = _added_logs(session)
  assert len(logs) == 1
  entry = logs[0]
  assert entry.broadcast_message_id == existing.id
  assert entry.kind == BroadcastLogKindEnum.SIGNAL
  assert entry.status == BroadcastLogStatusEnum.PENDING
  # The cycle's version and the entry's sequence are the same number.
  assert entry.seq == existing.last_seq == 2


async def test_opening_a_cycle_also_logs_it(monkeypatch):
  session = FakeSession(results=[[]])
  await _record(monkeypatch, session, action=SignalActionEnum.LONG)
  logs = _added_logs(session)
  assert len(logs) == 1
  assert logs[0].seq == 1


async def test_record_event_closes_the_cycle_on_a_terminal_action(monkeypatch):
  session = FakeSession(results=[[_cycle()]])
  row = await _record(monkeypatch, session, action=SignalActionEnum.SL)
  assert row.status == BroadcastStatusEnum.CLOSED


async def test_record_event_keeps_a_cycle_at_tp1_after_a_scale_in(monkeypatch):
  """A second entry on a cycle that already took its partial profit must not
  take the status back to RUNNING."""
  partial = _cycle(status=BroadcastStatusEnum.TP1, actions="LONG,TP1")
  session = FakeSession(results=[[partial]])
  row = await _record(monkeypatch, session, action=SignalActionEnum.LONG)
  assert row.status == BroadcastStatusEnum.TP1


async def test_record_event_never_reopens_a_closed_cycle(monkeypatch):
  closed = _cycle(status=BroadcastStatusEnum.CLOSED, actions="LONG,SL")
  session = FakeSession(results=[[closed]])
  row = await _record(monkeypatch, session, action=SignalActionEnum.TP1)
  assert row.status == BroadcastStatusEnum.CLOSED


async def test_record_event_ignores_a_replayed_signal(monkeypatch):
  """A JetStream redelivery repeats action + timestamp; the timeline must not
  grow a duplicate line, and nothing needs re-delivering."""
  existing = _cycle(
    events=[{"action": "TP1", "timestamp": "2026-01-01T01:00:00+00:00"}],
    actions="LONG,TP1",
  )
  session = FakeSession(results=[[existing]])
  row = await _record(monkeypatch, session, action=SignalActionEnum.TP1)

  assert len(row.events) == 1
  assert row.actions == "LONG,TP1"
  assert row.last_seq == 1  # unchanged
  assert _added_logs(session) == []


async def test_record_event_ignores_a_replay_that_is_no_longer_the_last_event(
  monkeypatch,
):
  """A replay does not always arrive last.

  An entry whose publish failed is re-fired by the retry job after its own TP
  has been recorded. Comparing only against the final event appended the entry
  a second time — a duplicate line, plus a notice announcing the entry after
  the trade had already taken profit. The event's ``signal_id`` is matched
  against the whole list instead.
  """
  existing = _cycle(
    events=[
      {
        "signal_id": "11111111-1111-1111-1111-111111111111",
        "action": "LONG",
        "timestamp": "2026-01-01T00:00:00+00:00",
      },
      {
        "signal_id": "22222222-2222-2222-2222-222222222222",
        "action": "TP1",
        "timestamp": "2026-01-01T01:00:00+00:00",
      },
    ],
    actions="LONG,TP1",
  )
  session = FakeSession(results=[[existing]])

  row = await _record(
    monkeypatch,
    session,
    action=SignalActionEnum.LONG,
    signal_id="11111111-1111-1111-1111-111111111111",
    timestamp="2026-01-01T00:00:00+00:00",
  )

  assert len(row.events) == 2
  assert row.actions == "LONG,TP1"
  assert row.last_seq == 1
  assert _added_logs(session) == []


async def test_record_event_keeps_a_second_signal_with_its_own_id(monkeypatch):
  """Only a replay of the *same* signal is dropped: a genuine second alert on
  the cycle carries a different ``signal_id`` and must still land, even when
  its action and timestamp match an earlier one (a scale-in on one bar)."""
  existing = _cycle(
    events=[
      {
        "signal_id": "11111111-1111-1111-1111-111111111111",
        "action": "LONG",
        "timestamp": "2026-01-01T00:00:00+00:00",
      }
    ],
    actions="LONG",
  )
  session = FakeSession(results=[[existing]])

  row = await _record(
    monkeypatch,
    session,
    action=SignalActionEnum.LONG,
    signal_id="33333333-3333-3333-3333-333333333333",
    timestamp="2026-01-01T00:00:00+00:00",
  )

  assert len(row.events) == 2
  assert row.last_seq == 2


async def test_record_event_retries_once_when_another_writer_wins(monkeypatch):
  """Two signals of one cycle can race; the loser re-reads and updates."""
  existing = _cycle()

  class _RacingSession(FakeSession):
    async def flush(self):
      raise IntegrityError("insert", None, Exception("duplicate key"))

  sessions = [_RacingSession(results=[[]]), FakeSession(results=[[existing]])]

  @contextlib.asynccontextmanager
  async def fake_get_session():
    yield sessions.pop(0)

  monkeypatch.setattr(repo_mod._session, "get_session", fake_get_session)

  event = {"action": "TP1", "timestamp": "2026-01-01T01:00:00+00:00"}
  row = await SqlAlchemyBroadcastMessageRepository().record_event(
    strategy="strat",
    signal_uxid="9f2c4b7e18a3d605",
    symbol="XAUUSD",
    timeframe="60",
    action=SignalActionEnum.TP1,
    event=event,
  )

  assert row is existing
  assert row.actions == "LONG,TP1"
  assert sessions == []


async def test_record_event_returns_none_on_error(monkeypatch):
  @contextlib.asynccontextmanager
  async def boom():
    raise RuntimeError("db down")
    yield

  monkeypatch.setattr(repo_mod._session, "get_session", boom)

  assert (
    await SqlAlchemyBroadcastMessageRepository().record_event(
      strategy="strat",
      signal_uxid="9f2c4b7e18a3d605",
      symbol="XAUUSD",
      timeframe="60",
      action=SignalActionEnum.LONG,
      event={},
    )
    is None
  )


class _RecordingSession(FakeSession):
  """FakeSession that keeps the statements it was handed, so a test can check
  which columns a lookup was scoped by."""

  def __init__(self, results):
    super().__init__(results)
    self.statements = []

  async def execute(self, stmt):
    self.statements.append(stmt)
    return await super().execute(stmt)


def _cycle_key_columns(statement) -> str:
  return str(statement.whereclause)


async def test_the_cycle_lookup_is_scoped_by_symbol_strategy_and_uxid(monkeypatch):
  """The cycle key is the same triple as ``uq_broadcast_messages_symbol_strategy
  _signal_uxid``: without ``symbol`` in the lock, a cycle id reused across two
  symbols would fold two live trades into one row."""
  session = _RecordingSession(results=[[]])
  await _record(monkeypatch, session, action=SignalActionEnum.LONG)

  where = _cycle_key_columns(session.statements[0])
  assert "broadcast_messages.symbol" in where
  assert "broadcast_messages.strategy" in where
  assert "broadcast_messages.signal_uxid" in where


async def test_the_worker_path_locks_the_cycle_by_the_same_triple(monkeypatch):
  session = _RecordingSession(results=[[_cycle()], []])
  await _record_worker(monkeypatch, session)

  where = _cycle_key_columns(session.statements[0])
  assert "broadcast_messages.symbol" in where
  assert "broadcast_messages.strategy" in where
  assert "broadcast_messages.signal_uxid" in where


def test_the_broadcast_cycle_key_is_symbol_strategy_and_uxid():
  constraint = next(
    c
    for c in BroadcastMessage.__table__.constraints
    if getattr(c, "name", "") == "uq_broadcast_messages_symbol_strategy_signal_uxid"
  )
  assert [column.name for column in constraint.columns] == [
    "symbol",
    "strategy",
    "signal_uxid",
  ]


async def test_upsert_chat_inserts_a_new_chat_row(monkeypatch):
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)
  cycle_id = uuid.uuid4()

  ok = await SqlAlchemyBroadcastMessageRepository().upsert_chat(
    cycle_id,
    audience=BroadcastAudienceEnum.PUBLIC,
    chat_id="-100",
    message_id="55",
    message="body",
    delivered_seq=3,
  )

  assert ok is True
  row = session.added[0]
  assert row.broadcast_message_id == cycle_id
  assert row.audience == BroadcastAudienceEnum.PUBLIC
  assert row.message_id == "55"
  assert row.message == "body"
  assert row.delivered_seq == 3


async def test_upsert_chat_never_moves_delivered_seq_backwards(monkeypatch):
  """The guard against a slow delivery replacing a newer body with an older
  one: an out-of-order write cannot pull the chat back."""
  existing = BroadcastMessageChat(
    id=uuid.uuid4(),
    broadcast_message_id=uuid.uuid4(),
    audience=BroadcastAudienceEnum.PRIVATE,
    chat_id="-100",
    message_id="55",
    message="new body",
    delivered_seq=7,
  )
  session = FakeSession(results=[[existing]])
  _patch_session(monkeypatch, session)

  await SqlAlchemyBroadcastMessageRepository().upsert_chat(
    existing.broadcast_message_id,
    audience=BroadcastAudienceEnum.PRIVATE,
    chat_id="-100",
    message_id="55",
    message="older body",
    delivered_seq=3,
  )

  assert existing.delivered_seq == 7


async def test_upsert_chat_updates_the_existing_row(monkeypatch):
  existing = BroadcastMessageChat(
    id=uuid.uuid4(),
    broadcast_message_id=uuid.uuid4(),
    audience=BroadcastAudienceEnum.PRIVATE,
    chat_id="-100",
    message_id="55",
    message="old",
    last_error="boom",
  )
  session = FakeSession(results=[[existing]])
  _patch_session(monkeypatch, session)

  await SqlAlchemyBroadcastMessageRepository().upsert_chat(
    existing.broadcast_message_id,
    audience=BroadcastAudienceEnum.PRIVATE,
    chat_id="-100",
    message_id="66",
    message="new",
  )

  assert session.added == []
  assert existing.message_id == "66"
  assert existing.message == "new"
  assert existing.last_error is None


async def test_upsert_chat_keeps_the_message_id_when_none_is_passed(monkeypatch):
  """A failed edit passes message_id=None; losing the id would strand the
  message and force a duplicate send on the next action."""
  existing = BroadcastMessageChat(
    id=uuid.uuid4(),
    broadcast_message_id=uuid.uuid4(),
    audience=BroadcastAudienceEnum.PRIVATE,
    chat_id="-100",
    message_id="55",
    message="body",
  )
  session = FakeSession(results=[[existing]])
  _patch_session(monkeypatch, session)

  await SqlAlchemyBroadcastMessageRepository().upsert_chat(
    existing.broadcast_message_id,
    audience=BroadcastAudienceEnum.PRIVATE,
    chat_id="-100",
    message_id=None,
    message=None,
    last_error="send failed",
  )

  assert existing.message_id == "55"
  assert existing.message == "body"
  assert existing.last_error == "send failed"


async def test_load_cycle_returns_message_chats_and_workers(monkeypatch):
  cycle = _cycle()
  chats = [
    BroadcastMessageChat(
      id=uuid.uuid4(),
      broadcast_message_id=cycle.id,
      audience=BroadcastAudienceEnum.PRIVATE,
      chat_id="-100",
    )
  ]
  workers = [
    BroadcastMessageWorker(
      id=uuid.uuid4(),
      broadcast_message_id=cycle.id,
      worker_id="FOREX-MT5-12345678",
      account_id="12345678",
      latest_status=TradeStatusEnum.OPENED,
    )
  ]
  session = FakeSession(results=[[cycle], chats, workers])
  _patch_session(monkeypatch, session)

  view = await SqlAlchemyBroadcastMessageRepository().load_cycle(cycle.id)
  assert view is not None
  assert view.message is cycle
  assert view.chats == chats
  assert view.workers == workers


async def test_load_cycle_missing_returns_none(monkeypatch):
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)
  assert await SqlAlchemyBroadcastMessageRepository().load_cycle(uuid.uuid4()) is None


async def test_a_cycle_is_found_by_the_uxid_a_reader_quotes(monkeypatch):
  """``/signal`` and ``/admin_signal`` have the uxid and nothing else."""
  cycle = _cycle()
  session = FakeSession(results=[[cycle], [], []])
  _patch_session(monkeypatch, session)

  view = await SqlAlchemyBroadcastMessageRepository().find_cycle_by_uxid("9F2C")

  assert view is not None and view.message is cycle
  sql = str(session.statements[0].compile(dialect=postgresql.dialect()))
  assert "broadcast_messages.signal_uxid = " in sql
  # Newest first: one uxid could in principle name two cycles of different
  # symbols, and the one just copied out of a message is the latest.
  assert 'ORDER BY broadcast_messages."createdAt" DESC' in sql
  assert "LIMIT " in sql


async def test_an_unknown_uxid_is_not_found(monkeypatch):
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)

  found = await SqlAlchemyBroadcastMessageRepository().find_cycle_by_uxid("nope")

  assert found is None


async def test_a_uxid_lookup_that_cannot_run_is_raised(monkeypatch):
  """A database outage must not read as "no such signal"."""

  @contextlib.asynccontextmanager
  async def broken():
    raise RuntimeError("db down")
    yield

  monkeypatch.setattr(repo_mod._session, "get_session", broken)

  with pytest.raises(RuntimeError):
    await SqlAlchemyBroadcastMessageRepository().find_cycle_by_uxid("9F2C")


# ── Worker executions ───────────────────────────────────────────────


async def _record_worker(monkeypatch, session, **overrides):
  _patch_session(monkeypatch, session)
  kwargs = dict(
    symbol="XAUUSD",
    strategy="strat",
    signal_uxid="9f2c4b7e18a3d605",
    worker_id="FOREX-MT5-12345678",
    account_id="12345678",
    market=MarketTypeEnum.FOREX,
    gateway="MT5",
    latest_status=TradeStatusEnum.OPENED,
    latest_action="OPENED",
  )
  kwargs.update(overrides)
  return await SqlAlchemyBroadcastMessageRepository().record_worker_execution(**kwargs)


async def test_record_worker_execution_inserts_and_logs(monkeypatch):
  cycle = _cycle()
  session = FakeSession(results=[[cycle], []])  # cycle found, no worker row yet
  row = await _record_worker(monkeypatch, session)

  assert row is cycle
  worker = [r for r in session.added if isinstance(r, BroadcastMessageWorker)][0]
  assert worker.worker_id == "FOREX-MT5-12345678"
  assert worker.latest_status == TradeStatusEnum.OPENED
  logs = _added_logs(session)
  assert len(logs) == 1
  assert logs[0].kind == BroadcastLogKindEnum.EXECUTION
  assert logs[0].seq == cycle.last_seq == 2


async def test_record_worker_execution_updates_an_existing_worker(monkeypatch):
  cycle = _cycle()
  worker = BroadcastMessageWorker(
    id=uuid.uuid4(),
    broadcast_message_id=cycle.id,
    worker_id="FOREX-MT5-12345678",
    account_id="12345678",
    latest_status=TradeStatusEnum.OPENED,
    latest_action="OPENED",
  )
  # Another account still holds the cycle, so this close does not end it.
  session = FakeSession(results=[[cycle], [worker], [_worker(cycle)]])
  await _record_worker(
    monkeypatch,
    session,
    latest_status=TradeStatusEnum.CLOSED,
    latest_action="TP2",
  )

  assert worker.latest_status == TradeStatusEnum.CLOSED
  assert worker.latest_action == "TP2"
  assert len(_added_logs(session)) == 1


async def test_record_worker_execution_ignores_an_unchanged_status(monkeypatch):
  """TRADE events are chatty; re-rendering an identical table would spend a
  Telegram edit per event for no visible change."""
  cycle = _cycle()
  worker = BroadcastMessageWorker(
    id=uuid.uuid4(),
    broadcast_message_id=cycle.id,
    worker_id="FOREX-MT5-12345678",
    account_id="12345678",
    latest_status=TradeStatusEnum.OPENED,
    latest_action="OPENED",
  )
  session = FakeSession(results=[[cycle], [worker]])
  await _record_worker(monkeypatch, session)

  assert cycle.last_seq == 1  # not bumped
  assert _added_logs(session) == []


async def test_record_worker_execution_ignores_a_redelivered_older_report(monkeypatch):
  """A TRADE report NAK-ed and redelivered after a later one landed must not
  take the account's row back to a live status: the row holds current state,
  and the Workers table reads it as "is this account still in the trade?"."""
  cycle = _cycle()
  worker = BroadcastMessageWorker(
    id=uuid.uuid4(),
    broadcast_message_id=cycle.id,
    worker_id="FOREX-MT5-12345678",
    account_id="12345678",
    latest_status=TradeStatusEnum.CLOSED,
    latest_action="SL",
  )
  session = FakeSession(results=[[cycle], [worker]])
  row = await _record_worker(
    monkeypatch,
    session,
    latest_status=TradeStatusEnum.PARTIALLY_CLOSED,
    latest_action="TP1",
  )

  assert row is cycle
  assert worker.latest_status == TradeStatusEnum.CLOSED
  assert worker.latest_action == "SL"
  assert cycle.last_seq == 1  # not bumped
  assert _added_logs(session) == []


async def test_record_worker_execution_ignores_a_late_rejection(monkeypatch):
  """REJECTED ranks below every live status. Applied to an account that has
  already taken the cycle, it would deny it ever held the position and drop it
  out of an operator FLAT's scope (``close_open_cycles``)."""
  cycle = _cycle()
  worker = BroadcastMessageWorker(
    id=uuid.uuid4(),
    broadcast_message_id=cycle.id,
    worker_id="FOREX-MT5-12345678",
    account_id="12345678",
    latest_status=TradeStatusEnum.OPENED,
    latest_action="OPENED",
  )
  session = FakeSession(results=[[cycle], [worker]])
  await _record_worker(
    monkeypatch,
    session,
    latest_status=TradeStatusEnum.REJECTED,
    latest_action="REJECTED",
    reject_reason="MAX ORDER limit reached",
  )

  assert worker.latest_status == TradeStatusEnum.OPENED
  assert worker.reject_reason is None
  assert _added_logs(session) == []


async def test_record_worker_execution_records_a_first_rejection(monkeypatch):
  """The guard is for an existing row only — a worker whose first report is a
  refusal still gets its REJECTED line in the table."""
  cycle = _cycle()
  session = FakeSession(results=[[cycle], []])
  await _record_worker(
    monkeypatch,
    session,
    latest_status=TradeStatusEnum.REJECTED,
    latest_action="REJECTED",
    reject_reason="MAX ORDER limit reached",
  )

  worker = [r for r in session.added if isinstance(r, BroadcastMessageWorker)][0]
  assert worker.latest_status == TradeStatusEnum.REJECTED
  assert worker.reject_reason == "MAX ORDER limit reached"
  assert len(_added_logs(session)) == 1


async def test_record_worker_execution_without_a_cycle_is_a_noop(monkeypatch):
  """A worker can report a trade for a signal that was never broadcast."""
  session = FakeSession(results=[[]])
  assert await _record_worker(monkeypatch, session) is None
  assert session.added == []


def _worker(cycle, *, worker_id="FOREX-MT5-87654321", **overrides):
  """Another account's row on *cycle*, holding the position by default."""
  base = dict(
    id=uuid.uuid4(),
    broadcast_message_id=cycle.id,
    worker_id=worker_id,
    account_id=worker_id.rsplit("-", 1)[-1],
    latest_status=TradeStatusEnum.OPENED,
    latest_action="OPENED",
  )
  base.update(overrides)
  return BroadcastMessageWorker(**base)


async def _close_last_holder(monkeypatch, cycle, others, **overrides):
  """The account's own row is OPENED; this report closes it."""
  own = _worker(cycle, worker_id="FOREX-MT5-12345678")
  session = FakeSession(results=[[cycle], [own], others])
  kwargs = dict(latest_status=TradeStatusEnum.CLOSED, latest_action="SL")
  kwargs.update(overrides)
  await _record_worker(monkeypatch, session, **kwargs)
  return session


async def test_the_last_holder_closing_closes_the_cycle(monkeypatch):
  """MT5 hit the SL and the strategy sent nothing: before this, the header
  read RUNNING until an operator FLAT swept it."""
  cycle = _cycle()
  session = await _close_last_holder(monkeypatch, cycle, [], closed_price=95.5)

  assert cycle.status == BroadcastStatusEnum.CLOSED
  assert cycle.latest_action == SignalActionEnum.SL
  assert cycle.actions == "LONG,SL"
  event = cycle.events[-1]
  assert event["action"] == "SL"
  assert event["source"] == "WORKERS"
  assert event["price"] == 95.5
  assert event["signal_id"] is None
  logs = _added_logs(session)
  assert [entry.kind for entry in logs] == [
    BroadcastLogKindEnum.EXECUTION,
    BroadcastLogKindEnum.SIGNAL,
  ]
  assert [entry.seq for entry in logs] == [2, 3]
  assert cycle.last_seq == 3


async def test_a_terminal_close_closes_the_cycle_as_flat(monkeypatch):
  cycle = _cycle()
  await _close_last_holder(monkeypatch, cycle, [], latest_action="TERMINAL_CLOSED")

  assert cycle.status == BroadcastStatusEnum.CLOSED
  assert cycle.events[-1]["action"] == "FLAT"


async def test_accounts_leaving_in_different_ways_close_as_flat(monkeypatch):
  cycle = _cycle()
  other = _worker(cycle, latest_status=TradeStatusEnum.CLOSED, latest_action="TP2")
  await _close_last_holder(monkeypatch, cycle, [other])

  assert cycle.events[-1]["action"] == "FLAT"


async def test_accounts_leaving_the_same_way_keep_that_action(monkeypatch):
  cycle = _cycle()
  other = _worker(cycle, latest_status=TradeStatusEnum.CLOSED, latest_action="SL")
  await _close_last_holder(monkeypatch, cycle, [other])

  assert cycle.events[-1]["action"] == "SL"


async def test_a_rejecting_account_does_not_block_the_close(monkeypatch):
  """A worker that refused the entry never held it, so it is not in the way."""
  cycle = _cycle()
  rejected = _worker(
    cycle, latest_status=TradeStatusEnum.REJECTED, latest_action="REJECTED"
  )
  await _close_last_holder(monkeypatch, cycle, [rejected])

  assert cycle.status == BroadcastStatusEnum.CLOSED
  assert cycle.events[-1]["action"] == "SL"


async def test_the_cycle_stays_open_while_another_account_holds_it(monkeypatch):
  cycle = _cycle()
  session = await _close_last_holder(monkeypatch, cycle, [_worker(cycle)])

  assert cycle.status == BroadcastStatusEnum.RUNNING
  assert cycle.actions == "LONG"
  assert [entry.kind for entry in _added_logs(session)] == [
    BroadcastLogKindEnum.EXECUTION
  ]


async def test_a_partial_close_holder_keeps_the_cycle_open(monkeypatch):
  cycle = _cycle()
  partial = _worker(
    cycle, latest_status=TradeStatusEnum.PARTIALLY_CLOSED, latest_action="TP1"
  )
  await _close_last_holder(monkeypatch, cycle, [partial])

  assert cycle.status == BroadcastStatusEnum.RUNNING


async def test_a_cycle_every_worker_rejected_stays_open(monkeypatch):
  """Nobody took it: the trade is the strategy's to close, not the workers'."""
  cycle = _cycle()
  session = FakeSession(results=[[cycle], [], []])
  await _record_worker(
    monkeypatch,
    session,
    latest_status=TradeStatusEnum.REJECTED,
    latest_action="REJECTED",
  )

  assert cycle.status == BroadcastStatusEnum.RUNNING
  assert len(_added_logs(session)) == 1


async def test_a_closed_cycle_is_not_closed_twice(monkeypatch):
  cycle = _cycle(
    status=BroadcastStatusEnum.CLOSED,
    actions="LONG,SL",
    events=[
      {"action": "LONG", "timestamp": "2026-01-01T00:00:00+00:00"},
      {"action": "SL", "timestamp": "2026-01-01T01:00:00+00:00"},
    ],
    last_seq=2,
  )
  session = await _close_last_holder(monkeypatch, cycle, [])

  assert cycle.actions == "LONG,SL"
  assert len(cycle.events) == 2
  assert len(_added_logs(session)) == 1


async def test_a_tp1_cycle_closes_when_the_last_holder_leaves(monkeypatch):
  cycle = _cycle(status=BroadcastStatusEnum.TP1, actions="LONG,TP1")
  await _close_last_holder(monkeypatch, cycle, [], latest_action="R_SL")

  assert cycle.status == BroadcastStatusEnum.CLOSED
  assert cycle.events[-1]["action"] == "R_SL"


def _workers_closed_cycle(**overrides):
  """A cycle the workers closed with an SL after a TP1."""
  base = dict(
    status=BroadcastStatusEnum.CLOSED,
    actions="LONG,TP1,SL",
    latest_action=SignalActionEnum.SL,
    events=[
      {"action": "LONG", "timestamp": "2026-01-01T00:00:00+00:00"},
      {"action": "TP1", "timestamp": "2026-01-01T01:00:00+00:00"},
      {"action": "SL", "source": "WORKERS", "timestamp": "2026-01-01T02:00:00+00:00"},
    ],
    last_seq=3,
  )
  base.update(overrides)
  return _cycle(**base)


async def test_a_late_holder_reopens_a_cycle_the_workers_closed(monkeypatch):
  """An account offline at the signal gets it replayed on reconnect and opens
  after every other account left: CLOSED is terminal, so without this the
  header called the trade over while that account was in it."""
  cycle = _workers_closed_cycle()
  session = FakeSession(results=[[cycle], []])
  await _record_worker(monkeypatch, session, worker_id="FOREX-MT5-87654321")

  assert cycle.status == BroadcastStatusEnum.TP1
  assert cycle.latest_action == SignalActionEnum.LONG
  assert cycle.actions == "LONG,TP1,SL,LONG"
  event = cycle.events[-1]
  assert event["reopen"] is True
  assert event["status"] == "TP1"
  assert event["source"] == "WORKERS"
  assert [entry.kind for entry in _added_logs(session)] == [
    BroadcastLogKindEnum.EXECUTION,
    BroadcastLogKindEnum.SIGNAL,
  ]
  assert cycle.last_seq == 5


async def test_a_reopened_cycle_closes_again_when_its_holder_leaves(monkeypatch):
  cycle = _workers_closed_cycle()
  late = _worker(cycle)
  await _record_worker(
    monkeypatch, FakeSession(results=[[cycle], []]), worker_id=late.worker_id
  )
  assert cycle.status == BroadcastStatusEnum.TP1

  late.latest_status = TradeStatusEnum.OPENED
  closer = FakeSession(results=[[cycle], [late], []])
  await _record_worker(
    monkeypatch,
    closer,
    worker_id=late.worker_id,
    latest_status=TradeStatusEnum.CLOSED,
    latest_action="TP2",
  )

  assert cycle.status == BroadcastStatusEnum.CLOSED
  assert cycle.events[-1]["action"] == "TP2"
  assert cycle.events[-1]["source"] == "WORKERS"


async def test_a_strategy_close_is_not_reopened(monkeypatch):
  """A strategy exit or an operator FLAT is the trade's own end."""
  cycle = _workers_closed_cycle(
    events=[
      {"action": "LONG", "timestamp": "2026-01-01T00:00:00+00:00"},
      {"action": "SL", "timestamp": "2026-01-01T02:00:00+00:00"},
    ],
    actions="LONG,SL",
    last_seq=2,
  )
  session = FakeSession(results=[[cycle], []])
  await _record_worker(monkeypatch, session, worker_id="FOREX-MT5-87654321")

  assert cycle.status == BroadcastStatusEnum.CLOSED
  assert len(cycle.events) == 2


async def test_a_strategy_exit_after_the_workers_close_is_final(monkeypatch):
  cycle = _workers_closed_cycle()
  cycle.events = [*cycle.events, {"action": "SL", "timestamp": "x"}]
  session = FakeSession(results=[[cycle], []])
  await _record_worker(monkeypatch, session, worker_id="FOREX-MT5-87654321")

  assert cycle.status == BroadcastStatusEnum.CLOSED
  assert len(cycle.events) == 4


async def test_a_closing_report_never_reopens(monkeypatch):
  cycle = _workers_closed_cycle()
  session = FakeSession(results=[[cycle], []])
  await _record_worker(
    monkeypatch,
    session,
    worker_id="FOREX-MT5-87654321",
    latest_status=TradeStatusEnum.REJECTED,
    latest_action="REJECTED",
  )

  assert cycle.status == BroadcastStatusEnum.CLOSED
  assert len(cycle.events) == 3


async def test_a_redelivered_open_of_a_closed_account_does_not_reopen(monkeypatch):
  """The account's own row is CLOSED, so its late OPENED is a downgrade."""
  cycle = _workers_closed_cycle()
  own = _worker(
    cycle,
    worker_id="FOREX-MT5-12345678",
    latest_status=TradeStatusEnum.CLOSED,
    latest_action="SL",
  )
  session = FakeSession(results=[[cycle], [own]])
  await _record_worker(monkeypatch, session)

  assert cycle.status == BroadcastStatusEnum.CLOSED
  assert _added_logs(session) == []


async def test_record_worker_execution_raises_on_a_database_error(monkeypatch):
  """Swallowing it let the TRADE consumer ack a report whose write was lost,
  leaving the account OPENED in the Workers table for good."""

  class BrokenSession(FakeSession):
    async def execute(self, stmt):
      raise RuntimeError("connection reset")

  with pytest.raises(RuntimeError):
    await _record_worker(monkeypatch, BrokenSession(results=[]))


# ── Write log claim / finish ────────────────────────────────────────


def _log(cycle_id, seq=1, **overrides) -> BroadcastMessageLog:
  base = dict(
    id=uuid.uuid4(),
    broadcast_message_id=cycle_id,
    seq=seq,
    kind=BroadcastLogKindEnum.SIGNAL,
    payload={},
    status=BroadcastLogStatusEnum.PENDING,
    attempts=0,
  )
  base.update(overrides)
  return BroadcastMessageLog(**base)


def test_retry_backoff_doubles_up_to_the_cap():
  assert retry_backoff_seconds(0) == 0
  assert retry_backoff_seconds(1) == 30
  assert retry_backoff_seconds(2) == 60
  assert retry_backoff_seconds(4) == 240
  assert retry_backoff_seconds(7) == 1800
  assert retry_backoff_seconds(9) == 1800


def test_retry_due_waits_out_the_backoff():
  now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
  assert _retry_due(0, now, now)
  assert _retry_due(2, None, now)
  assert not _retry_due(1, now - timedelta(seconds=29), now)
  assert _retry_due(1, now - timedelta(seconds=30), now)
  assert not _retry_due(3, now - timedelta(seconds=119), now)
  assert _retry_due(3, now - timedelta(seconds=120), now)


async def test_claim_pending_logs_skips_an_entry_still_backing_off(monkeypatch):
  cycle = _cycle()
  now = datetime.now(timezone.utc)
  fresh = _log(cycle.id, 2)
  backing_off = _log(cycle.id, 1, attempts=2, updatedAt=now)
  session = FakeSession(results=[[cycle], [backing_off, fresh]])
  _patch_session(monkeypatch, session)

  claimed = await SqlAlchemyBroadcastMessageRepository().claim_pending_logs(
    cycle.id, max_attempts=10
  )

  assert claimed == [fresh]
  assert backing_off.status == BroadcastLogStatusEnum.PENDING
  assert backing_off.attempts == 2


async def test_list_cycles_skips_cycles_still_backing_off(monkeypatch):
  now = datetime.now(timezone.utc)
  waiting, due, stale = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
  rows = [
    _log(waiting, attempts=1, updatedAt=now),
    _log(due, attempts=1, updatedAt=now - timedelta(minutes=5)),
    _log(due, seq=2),
    _log(
      stale,
      status=BroadcastLogStatusEnum.SENDING,
      attempts=1,
      updatedAt=now - timedelta(minutes=5),
    ),
  ]
  session = FakeSession(results=[rows])
  _patch_session(monkeypatch, session)

  repository = SqlAlchemyBroadcastMessageRepository()
  cycle_ids = await repository.list_cycles_with_pending_logs(
    max_attempts=10, stale_after_seconds=60
  )

  assert cycle_ids == [due, stale]


async def test_list_cycles_honours_the_limit(monkeypatch):
  rows = [_log(uuid.uuid4()) for _ in range(3)]
  session = FakeSession(results=[rows])
  _patch_session(monkeypatch, session)

  repository = SqlAlchemyBroadcastMessageRepository()
  cycle_ids = await repository.list_cycles_with_pending_logs(
    max_attempts=10, stale_after_seconds=60, limit=2
  )

  assert cycle_ids == [rows[0].broadcast_message_id, rows[1].broadcast_message_id]


async def test_list_cycles_reads_no_payloads(monkeypatch):
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)

  await SqlAlchemyBroadcastMessageRepository().list_cycles_with_pending_logs(
    max_attempts=10, stale_after_seconds=60
  )

  selected = {column.name for column in session.statements[0].selected_columns}
  assert selected == {"broadcast_message_id", "status", "attempts", "updatedAt"}


async def test_claim_pending_logs_marks_them_sending(monkeypatch):
  cycle = _cycle()
  entries = [_log(cycle.id, 1), _log(cycle.id, 2)]
  session = FakeSession(results=[[cycle], entries])
  _patch_session(monkeypatch, session)

  claimed = await SqlAlchemyBroadcastMessageRepository().claim_pending_logs(
    cycle.id, max_attempts=5
  )

  assert claimed == entries
  assert all(e.status == BroadcastLogStatusEnum.SENDING for e in entries)
  assert all(e.attempts == 1 for e in entries)


async def test_finish_logs_marks_delivered(monkeypatch):
  entry = _log(uuid.uuid4(), status=BroadcastLogStatusEnum.SENDING, attempts=1)
  session = FakeSession(results=[[entry]])
  _patch_session(monkeypatch, session)

  await SqlAlchemyBroadcastMessageRepository().finish_logs([entry.id], delivered=True)

  assert entry.status == BroadcastLogStatusEnum.DELIVERED
  assert entry.delivered_at is not None


async def test_finish_logs_returns_a_failed_entry_to_pending(monkeypatch):
  entry = _log(uuid.uuid4(), status=BroadcastLogStatusEnum.SENDING, attempts=1)
  session = FakeSession(results=[[entry]])
  _patch_session(monkeypatch, session)

  await SqlAlchemyBroadcastMessageRepository().finish_logs(
    [entry.id], delivered=False, error="telegram down", max_attempts=5
  )

  assert entry.status == BroadcastLogStatusEnum.PENDING
  assert entry.last_error == "telegram down"


async def test_finish_logs_fails_an_entry_that_used_up_its_attempts(monkeypatch):
  entry = _log(uuid.uuid4(), status=BroadcastLogStatusEnum.SENDING, attempts=5)
  session = FakeSession(results=[[entry]])
  _patch_session(monkeypatch, session)

  await SqlAlchemyBroadcastMessageRepository().finish_logs(
    [entry.id], delivered=False, error="gone", max_attempts=5
  )

  assert entry.status == BroadcastLogStatusEnum.FAILED


async def test_defer_logs_returns_an_entry_to_pending_without_spending_an_attempt(
  monkeypatch,
):
  """Parking a cycle while broadcasting is off is not a delivery attempt — the
  counter must not creep towards ``max_attempts`` while nothing is tried."""
  entry = _log(uuid.uuid4(), status=BroadcastLogStatusEnum.SENDING, attempts=1)
  session = FakeSession(results=[[entry]])
  _patch_session(monkeypatch, session)

  await SqlAlchemyBroadcastMessageRepository().defer_logs([entry.id], reason="silenced")

  assert entry.status == BroadcastLogStatusEnum.PENDING
  assert entry.attempts == 0
  assert entry.last_error == "silenced"


async def test_reclaim_stale_logs_returns_them_to_pending(monkeypatch):
  """A dispatcher that died mid-delivery leaves entries in SENDING; nothing
  else would ever pick them up again."""
  entry = _log(uuid.uuid4(), status=BroadcastLogStatusEnum.SENDING, attempts=1)
  session = FakeSession(results=[[entry]])
  _patch_session(monkeypatch, session)

  count = await SqlAlchemyBroadcastMessageRepository().reclaim_stale_logs(
    stale_after_seconds=60
  )

  assert count == 1
  assert entry.status == BroadcastLogStatusEnum.PENDING


async def test_mark_broadcast_stamps_the_cycle(monkeypatch):
  cycle = _cycle()
  session = FakeSession(results=[[cycle]])
  _patch_session(monkeypatch, session)

  assert await SqlAlchemyBroadcastMessageRepository().mark_broadcast(cycle.id) is True
  assert cycle.last_broadcast_at is not None


async def test_mark_broadcast_missing_row_is_false(monkeypatch):
  session = FakeSession(results=[[]])
  _patch_session(monkeypatch, session)
  assert (
    await SqlAlchemyBroadcastMessageRepository().mark_broadcast(uuid.uuid4()) is False
  )


# ── Redelivery key, permanent failure, strict setting read ──────────


async def test_log_signal_stores_the_delivery_key(monkeypatch):
  session = FakeSession(results=[])
  _patch_session(monkeypatch, session)

  await SqlAlchemySignalRepository().log_signal(_payload(), delivery_key="msgid:abc")
  assert session.added[0].delivery_key == "msgid:abc"


async def test_get_by_delivery_key_returns_the_row(monkeypatch):
  row = Signal(id=uuid.uuid4(), delivery_key="msgid:abc")
  session = FakeSession(results=[[row]])
  _patch_session(monkeypatch, session)

  assert await SqlAlchemySignalRepository().get_by_delivery_key("msgid:abc") is row


async def test_get_by_delivery_key_raises_on_db_error(monkeypatch):
  @contextlib.asynccontextmanager
  async def boom():
    raise RuntimeError("db down")
    yield

  monkeypatch.setattr(repo_mod._session, "get_session", boom)
  # "Unknown" must not read as "not delivered yet".
  with pytest.raises(RuntimeError):
    await SqlAlchemySignalRepository().get_by_delivery_key("msgid:abc")


async def test_mark_failed_flips_the_row_and_drains_attempts(monkeypatch):
  row = Signal(
    id=uuid.uuid4(), status=SignalStatusEnum.QUEUED, attempts=3, last_attempt=None
  )
  session = FakeSession(results=[[row]])
  _patch_session(monkeypatch, session)

  assert await SqlAlchemySignalRepository().mark_failed(str(row.id)) is True
  assert row.status == SignalStatusEnum.FAILED
  assert row.attempts == 0
  assert row.last_attempt is not None


async def test_mark_failed_rejects_an_invalid_id():
  assert await SqlAlchemySignalRepository().mark_failed("not-a-uuid") is False


async def test_get_strict_returns_the_value(monkeypatch):
  row = BrokerSetting(id=uuid.uuid4(), key="signal_blocked", value="1")
  session = FakeSession(results=[[row]])
  _patch_session(monkeypatch, session)

  assert await SqlAlchemySettingRepository().get_strict("signal_blocked") == "1"


async def test_get_strict_raises_where_get_answers_none(monkeypatch):
  @contextlib.asynccontextmanager
  async def boom():
    raise RuntimeError("db down")
    yield

  monkeypatch.setattr(repo_mod._session, "get_session", boom)
  assert await SqlAlchemySettingRepository().get("signal_blocked") is None
  with pytest.raises(RuntimeError):
    await SqlAlchemySettingRepository().get_strict("signal_blocked")


async def test_set_upserts_in_one_statement(monkeypatch):
  """Read-then-write loses a concurrent writer: two admin calls on one key both
  read "missing" and both insert, so one fails on the unique index."""
  session = FakeSession(results=[])
  _patch_session(monkeypatch, session)

  assert await SqlAlchemySettingRepository().set("signal_blocked", "1") is True

  assert session.added == []
  sql, params = _compiled(session.statements[0])
  assert sql.startswith("INSERT INTO broker_settings")
  assert "ON CONFLICT (key) DO UPDATE SET value = excluded.value" in sql
  assert params["value"] == "1"
  assert params["key"] == "signal_blocked"
  # ``updatedAt`` is set in the SET clause: the column's ``onupdate`` is an ORM
  # hook on a flushed instance and nothing is flushed here, so without it the
  # timestamp would stop moving the day this became an upsert.
  assert '"updatedAt" = now()' in sql


async def test_set_reports_failure_rather_than_raising(monkeypatch):
  class BoomSession(FakeSession):
    async def execute(self, _stmt):
      raise RuntimeError("db down")

  _patch_session(monkeypatch, BoomSession(results=[]))
  assert await SqlAlchemySettingRepository().set("signal_blocked", "1") is False


async def test_get_many_strict_returns_found_keys(monkeypatch):
  row = BrokerSetting(id=uuid.uuid4(), key="a", value="1")
  session = FakeSession(results=[[row]])
  _patch_session(monkeypatch, session)

  assert await SqlAlchemySettingRepository().get_many_strict(["a", "b"]) == {"a": "1"}


async def test_get_many_strict_raises_where_get_many_answers_empty(monkeypatch):
  @contextlib.asynccontextmanager
  async def boom():
    raise RuntimeError("db down")
    yield

  monkeypatch.setattr(repo_mod._session, "get_session", boom)
  assert await SqlAlchemySettingRepository().get_many(["a"]) == {}
  with pytest.raises(RuntimeError):
    await SqlAlchemySettingRepository().get_many_strict(["a"])
