"""Whose ``accounts`` row a worker's gateway is written onto.

A row written before the ``gateway`` column existed has none. Its worker can fill
it in only in a single-gateway market. Another owner's worker may carry the
same account id on another gateway, so these tests run the real statements on an
in-memory SQLite: what matters is which row is picked, and a fake session
returning canned rows would decide that itself.
"""

from __future__ import annotations

import contextlib
import uuid
from pathlib import Path

import pytest
from alembic.script import ScriptDirectory
from sqlalchemy import JSON, Column, MetaData, String, Table, create_engine, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from broker.db import repository as repo_mod
from broker.db.models import (
  Account,
  AccountBotLink,
  AccountLinkToken,
  BroadcastMessage,
  BroadcastMessageLog,
  BroadcastMessageWorker,
  BrokerSetting,
  Trade,
)
from broker.db.repository import (
  SqlAlchemyAccountRepository,
  SqlAlchemyBroadcastMessageRepository,
  SqlAlchemyTradeRepository,
)
from broker.schemas.account_schema import GATEWAYS_BY_MARKET, MarketTypeEnum
from broker.schemas.core import (
  BotPlatformTypeEnum,
  BroadcastStatusEnum,
  SignalActionEnum,
)
from broker.schemas.trade_event_schema import PositionEvent
from broker.schemas.trade_schema import TradeStatusEnum
from tests.test_nats_system_consumer import (
  FakeMsg,
  FakeSignalRepo,
  _make_consumer,
  _worker_connected_payload,
)

SHARED_ID = "100234"
OWNER_A = 4242
FOREX = MarketTypeEnum.FOREX

# The real table cannot be created on SQLite: ``settings`` is JSONB.
ACCOUNTS = Table(
  "accounts",
  MetaData(),
  *(
    Column(
      column.name,
      JSON() if column.name == "settings" else column.type,
      primary_key=column.primary_key,
    )
    for column in Account.__table__.c
  ),
)


class _AsyncSession:
  """The ``AsyncSession`` methods the repositories use, over a sync session (no
  async SQLite driver is installed)."""

  def __init__(self, session: Session) -> None:
    self._session = session

  async def execute(self, statement):
    return self._session.execute(statement)

  def add(self, row) -> None:
    self._session.add(row)

  async def flush(self) -> None:
    self._session.flush()

  async def refresh(self, row) -> None:
    self._session.refresh(row)


@pytest.fixture
def engine(monkeypatch):
  engine = create_engine("sqlite://", poolclass=StaticPool)
  ACCOUNTS.create(engine)
  for model in (AccountBotLink, AccountLinkToken, Trade):
    model.__table__.create(engine)

  @contextlib.asynccontextmanager
  async def get_session():
    with Session(engine, expire_on_commit=False) as session, session.begin():
      yield _AsyncSession(session)

  monkeypatch.setattr(repo_mod._session, "get_session", get_session)
  yield engine
  engine.dispose()


def _add_linked_account(
  engine, gateway: str | None = None, *, settings: dict | None = None
) -> uuid.UUID:
  """Owner A's FOREX account, linked to their Telegram user."""
  account_uuid = uuid.uuid4()
  with Session(engine) as session, session.begin():
    session.add(
      Account(
        id=account_uuid,
        account_id=SHARED_ID,
        market=FOREX,
        gateway=gateway,
        settings=settings or {},
      )
    )
    session.add(
      AccountBotLink(
        account_id=account_uuid,
        platform=BotPlatformTypeEnum.TELEGRAM,
        platform_user_id=str(OWNER_A),
      )
    )
  return account_uuid


def _gateways(engine) -> dict[uuid.UUID, str | None]:
  with Session(engine) as session:
    return dict(session.execute(select(Account.id, Account.gateway)).tuples().all())


def _report(gateway: str | None, **overrides) -> PositionEvent:
  return PositionEvent(
    **{
      "event": "CREATED",
      "market": "FOREX",
      "gateway": gateway,
      "account_id": SHARED_ID,
      "strategy": "strat",
      "id": 1,
      "ref_source_id": "position-1",
      "ref_id": "ref-1",
      "symbol": "XAUUSD",
      "action": "LONG",
      "volume": 0.1,
      "opened_price": 100.0,
      "status": "OPENED",
    }
    | overrides
  )


async def _connect(gateway: str) -> None:
  await SqlAlchemyAccountRepository().upsert_gateway(SHARED_ID, FOREX, gateway)


async def _trade(gateway: str) -> None:
  await SqlAlchemyTradeRepository().upsert_by_position_event(_report(gateway))


FIRST_CONTACT = [
  pytest.param(_connect, id="connects"),
  pytest.param(_trade, id="reports-a-trade"),
]


@pytest.fixture
def mt5_only(monkeypatch):
  """The FOREX market before the deployment that adds cTrader."""
  monkeypatch.setitem(GATEWAYS_BY_MARKET, FOREX, ["MT5"])


@pytest.mark.parametrize("gateway", ["MT5", "CTRADER"])
@pytest.mark.parametrize("first_contact", FIRST_CONTACT)
async def test_neither_forex_gateway_takes_over_a_linked_account_without_one(
  engine, first_contact, gateway
):
  account_a = _add_linked_account(engine, settings={"signal_blocked": True})

  await first_contact(gateway)

  gateways = _gateways(engine)
  assert gateways.pop(account_a) is None
  assert list(gateways.values()) == [gateway]
  assert (
    await SqlAlchemyAccountRepository().get_settings(SHARED_ID, FOREX, gateway) == {}
  )


async def test_the_linked_owner_is_not_shown_the_foreign_workers_trades(engine):
  account_a = _add_linked_account(engine)

  await _connect("CTRADER")
  await _trade("CTRADER")

  shown = await SqlAlchemyTradeRepository().list_by_account(
    SHARED_ID,
    limit=50,
    offset=0,
    market=FOREX,
    gateway=_gateways(engine)[account_a],
    telegram_user_id=OWNER_A,
  )
  assert shown == []


@pytest.mark.parametrize("first_contact", FIRST_CONTACT)
async def test_the_accounts_own_worker_fills_in_its_gateway(
  engine, mt5_only, first_contact
):
  account_a = _add_linked_account(engine)

  await first_contact("MT5")

  assert _gateways(engine) == {account_a: "MT5"}


@pytest.mark.parametrize("spelling", ["mt5", " MT5"])
@pytest.mark.parametrize("first_contact", FIRST_CONTACT)
async def test_another_spelling_of_the_markets_gateway_is_not_foreign(
  engine, mt5_only, first_contact, spelling
):
  account_a = _add_linked_account(engine, settings={"signal_blocked": True})

  await first_contact(spelling)
  stored = await SqlAlchemyAccountRepository().get_settings(SHARED_ID, FOREX, spelling)

  # Kept as sent: the worker listens on a subject that carries its own spelling.
  assert _gateways(engine) == {account_a: spelling}
  assert stored == {"signal_blocked": True}


async def test_ctrader_handshake_and_report_use_the_open_api_id(engine):
  """The displayed traderLogin can even be another account's Open API ID."""
  account_id, trader_login = SHARED_ID, "7890"
  registered = _add_linked_account(engine, "CTRADER", settings={"signal_blocked": True})
  accounts = SqlAlchemyAccountRepository()
  await accounts.upsert_gateway(trader_login, FOREX, "CTRADER")
  consumer, _, publisher = _make_consumer(accounts=accounts, signals=FakeSignalRepo())
  worker_id = f"FOREX-CTRADER-{account_id}"
  payload = _worker_connected_payload(
    account_id=worker_id, market="FOREX", gateway="CTRADER"
  )
  await consumer.handle_subject_system(FakeMsg(payload, reply="_INBOX.test"))
  (ack,) = publisher.acks
  assert ack["account_id"] == worker_id
  assert ack["settings"].signal_blocked is True

  trade = await SqlAlchemyTradeRepository().upsert_by_position_event(
    _report("CTRADER", account_id=account_id, account_balance=500)
  )
  assert trade.account_id == account_id
  with Session(engine) as session:
    rows = {row.account_id: row for row in session.scalars(select(Account))}
    assert set(rows) == {account_id, trader_login}
    assert rows[account_id].id == registered
    assert rows[account_id].account_balance == 500
    assert rows[trader_login].account_balance is None


async def test_each_forex_worker_keeps_its_own_settings_with_the_same_id(engine):
  _add_linked_account(engine, "MT5", settings={"signal_blocked": True})
  _add_linked_account(engine, "CTRADER", settings={"max_open_orders": 2})

  await _connect("CTRADER")
  await _connect("MT5")
  accounts = SqlAlchemyAccountRepository()

  assert await accounts.get_settings(SHARED_ID, FOREX, "MT5") == {
    "signal_blocked": True
  }
  assert await accounts.get_settings(SHARED_ID, FOREX, "CTRADER") == {
    "max_open_orders": 2
  }


async def test_the_accounts_own_worker_reads_its_settings_before_the_backfill(
  engine, mt5_only
):
  """``upsert_gateway`` only logs a failure, so the settings may be read while the
  row still has no gateway."""
  _add_linked_account(engine, settings={"signal_blocked": True})

  stored = await SqlAlchemyAccountRepository().get_settings(SHARED_ID, FOREX, "MT5")

  assert stored == {"signal_blocked": True}


async def test_the_exact_gateways_settings_win_over_a_row_without_one(engine, mt5_only):
  _add_linked_account(engine, settings={"signal_blocked": True})
  _add_linked_account(engine, "MT5", settings={"max_open_orders": 3})

  stored = await SqlAlchemyAccountRepository().get_settings(SHARED_ID, FOREX, "MT5")

  assert stored == {"max_open_orders": 3}


async def test_forex_reports_with_the_same_reference_stay_on_their_gateway(engine):
  trades = SqlAlchemyTradeRepository()
  legacy = await trades.upsert_by_position_event(_report(None))
  mt5 = await trades.upsert_by_position_event(_report("MT5"))
  ctrader = await trades.upsert_by_position_event(_report("CTRADER"))
  closed = await trades.upsert_by_position_event(_report("CTRADER", status="SL"))

  assert closed.id == ctrader.id
  with Session(engine) as session:
    rows = session.scalars(select(Trade)).all()
    assert {row.gateway: (row.id, row.is_running) for row in rows} == {
      None: (legacy.id, True),
      "MT5": (mt5.id, True),
      "CTRADER": (ctrader.id, False),
    }


async def test_a_sole_gateway_can_still_update_a_trade_without_one(engine):
  trades = SqlAlchemyTradeRepository()
  opened = await trades.upsert_by_position_event(_report(None, market="CRYPTO"))
  closed = await trades.upsert_by_position_event(
    _report("BINANCE", market="CRYPTO", status="SL")
  )
  assert (closed.id, closed.gateway, closed.is_running) == (opened.id, "BINANCE", False)


@pytest.fixture
def upgrade_forex(engine, monkeypatch):
  """Run the revision's updates and guard query on SQLite, without LOCK or DO."""
  scripts = ScriptDirectory(str(Path(__file__).resolve().parents[1] / "alembic"))
  migration = scripts.get_revision("1a5a13884d8b").module
  keys = Table(
    "worker_keys",
    MetaData(),
    *(
      Column(name, String) for name in ("market", "gateway", "account_id", "revoked_at")
    ),
  )
  keys.create(engine)
  engine.dialect.type_compiler_instance.visit_JSONB = lambda *args, **kwargs: "JSON"
  for model in (
    BroadcastMessage,
    BroadcastMessageWorker,
    BroadcastMessageLog,
    BrokerSetting,
  ):
    model.__table__.create(engine)

  def upgrade(key_gateway=None):
    if key_gateway:
      with engine.begin() as connection:
        connection.execute(
          keys.insert().values(
            market="FOREX", gateway=key_gateway, account_id=SHARED_ID
          )
        )

    with engine.connect() as connection:
      # sqlite3 does not implicitly open a transaction for a WITH statement.
      connection.exec_driver_sql("BEGIN")

      def execute(statement):
        if not statement.lstrip().startswith(("LOCK TABLE", "DO ")):
          connection.exec_driver_sql(statement)

      monkeypatch.setattr(migration.op, "execute", execute)
      migration.upgrade()
      unresolved = connection.exec_driver_sql(migration._UNRESOLVED).one_or_none()
      if unresolved is None:
        connection.commit()
      return unresolved

  return upgrade


def _add_broadcast(
  engine, *workers, status=BroadcastStatusEnum.RUNNING, symbol="XAUUSD"
):
  with Session(engine) as session, session.begin():
    cycle = BroadcastMessage(
      symbol=symbol,
      strategy="book",
      signal_uxid="AAAA000000000001",
      latest_action=SignalActionEnum.LONG,
      status=status,
    )
    session.add(cycle)
    session.flush()
    for gateway, latest_status in workers:
      session.add(
        BroadcastMessageWorker(
          broadcast_message_id=cycle.id,
          worker_id=f"FOREX-{gateway or ''}-{SHARED_ID}",
          market=FOREX,
          gateway=gateway,
          account_id=SHARED_ID,
          latest_status=latest_status,
        )
      )


@pytest.mark.parametrize("missing", [None, "", "  "])
async def test_upgrade_keeps_mt5_settings_and_closes_the_original_trade(
  engine, upgrade_forex, missing
):
  settings = {"signal_blocked": True, "risk_level": 2, "max_open_orders": 1}
  account = _add_linked_account(engine, missing, settings=settings)
  trade_id = _add_trade_stored_with_an_empty_gateway(engine)

  _add_broadcast(engine, (None, TradeStatusEnum.OPENED))
  assert upgrade_forex("MT5") is None
  with Session(engine) as session:
    holder = session.scalars(select(BroadcastMessageWorker)).one()
    assert (holder.gateway, holder.worker_id) == ("MT5", f"FOREX-MT5-{SHARED_ID}")
  await _connect("MT5")
  assert _gateways(engine) == {account: "MT5"}
  assert (
    await SqlAlchemyAccountRepository().get_settings(SHARED_ID, FOREX, "MT5")
    == settings
  )
  trades = SqlAlchemyTradeRepository()
  closed = await trades.upsert_by_position_event(
    _report("MT5", event="UPDATED", status="SL")
  )
  assert (closed.id, closed.is_running) == (trade_id, False)
  assert await trades.get_for_telegram_user(trade_id, OWNER_A) is not None


@pytest.mark.parametrize("case", ["unknown", "duplicate", "conflict", "same-reference"])
def test_upgrade_detects_ambiguous_ownership(engine, upgrade_forex, case):
  account = _add_linked_account(engine)
  _add_trade_stored_with_an_empty_gateway(engine)
  if case == "duplicate":
    _add_linked_account(engine, "MT5")
  if case == "same-reference":
    _add_trade_stored_with_an_empty_gateway(engine, gateway=None)
  key = {"unknown": None, "conflict": "CTRADER"}.get(case, "MT5")
  unresolved = upgrade_forex(key)
  if case == "same-reference":
    assert unresolved == (0, 2, 0)
  else:
    assert unresolved == (1, 1, 0)
  assert _gateways(engine)[account] is None
  with Session(engine) as session:
    expected = {"", None} if case == "same-reference" else {""}
    assert set(session.scalars(select(Trade.gateway))) == expected


@pytest.mark.parametrize(
  ("cycle_status", "legacy_status", "mt5_status"),
  [
    (
      BroadcastStatusEnum.RUNNING,
      TradeStatusEnum.OPENED,
      TradeStatusEnum.PARTIALLY_CLOSED,
    ),
    (BroadcastStatusEnum.TP1, TradeStatusEnum.PARTIALLY_CLOSED, TradeStatusEnum.CLOSED),
  ],
)
def test_duplicate_live_holder_alone_blocks_the_upgrade(
  engine, upgrade_forex, cycle_status, legacy_status, mt5_status
):
  account = _add_linked_account(engine)
  trade = _add_trade_stored_with_an_empty_gateway(engine)
  _add_broadcast(
    engine, (None, legacy_status), ("MT5", mt5_status), status=cycle_status
  )

  # Ownership is verified, but a close would leave the legacy row holding the cycle.
  assert upgrade_forex("MT5") == (0, 0, 1)
  assert _gateways(engine)[account] is None
  with Session(engine) as session:
    assert session.get(Trade, trade).gateway == ""
    assert {
      (worker.gateway, worker.latest_status)
      for worker in session.scalars(select(BroadcastMessageWorker))
    } == {(None, legacy_status), ("MT5", mt5_status)}


def test_the_upgrade_compares_the_broadcast_status_as_text():
  """An empty database runs the whole chain in one transaction. PostgreSQL
  refuses ``TP1`` as an enum value there, because an earlier revision of that
  transaction adds it. SQLite has no enums, so only the statement can be checked.
  """
  scripts = ScriptDirectory(str(Path(__file__).resolve().parents[1] / "alembic"))
  sql = scripts.get_revision("1a5a13884d8b").module._UNRESOLVED

  assert "CAST(status AS TEXT) IN ('RUNNING', 'TP1')" in sql
  assert sql.count("'TP1'") == 1


@pytest.mark.parametrize("close_by", ["report", "flat"])
async def test_only_a_live_holder_on_the_same_cycle_blocks_mt5(
  engine, upgrade_forex, close_by
):
  _add_linked_account(engine, "MT5")
  legacy = (None, TradeStatusEnum.OPENED)
  mt5 = ("MT5", TradeStatusEnum.OPENED)
  _add_broadcast(engine, legacy)
  _add_broadcast(
    engine, legacy, mt5, symbol="EURUSD", status=BroadcastStatusEnum.CLOSED
  )
  _add_broadcast(engine, (None, TradeStatusEnum.CLOSED), mt5, symbol="GBPUSD")

  assert upgrade_forex() is None
  repository = SqlAlchemyBroadcastMessageRepository()
  if close_by == "report":
    cycle = await repository.record_worker_execution(
      symbol="XAUUSD",
      strategy="book",
      signal_uxid="AAAA000000000001",
      worker_id=f"FOREX-MT5-{SHARED_ID}",
      account_id=SHARED_ID,
      market=FOREX,
      gateway="MT5",
      latest_status=TradeStatusEnum.CLOSED,
      latest_action="SL",
    )
  else:
    (cycle,) = await repository.close_open_cycles(
      event={"action": "FLAT", "source": "ADMIN"},
      symbol="XAUUSD",
      market=FOREX,
      gateway="MT5",
    )
  assert cycle.status == BroadcastStatusEnum.CLOSED


async def test_a_report_without_gateway_stays_on_the_row_without_one(engine):
  account_a = _add_linked_account(engine)

  await _trade(None)

  assert _gateways(engine) == {account_a: None}


@pytest.mark.parametrize("first_contact", FIRST_CONTACT)
async def test_a_foreign_worker_that_loses_the_insert_race_finds_its_own_row(
  engine, monkeypatch, first_contact
):
  """Its handshake and its first report both insert its row. The loser retries,
  and must land on the winner's row, not on the linked one without a gateway."""
  account_a = _add_linked_account(engine)
  winner = uuid.uuid4()
  get_session = repo_mod._session.get_session
  attempts = 0

  @contextlib.asynccontextmanager
  async def losing_the_first_commit():
    nonlocal attempts
    attempts += 1
    if attempts > 1:
      async with get_session() as session:
        yield session
      return
    with Session(engine) as session:
      yield _AsyncSession(session)
      session.rollback()
    with Session(engine) as session, session.begin():
      session.add(
        Account(id=winner, account_id=SHARED_ID, market=FOREX, gateway="CTRADER")
      )
    raise IntegrityError("insert", None, Exception("duplicate key"))

  monkeypatch.setattr(repo_mod._session, "get_session", losing_the_first_commit)

  await first_contact("CTRADER")

  assert attempts == 2
  assert _gateways(engine) == {account_a: None, winner: "CTRADER"}


@pytest.mark.parametrize("blank", ["", "  "])
async def test_an_empty_gateway_is_no_gateway(engine, blank):
  """A worker may send the field empty instead of leaving it out."""
  account_a = _add_linked_account(engine, settings={"signal_blocked": True})

  await _connect(blank)
  await _trade(blank)

  assert _gateways(engine) == {account_a: None}
  shown = await SqlAlchemyTradeRepository().list_by_account(
    SHARED_ID,
    limit=50,
    offset=0,
    market=FOREX,
    gateway=None,
    telegram_user_id=OWNER_A,
  )
  assert [trade.gateway for trade in shown] == [None]
  stored = await SqlAlchemyAccountRepository().get_settings(SHARED_ID, FOREX, blank)
  assert stored == {"signal_blocked": True}


@pytest.mark.parametrize("blank", ["", "  "])
async def test_connecting_without_a_gateway_adds_no_account(engine, blank):
  await _connect(blank)

  assert _gateways(engine) == {}


@pytest.mark.parametrize(
  "sent, read", [("", None), ("  ", None), (None, None), ("MT5", "MT5")]
)
def test_a_report_reads_a_blank_gateway_as_none(sent, read):
  assert _report(sent).gateway == read


def _add_trade_stored_with_an_empty_gateway(
  engine, gateway: str | None = ""
) -> uuid.UUID:
  """One running trade the way earlier versions kept it."""
  trade_id = uuid.uuid4()
  with Session(engine) as session, session.begin():
    session.add(
      Trade(
        id=trade_id,
        account_id=SHARED_ID,
        market=FOREX,
        gateway=gateway,
        ref_id="position-1",
        strategy="strat",
        strategy_code="",
        symbol="XAUUSD",
        action=SignalActionEnum.LONG,
        price=100.0,
        quantity=0.1,
        is_running=True,
        risk_percent=1.0,
        status=TradeStatusEnum.OPENED,
      )
    )
  return trade_id


async def test_rows_stored_with_an_empty_gateway_are_still_found(engine):
  """Earlier versions stored the empty string. The worker that sent it must find
  its account, its settings and its open trade again."""
  account_a = _add_linked_account(engine, "", settings={"signal_blocked": True})
  trade_id = _add_trade_stored_with_an_empty_gateway(engine)

  stored = await SqlAlchemyAccountRepository().get_settings(SHARED_ID, FOREX, "")
  closed = await SqlAlchemyTradeRepository().upsert_by_position_event(
    _report("", status="SL")
  )

  assert stored == {"signal_blocked": True}
  assert (closed.id, closed.is_running, closed.gateway) == (trade_id, False, None)
  assert _gateways(engine) == {account_a: None}


async def test_an_empty_gateway_stays_unclaimed_with_two_forex_workers(engine):
  account_a = _add_linked_account(engine, "")
  trade_id = _add_trade_stored_with_an_empty_gateway(engine)

  await _connect("CTRADER")
  await _connect("MT5")

  gateways = _gateways(engine)
  assert gateways.pop(account_a) == ""
  assert sorted(gateways.values()) == ["CTRADER", "MT5"]
  found = await SqlAlchemyTradeRepository().get_for_telegram_user(trade_id, OWNER_A)
  assert found is None  # it could be the CTRADER account's as well


async def test_the_filled_in_account_keeps_its_trades_without_a_gateway(
  engine, mt5_only
):
  _add_linked_account(engine, "")
  trade_id = _add_trade_stored_with_an_empty_gateway(engine)

  await _connect("MT5")

  found = await SqlAlchemyTradeRepository().get_for_telegram_user(trade_id, OWNER_A)
  assert found is not None


async def test_a_padded_gateway_keeps_finding_its_own_row(engine):
  """Only a blank value reads as none; any other is compared as it was sent."""
  await _connect(" MT5")
  await _connect(" MT5")
  await _trade(" MT5")

  assert list(_gateways(engine).values()) == [" MT5"]
