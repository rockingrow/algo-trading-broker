"""Whose ``accounts`` row a worker's gateway is written onto.

A row written before the ``gateway`` column existed has none, and its worker fills
it in when it connects or reports a trade. Another owner's worker may carry the
same account id on another gateway, so these tests run the real statements on an
in-memory SQLite: what matters is which row is picked, and a fake session
returning canned rows would decide that itself.
"""

from __future__ import annotations

import contextlib
import uuid

import pytest
from sqlalchemy import JSON, Column, MetaData, Table, create_engine, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from broker.db import repository as repo_mod
from broker.db.models import Account, AccountBotLink, AccountLinkToken, Trade
from broker.db.repository import (
  SqlAlchemyAccountRepository,
  SqlAlchemyTradeRepository,
)
from broker.schemas.account_schema import GATEWAYS_BY_MARKET, MarketTypeEnum
from broker.schemas.core import BotPlatformTypeEnum, SignalActionEnum
from broker.schemas.trade_event_schema import PositionEvent
from broker.schemas.trade_schema import TradeStatusEnum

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


@pytest.mark.parametrize("first_contact", FIRST_CONTACT)
async def test_a_foreign_worker_does_not_take_over_a_linked_account(
  engine, first_contact
):
  account_a = _add_linked_account(engine)

  await first_contact("CTRADER")

  gateways = _gateways(engine)
  assert gateways.pop(account_a) is None
  assert list(gateways.values()) == ["CTRADER"]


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
async def test_the_accounts_own_worker_fills_in_its_gateway(engine, first_contact):
  account_a = _add_linked_account(engine)

  await first_contact("MT5")

  assert _gateways(engine) == {account_a: "MT5"}


@pytest.mark.parametrize("spelling", ["mt5", " MT5"])
@pytest.mark.parametrize("first_contact", FIRST_CONTACT)
async def test_another_spelling_of_the_markets_gateway_is_not_foreign(
  engine, first_contact, spelling
):
  account_a = _add_linked_account(engine, settings={"signal_blocked": True})

  await first_contact(spelling)
  stored = await SqlAlchemyAccountRepository().get_settings(SHARED_ID, FOREX, spelling)

  # Kept as sent: the worker listens on a subject that carries its own spelling.
  assert _gateways(engine) == {account_a: spelling}
  assert stored == {"signal_blocked": True}


async def test_a_foreign_worker_is_not_given_the_linked_accounts_settings(engine):
  _add_linked_account(engine, settings={"signal_blocked": True})

  await _connect("CTRADER")
  stored = await SqlAlchemyAccountRepository().get_settings(SHARED_ID, FOREX, "CTRADER")

  assert stored == {}


async def test_the_accounts_own_worker_reads_its_settings_before_the_backfill(engine):
  """``upsert_gateway`` only logs a failure, so the settings may be read while the
  row still has no gateway."""
  _add_linked_account(engine, settings={"signal_blocked": True})

  stored = await SqlAlchemyAccountRepository().get_settings(SHARED_ID, FOREX, "MT5")

  assert stored == {"signal_blocked": True}


async def test_the_exact_gateways_settings_win_over_a_row_without_one(engine):
  _add_linked_account(engine, settings={"signal_blocked": True})
  _add_linked_account(engine, "MT5", settings={"max_open_orders": 3})

  stored = await SqlAlchemyAccountRepository().get_settings(SHARED_ID, FOREX, "MT5")

  assert stored == {"max_open_orders": 3}


@pytest.mark.parametrize("gateway", ["MT5", "CTRADER"])
@pytest.mark.parametrize("first_contact", FIRST_CONTACT)
async def test_nobody_fills_in_the_gateway_once_the_market_has_two(
  engine, monkeypatch, first_contact, gateway
):
  monkeypatch.setitem(GATEWAYS_BY_MARKET, FOREX, ["MT5", "CTRADER"])
  account_a = _add_linked_account(engine)

  await first_contact(gateway)

  gateways = _gateways(engine)
  assert gateways.pop(account_a) is None
  assert list(gateways.values()) == [gateway]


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


def _add_trade_stored_with_an_empty_gateway(engine) -> uuid.UUID:
  """One running trade the way earlier versions kept it."""
  trade_id = uuid.uuid4()
  with Session(engine) as session, session.begin():
    session.add(
      Trade(
        id=trade_id,
        account_id=SHARED_ID,
        market=FOREX,
        gateway="",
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


async def test_an_account_stored_with_an_empty_gateway_is_filled_in(engine):
  account_a = _add_linked_account(engine, "")
  trade_id = _add_trade_stored_with_an_empty_gateway(engine)

  await _connect("CTRADER")
  await _connect("MT5")

  gateways = _gateways(engine)
  assert gateways.pop(account_a) == "MT5"
  assert list(gateways.values()) == ["CTRADER"]
  found = await SqlAlchemyTradeRepository().get_for_telegram_user(trade_id, OWNER_A)
  assert found is None  # it could be the CTRADER account's as well


async def test_the_filled_in_account_keeps_its_trades_without_a_gateway(engine):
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
