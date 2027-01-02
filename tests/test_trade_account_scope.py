"""Whose trades a linked Telegram user is shown, may close and gets cards for
when an account id is shared.

``accounts`` is unique on (market, gateway, account_id), so one ``account_id``
may belong to several owners. The queries run for real here, on an in-memory
SQLite holding just the tables they read: a fake session returning canned rows
could not tell a scoped query from an unscoped one.
"""

from __future__ import annotations

import contextlib
import csv
import io
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import Column, Engine, MetaData, Table, create_engine, select
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from broker.db import repository as repo_mod
from broker.db.models import Account, AccountBotLink, Trade
from broker.db.repository import (
  SqlAlchemyTradeBroadcastRepository,
  SqlAlchemyTradeRepository,
)
from broker.providers import (
  get_account_repository,
  get_publisher,
  get_signal_broadcaster,
  get_trade_repository,
)
from broker.router import get_core_router
from broker.schemas.account_schema import MarketTypeEnum
from broker.schemas.core import BotPlatformTypeEnum, SignalActionEnum
from broker.schemas.trade_schema import TradeStatusEnum
from broker.security.ensure_api_key import ensure_api_key

SHARED_ID = "100234"
TELEGRAM_USER_ID = 4242
FOREX = MarketTypeEnum.FOREX
CRYPTO = MarketTypeEnum.CRYPTO

# The columns the queries read. The real table cannot be created on SQLite: its
# ``settings`` column is JSONB.
ACCOUNTS = Table(
  "accounts",
  MetaData(),
  *(
    Column(name, Account.__table__.c[name].type)
    for name in ("id", "account_id", "market", "gateway")
  ),
)


def _trade(
  ref_id: str,
  market: MarketTypeEnum | None,
  gateway: str | None,
  *,
  account_id: str = SHARED_ID,
  is_running: bool = True,
) -> Trade:
  now = datetime(2026, 1, 1, tzinfo=timezone.utc)
  return Trade(
    id=uuid.uuid4(),
    account_id=account_id,
    market=market,
    gateway=gateway,
    ref_id=ref_id,
    strategy="strat",
    strategy_code="1",
    symbol="XAUUSD",
    action=SignalActionEnum.LONG,
    price=100.0,
    quantity=1.0,
    is_running=is_running,
    risk_percent=1.0,
    status=TradeStatusEnum.OPENED if is_running else TradeStatusEnum.CLOSED,
    createdAt=now,
    updatedAt=now,
  )


class _AsyncSession:
  """The one ``AsyncSession`` method these reads use, over a sync session (no
  async SQLite driver is installed)."""

  def __init__(self, session: Session) -> None:
    self._session = session

  async def execute(self, statement):
    return self._session.execute(statement)


def _add_account(
  engine: Engine,
  market: MarketTypeEnum,
  gateway: str | None,
  *,
  account_id: str = SHARED_ID,
  linked: bool = False,
  user_id: int = 777,
) -> uuid.UUID:
  account_uuid = uuid.uuid4()
  with Session(engine) as session:
    session.execute(
      ACCOUNTS.insert().values(
        id=account_uuid, account_id=account_id, market=market, gateway=gateway
      )
    )
    session.commit()
  if linked:
    _link(engine, account_uuid, user_id=user_id)
  return account_uuid


def _link(engine: Engine, account_uuid: uuid.UUID, *, user_id: int) -> None:
  with Session(engine) as session:
    session.add(
      AccountBotLink(
        account_id=account_uuid,
        platform=BotPlatformTypeEnum.TELEGRAM,
        platform_user_id=str(user_id),
        trade_cards_enabled=True,
      )
    )
    session.commit()


async def _refs_shown_to(
  trades_repo: SqlAlchemyTradeRepository, user_id: int, gateway: str | None
) -> list[str]:
  """What ``/trades`` lists for *user_id* on their FOREX account ``555``, after
  checking that the total and the open positions agree with it."""
  scope = {"market": FOREX, "gateway": gateway, "telegram_user_id": user_id}
  listed = await trades_repo.list_by_account("555", limit=50, offset=0, **scope)
  running = await trades_repo.list_open_by_account("555", **scope)
  assert [trade.id for trade in running] == [trade.id for trade in listed]
  assert await trades_repo.count_by_account("555", **scope) == len(listed)
  exported = await trades_repo.list_all_by_account("555", **scope)
  assert {trade.id for trade in exported} == {trade.id for trade in listed}
  return [trade.ref_id for trade in listed]


def _add_trade(
  engine: Engine, market: MarketTypeEnum, gateway: str | None
) -> uuid.UUID:
  """Store one running trade of account ``555`` and return its id."""
  trade = _trade("shared", market, gateway, account_id="555")
  trade_id = trade.id
  with Session(engine) as session:
    session.add(trade)
    session.commit()
  return trade_id


@pytest.fixture
def engine():
  """One ``account_id`` used on three market/gateway pairs and on an account with
  no gateway, plus a trade with no gateway and another account's trade."""
  # One shared connection: the endpoint tests query from TestClient's thread.
  engine = create_engine(
    "sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False}
  )
  Trade.__table__.create(engine)
  ACCOUNTS.create(engine)
  AccountBotLink.__table__.create(engine)
  _add_account(engine, FOREX, "MT5")
  _add_account(engine, FOREX, "CTRADER")
  _add_account(engine, CRYPTO, "BINANCE")
  _add_account(engine, FOREX, None, linked=True)
  with Session(engine) as session:
    session.add_all(
      [
        _trade("mt5-open", FOREX, "MT5"),
        _trade("mt5-closed", FOREX, "MT5", is_running=False),
        _trade("ctrader-open", FOREX, "CTRADER"),
        _trade("forex-no-gateway", FOREX, None),
        _trade("binance-open", CRYPTO, "BINANCE"),
        _trade("binance-closed", CRYPTO, "BINANCE", is_running=False),
        _trade("other-account", FOREX, "MT5", account_id="999"),
      ]
    )
    session.commit()
  yield engine
  engine.dispose()


@pytest.fixture
def trades_repo(monkeypatch, engine) -> SqlAlchemyTradeRepository:
  @contextlib.asynccontextmanager
  async def get_session():
    with Session(engine) as session:
      yield _AsyncSession(session)

  monkeypatch.setattr(repo_mod._session, "get_session", get_session)
  return SqlAlchemyTradeRepository()


# What the owner of each account may see: (market, gateway, all refs, open refs).
OWNERS = [
  pytest.param(FOREX, "MT5", {"mt5-open", "mt5-closed"}, {"mt5-open"}, id="mt5"),
  pytest.param(FOREX, "CTRADER", {"ctrader-open"}, {"ctrader-open"}, id="same-market"),
  pytest.param(
    CRYPTO,
    "BINANCE",
    {"binance-open", "binance-closed"},
    {"binance-open"},
    id="other-market",
  ),
  # A legacy account with no gateway on file: every trade here could belong to one
  # of the accounts above, so it gets none of them.
  pytest.param(FOREX, None, set(), set(), id="null-gateway"),
  pytest.param(CRYPTO, "BYBIT", set(), set(), id="no-trades-of-its-own"),
]


@pytest.mark.parametrize("market, gateway, all_refs, open_refs", OWNERS)
async def test_repository_reads_one_account(
  trades_repo, market, gateway, all_refs, open_refs
):
  scope = {"market": market, "gateway": gateway}
  listed = await trades_repo.list_by_account(SHARED_ID, limit=50, offset=0, **scope)
  running = await trades_repo.list_open_by_account(SHARED_ID, **scope)

  assert {trade.ref_id for trade in listed} == all_refs
  assert await trades_repo.count_by_account(SHARED_ID, **scope) == len(all_refs)
  assert {trade.ref_id for trade in running} == open_refs


@pytest.mark.parametrize("market, gateway, all_refs, open_refs", OWNERS)
def test_telegram_endpoints_show_only_the_linked_account(
  engine, trades_repo, market, gateway, all_refs, open_refs
):
  with Session(engine) as session:
    account_uuid = session.scalar(
      select(ACCOUNTS.c.id).where(
        ACCOUNTS.c.market == market, ACCOUNTS.c.gateway == gateway
      )
    )
  if account_uuid is not None:
    _link(engine, account_uuid, user_id=TELEGRAM_USER_ID)
  account = Account(
    id=uuid.uuid4(), account_id=SHARED_ID, market=market, gateway=gateway
  )

  class LinkedAccountRepo:
    async def get_active_account(self, telegram_user_id, platform=None):
      return account

  client = _client(trades_repo, LinkedAccountRepo())
  trades = client.get(f"/v1/telegram/{TELEGRAM_USER_ID}/trades")
  positions = client.get(f"/v1/telegram/{TELEGRAM_USER_ID}/positions")

  assert trades.status_code == positions.status_code == 200
  assert {trade["ref_id"] for trade in trades.json()["data"]} == all_refs
  assert trades.json()["page"]["total"] == len(all_refs)
  assert {trade["ref_id"] for trade in positions.json()["data"]} == open_refs
  assert positions.json()["count"] == len(open_refs)

  export = client.get(f"/v1/telegram/{TELEGRAM_USER_ID}/trades/export")
  assert export.headers["x-trade-count"] == str(len(all_refs))
  rows = csv.DictReader(io.StringIO(export.content.decode("utf-8-sig"), newline=""))
  assert {row["ref_id"] for row in rows} == all_refs


async def test_the_export_is_complete_and_oldest_first(engine, trades_repo):
  start = datetime(2026, 1, 1, tzinfo=timezone.utc)
  _add_account(engine, FOREX, "MT5", account_id="777")
  with Session(engine) as session:
    for day in reversed(range(150)):
      trade = _trade(f"{day}", FOREX, "MT5", account_id="777")
      trade.createdAt = start + timedelta(days=day)
      session.add(trade)
    session.commit()

  exported = await trades_repo.list_all_by_account(
    "777", market=FOREX, gateway="MT5", telegram_user_id=None
  )
  assert [trade.ref_id for trade in exported] == [str(day) for day in range(150)]


async def test_an_export_that_cannot_be_read_raises(monkeypatch):
  """``list_by_account`` answers ``[]`` here, which would read as "no trades"."""

  @contextlib.asynccontextmanager
  async def get_session():
    raise ConnectionError("database unavailable")
    yield

  monkeypatch.setattr(repo_mod._session, "get_session", get_session)
  with pytest.raises(ConnectionError):
    await SqlAlchemyTradeRepository().list_all_by_account(
      SHARED_ID, market=FOREX, gateway="MT5", telegram_user_id=None
    )


@pytest.mark.parametrize(
  "others, shown",
  [
    pytest.param([], True, id="only-account"),
    pytest.param([(CRYPTO, "BINANCE", True)], True, id="other-market"),
    pytest.param([(FOREX, None, False)], True, id="unlinked-leftover-row"),
    pytest.param([(FOREX, None, True)], False, id="linked-without-gateway"),
    pytest.param([(FOREX, "CTRADER", False)], False, id="other-gateway"),
  ],
)
async def test_a_trade_without_gateway_is_shown_only_when_nobody_else_can_own_it(
  engine, trades_repo, others, shown
):
  _add_account(engine, FOREX, "MT5", account_id="555", linked=True)
  for market, gateway, linked in others:
    _add_account(engine, market, gateway, account_id="555", linked=linked)
  with Session(engine) as session:
    session.add(_trade("no-gateway", FOREX, None, account_id="555"))
    session.commit()

  scope = {"market": FOREX, "gateway": "MT5"}
  expected = ["no-gateway"] if shown else []
  listed = await trades_repo.list_by_account("555", limit=50, offset=0, **scope)
  running = await trades_repo.list_open_by_account("555", **scope)

  assert [trade.ref_id for trade in listed] == expected
  assert [trade.ref_id for trade in running] == expected
  assert await trades_repo.count_by_account("555", **scope) == len(expected)


# A legacy account without a gateway, the other accounts sharing its id and market
# as (market, gateway, linked), and one trade's gateway: may its owner have it?
LEGACY_OWNER_CASES = [
  pytest.param([], "CTRADER", True, id="only-account"),
  pytest.param([], None, True, id="only-account-no-gateway-trade"),
  pytest.param([(FOREX, "CTRADER", True)], "CTRADER", False, id="on-its-gateway"),
  pytest.param([(FOREX, "CTRADER", False)], "CTRADER", False, id="nobody-linked-yet"),
  pytest.param([(FOREX, "MT5", True)], "CTRADER", True, id="on-another-gateway"),
  pytest.param([(FOREX, "MT5", True)], None, False, id="no-gateway-trade"),
  pytest.param([(CRYPTO, "CTRADER", True)], "CTRADER", True, id="other-market"),
  pytest.param([(FOREX, None, True)], "CTRADER", False, id="two-legacy-owners"),
  pytest.param([(FOREX, None, False)], "CTRADER", True, id="unlinked-leftover-row"),
]


@pytest.mark.parametrize("others, trade_gateway, owned", LEGACY_OWNER_CASES)
async def test_an_account_without_gateway_gets_only_trades_nobody_else_can_own(
  engine, trades_repo, others, trade_gateway, owned
):
  """The lists, the lookup behind a card's buttons and the card itself agree."""
  _add_account(
    engine, FOREX, None, account_id="555", linked=True, user_id=TELEGRAM_USER_ID
  )
  for market, gateway, linked in others:
    _add_account(engine, market, gateway, account_id="555", linked=linked)
  trade_id = _add_trade(engine, FOREX, trade_gateway)

  scope = {"market": FOREX, "gateway": None}
  listed = await trades_repo.list_by_account("555", limit=50, offset=0, **scope)
  running = await trades_repo.list_open_by_account("555", **scope)
  found = await trades_repo.get_for_telegram_user(trade_id, TELEGRAM_USER_ID)
  targets = await SqlAlchemyTradeBroadcastRepository().list_broadcast_targets(
    "555", FOREX, trade_gateway
  )

  expected = [trade_id] if owned else []
  assert [trade.id for trade in listed] == expected
  assert [trade.id for trade in running] == expected
  assert await trades_repo.count_by_account("555", **scope) == len(expected)
  assert (found is not None) is owned
  assert (str(TELEGRAM_USER_ID) in targets) is owned


async def test_the_account_on_the_trades_gateway_keeps_it(engine, trades_repo):
  """A legacy account with the same id takes nothing away from the real owner."""
  _add_account(engine, FOREX, None, account_id="555", linked=True, user_id=1)
  _add_account(engine, FOREX, "CTRADER", account_id="555", linked=True, user_id=2)
  trade_id = _add_trade(engine, FOREX, "CTRADER")

  assert await trades_repo.get_for_telegram_user(trade_id, 1) is None
  assert (await trades_repo.get_for_telegram_user(trade_id, 2)).id == trade_id
  targets = await SqlAlchemyTradeBroadcastRepository().list_broadcast_targets(
    "555", FOREX, "CTRADER"
  )
  assert targets == ["2"]


async def test_a_trade_without_gateway_is_carded_to_no_one_when_two_can_own_it(
  engine, trades_repo
):
  _add_account(engine, FOREX, "MT5", account_id="555", linked=True, user_id=1)
  _add_account(engine, FOREX, "CTRADER", account_id="555", linked=True, user_id=2)
  trade_id = _add_trade(engine, FOREX, None)

  assert await trades_repo.get_for_telegram_user(trade_id, 1) is None
  assert await trades_repo.get_for_telegram_user(trade_id, 2) is None
  targets = await SqlAlchemyTradeBroadcastRepository().list_broadcast_targets(
    "555", FOREX, None
  )
  assert targets == []


# Two accounts with one id and market, both linked to the same user, and one trade's
# gateway: under which of the two is that user shown the trade?
SAME_USER_CASES = [
  pytest.param(["MT5", "CTRADER"], None, ["MT5", "CTRADER"], id="no-gateway-trade"),
  pytest.param([None, "MT5"], None, [None, "MT5"], id="legacy-no-gateway-trade"),
  pytest.param([None, "MT5"], "MT5", ["MT5"], id="exact-gateway-wins"),
  pytest.param([None, None], "MT5", [None, None], id="two-legacy-accounts"),
]


@pytest.mark.parametrize("gateways, trade_gateway, listed_under", SAME_USER_CASES)
async def test_accounts_of_one_user_do_not_hide_a_trade_from_that_user(
  engine, trades_repo, gateways, trade_gateway, listed_under
):
  for gateway in gateways:
    _add_account(
      engine, FOREX, gateway, account_id="555", linked=True, user_id=TELEGRAM_USER_ID
    )
  trade_id = _add_trade(engine, FOREX, trade_gateway)

  for gateway in gateways:
    refs = await _refs_shown_to(trades_repo, TELEGRAM_USER_ID, gateway)
    assert refs == (["shared"] if gateway in listed_under else [])
  assert await trades_repo.get_for_telegram_user(trade_id, TELEGRAM_USER_ID)
  targets = await SqlAlchemyTradeBroadcastRepository().list_broadcast_targets(
    "555", FOREX, trade_gateway
  )
  assert targets == [str(TELEGRAM_USER_ID)]


async def test_holding_both_accounts_opens_nothing_to_the_user_of_only_one(
  engine, trades_repo
):
  """User 1 holds both accounts. User 2 shares only the MT5 one, and the trade may
  be the other account's."""
  mt5 = _add_account(engine, FOREX, "MT5", account_id="555", linked=True, user_id=1)
  _add_account(engine, FOREX, "CTRADER", account_id="555", linked=True, user_id=1)
  _link(engine, mt5, user_id=2)
  trade_id = _add_trade(engine, FOREX, None)

  assert await _refs_shown_to(trades_repo, 1, "MT5") == ["shared"]
  assert await _refs_shown_to(trades_repo, 2, "MT5") == []
  assert await trades_repo.get_for_telegram_user(trade_id, 1)
  assert await trades_repo.get_for_telegram_user(trade_id, 2) is None
  targets = await SqlAlchemyTradeBroadcastRepository().list_broadcast_targets(
    "555", FOREX, None
  )
  assert targets == ["1"]


@pytest.mark.parametrize("trade_gateway", ["CTRADER", None])
async def test_two_users_with_legacy_accounts_are_not_shown_each_others_trades(
  engine, trades_repo, trade_gateway
):
  """Same id, same market, no gateway: nothing but the link tells the two accounts
  apart, so each user must be judged on their own row."""
  _add_account(engine, FOREX, None, account_id="555", linked=True, user_id=1)
  _add_account(engine, FOREX, None, account_id="555", linked=True, user_id=2)
  trade_id = _add_trade(engine, FOREX, trade_gateway)

  for user_id in (1, 2):
    assert await _refs_shown_to(trades_repo, user_id, None) == []
    assert await trades_repo.get_for_telegram_user(trade_id, user_id) is None
  targets = await SqlAlchemyTradeBroadcastRepository().list_broadcast_targets(
    "555", FOREX, trade_gateway
  )
  assert targets == []


async def test_an_account_the_user_is_not_linked_to_shows_them_nothing(
  engine, trades_repo
):
  _add_account(engine, FOREX, "MT5", account_id="555", linked=True, user_id=2)
  _add_trade(engine, FOREX, "MT5")

  assert await _refs_shown_to(trades_repo, 2, "MT5") == ["shared"]
  assert await _refs_shown_to(trades_repo, 1, "MT5") == []


async def test_a_third_account_of_somebody_else_still_hides_the_trade(
  engine, trades_repo
):
  _add_account(engine, FOREX, "MT5", account_id="555", linked=True, user_id=1)
  _add_account(engine, FOREX, "CTRADER", account_id="555", linked=True, user_id=1)
  _add_account(engine, FOREX, None, account_id="555", linked=True, user_id=2)
  trade_id = _add_trade(engine, FOREX, None)

  assert await _refs_shown_to(trades_repo, 1, "MT5") == []
  assert await trades_repo.get_for_telegram_user(trade_id, 1) is None


def test_the_list_endpoints_pass_on_who_is_asking(engine, trades_repo):
  for gateway in ("MT5", "CTRADER"):
    _add_account(
      engine, FOREX, gateway, account_id="555", linked=True, user_id=TELEGRAM_USER_ID
    )
  _add_trade(engine, FOREX, None)

  class LinkedAccountRepo:
    async def get_active_account(self, telegram_user_id, platform=None):
      return Account(id=uuid.uuid4(), account_id="555", market=FOREX, gateway="MT5")

  client = _client(trades_repo, LinkedAccountRepo())
  mine = f"/v1/telegram/{TELEGRAM_USER_ID}"
  assert client.get(f"{mine}/trades").json()["page"]["total"] == 1
  assert len(client.get(f"{mine}/trades").json()["data"]) == 1
  assert client.get(f"{mine}/positions").json()["count"] == 1
  assert client.get("/v1/telegram/1/trades").json()["page"]["total"] == 0


@pytest.mark.parametrize("other_owner, status_code", [(True, 404), (False, 200)])
def test_exit_is_refused_on_a_trade_another_account_can_own(
  engine, trades_repo, other_owner, status_code
):
  _add_account(
    engine, FOREX, None, account_id="555", linked=True, user_id=TELEGRAM_USER_ID
  )
  if other_owner:
    _add_account(engine, FOREX, "CTRADER", account_id="555", linked=True)
  trade_id = _add_trade(engine, FOREX, "CTRADER")
  publisher, broadcaster = AsyncMock(), AsyncMock()
  client = _client(trades_repo, None)
  client.app.dependency_overrides[get_publisher] = lambda: publisher
  client.app.dependency_overrides[get_signal_broadcaster] = lambda: broadcaster

  url = f"/v1/telegram/{TELEGRAM_USER_ID}/trades/{trade_id}"
  assert client.get(url).status_code == status_code
  assert client.post(f"{url}/exit").status_code == status_code

  if other_owner:
    assert publisher.mock_calls == broadcaster.mock_calls == []
  else:
    publisher.publish_admin_signal.assert_awaited_once()
    assert publisher.publish_admin_signal.await_args.kwargs["gateway"] == "CTRADER"


def test_the_admin_endpoint_still_lists_every_account_with_the_id(trades_repo):
  response = _client(trades_repo, None).get(f"/v1/{SHARED_ID}/trades")

  assert response.status_code == 200
  assert response.json()["page"]["total"] == len(response.json()["data"]) == 6


def _client(trades_repo, account_repo) -> TestClient:
  app = FastAPI()
  app.include_router(get_core_router())
  app.dependency_overrides[get_trade_repository] = lambda: trades_repo
  app.dependency_overrides[get_account_repository] = lambda: account_repo
  app.dependency_overrides[ensure_api_key] = lambda: None
  return TestClient(app)
