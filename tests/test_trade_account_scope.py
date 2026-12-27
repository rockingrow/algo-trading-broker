"""Whose trades a linked Telegram user is shown when an account id is shared.

``accounts`` is unique on (market, gateway, account_id), so one ``account_id``
may belong to several owners. The queries run for real here, on an in-memory
SQLite holding just the tables they read: a fake session returning canned rows
could not tell a scoped query from an unscoped one.
"""

from __future__ import annotations

import contextlib
import uuid
from datetime import datetime, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import Column, Engine, MetaData, Table, create_engine
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from broker.db import repository as repo_mod
from broker.db.models import Account, AccountBotLink, Trade
from broker.db.repository import SqlAlchemyTradeRepository
from broker.providers import get_account_repository, get_trade_repository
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
) -> None:
  account_uuid = uuid.uuid4()
  with Session(engine) as session:
    session.execute(
      ACCOUNTS.insert().values(
        id=account_uuid, account_id=account_id, market=market, gateway=gateway
      )
    )
    if linked:
      session.add(
        AccountBotLink(
          account_id=account_uuid,
          platform=BotPlatformTypeEnum.TELEGRAM,
          platform_user_id="777",
        )
      )
    session.commit()


@pytest.fixture
def engine():
  """One ``account_id`` used on three market/gateway pairs, plus a trade with no
  gateway and another account's trade."""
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
  # A legacy account with no gateway on file: any gateway, its own market only.
  pytest.param(
    FOREX,
    None,
    {"mt5-open", "mt5-closed", "ctrader-open", "forex-no-gateway"},
    {"mt5-open", "ctrader-open", "forex-no-gateway"},
    id="null-gateway",
  ),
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
  trades_repo, market, gateway, all_refs, open_refs
):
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
