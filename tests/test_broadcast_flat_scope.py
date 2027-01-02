"""Run the FLAT selector against real rows, including SQL NULL worker fields."""

import contextlib

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from broker.db.models import (
  BroadcastMessage,
  BroadcastMessageLog,
  BroadcastMessageWorker,
  BrokerSetting,
)
from broker.db.repository import SqlAlchemyBroadcastMessageRepository, _session
from broker.schemas.account_schema import MarketTypeEnum
from broker.schemas.core import BroadcastStatusEnum, SignalActionEnum
from broker.schemas.trade_schema import TradeStatusEnum

FOREX = MarketTypeEnum.FOREX
MT5 = (FOREX, "MT5", "1", TradeStatusEnum.OPENED)
CTRADER = (FOREX, "CTRADER", "1", TradeStatusEnum.OPENED)
PARTIAL = (FOREX, "CTRADER", "2", TradeStatusEnum.PARTIALLY_CLOSED)
BINANCE = (MarketTypeEnum.CRYPTO, "BINANCE", "1", TradeStatusEnum.OPENED)


@pytest.fixture
def session(monkeypatch):
  engine = create_engine("sqlite://")
  engine.dialect.type_compiler_instance.visit_JSONB = lambda *args, **kwargs: "JSON"
  for model in (
    BroadcastMessage,
    BroadcastMessageWorker,
    BroadcastMessageLog,
    BrokerSetting,
  ):
    model.__table__.create(engine)
  with Session(engine) as database:

    class AsyncSession:
      async def execute(self, statement):
        return database.execute(statement)

      def add(self, row):
        database.add(row)

      async def flush(self):
        database.flush()

    @contextlib.asynccontextmanager
    async def get_session():
      yield AsyncSession()

    monkeypatch.setattr(_session, "get_session", get_session)
    yield database
  engine.dispose()


def _cycle(session, symbol, *workers):
  cycle = BroadcastMessage(
    strategy="book",
    symbol=symbol,
    signal_uxid="AAAA000000000001",
    latest_action=SignalActionEnum.LONG,
  )
  session.add(cycle)
  session.flush()
  for market, gateway, account_id, status in workers:
    session.add(
      BroadcastMessageWorker(
        broadcast_message_id=cycle.id,
        worker_id=f"{market}-{gateway}-{account_id}",
        market=market,
        gateway=gateway,
        account_id=account_id,
        latest_status=status,
      )
    )
  return cycle


@pytest.mark.parametrize(
  ("scope", "expected"),
  [
    ({"gateway": "CTRADER"}, {"ctrader", "two-ctrader", "other-out"}),
    ({"market": FOREX, "gateway": "CTRADER"}, {"ctrader", "two-ctrader", "other-out"}),
    (
      {"market": FOREX},
      {"mt5", "ctrader", "two-ctrader", "both", "other-out", "unknown-gateway"},
    ),
    (
      {"market": FOREX, "gateway": "CTRADER", "account_id": "1"},
      {"ctrader", "other-out"},
    ),
    ({"market": MarketTypeEnum.CRYPTO}, {"binance"}),
    ({"gateway": "CTRADER", "symbol": "mt5"}, set()),
    ({"gateway": "CTRADER", "strategy": "different"}, set()),
    ({"symbol": "signal-only"}, {"signal-only"}),
  ],
)
async def test_scoped_flat_closes_only_cycles_taken_and_held_in_scope(
  session, scope, expected
):
  _cycle(session, "signal-only")
  _cycle(session, "mt5", MT5)
  _cycle(session, "ctrader", CTRADER)
  _cycle(session, "binance", BINANCE)
  _cycle(session, "two-ctrader", CTRADER, PARTIAL)
  _cycle(session, "both", MT5, PARTIAL)
  _cycle(session, "other-out", CTRADER, (*MT5[:3], TradeStatusEnum.CLOSED))
  _cycle(session, "rejected", (*CTRADER[:3], TradeStatusEnum.REJECTED))
  _cycle(
    session, "unknown-gateway", CTRADER, (FOREX, None, "3", TradeStatusEnum.OPENED)
  )
  _cycle(session, "unknown-market", CTRADER, (None, "MT5", "4", TradeStatusEnum.OPENED))
  _cycle(session, "cross-market", CTRADER, BINANCE)
  session.flush()

  repository = SqlAlchemyBroadcastMessageRepository()
  event = {"action": "FLAT", "source": "ADMIN"}
  closed = await repository.close_open_cycles(event=event, **scope)
  assert {cycle.symbol for cycle in closed} == expected
  assert await repository.close_open_cycles(event=event, **scope) == []
  for cycle in session.scalars(select(BroadcastMessage)):
    if cycle.symbol in expected:
      assert cycle.status == BroadcastStatusEnum.CLOSED
      assert cycle.events == [event]
    else:
      assert cycle.status == BroadcastStatusEnum.RUNNING
      assert cycle.events == []
  assert len(session.scalars(select(BroadcastMessageLog)).all()) == len(expected)


async def test_counts_only_open_signals_that_no_worker_took(session):
  _cycle(session, "signal-only")
  _cycle(session, "rejected", (*CTRADER[:3], TradeStatusEnum.REJECTED))
  _cycle(session, "mt5", MT5)
  _cycle(session, "worker-out", (*MT5[:3], TradeStatusEnum.CLOSED))
  _cycle(session, "closed").status = BroadcastStatusEnum.CLOSED
  session.flush()

  count = SqlAlchemyBroadcastMessageRepository().count_open_cycles_without_workers
  assert await count() == 2
  assert await count(symbol="signal-only") == 1
  assert await count(strategy="book", symbol="mt5") == 0
  assert await count(strategy="different") == 0
