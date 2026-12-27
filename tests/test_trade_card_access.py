"""What happens to a live trade card once its reader may no longer see the trade.

The repositories run for real on the in-memory SQLite of
``test_trade_account_scope.py``: whether a chat keeps its card is decided by a
query, and a fake returning canned chat ids could not tell a user who only ran
``/unsubscribe`` from one who lost the account.
"""

from __future__ import annotations

import contextlib
import uuid

import pytest
from sqlalchemy import create_engine, delete, select, update
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from broker.db import repository as repo_mod
from broker.db.models import AccountBotLink, Trade, TradeNotification
from broker.db.repository import (
  SqlAlchemyTradeBroadcastRepository,
  SqlAlchemyTradeNotificationRepository,
)
from broker.helpers.trade_card import CARD_UNAVAILABLE_TEXT
from broker.schemas.core import BotPlatformTypeEnum
from broker.schemas.trade_schema import TradeStatusEnum
from broker.services.notification_service import EditOutcome
from broker.services.trade_card_service import TradeCardService
from tests.test_trade_account_scope import ACCOUNTS, FOREX, _add_account, _trade
from tests.test_trade_card import FakeCardNotifier, FakeSettingRepo, _deliver, _event


class _AsyncSession:
  """The ``AsyncSession`` methods the two repositories use, over a sync session."""

  def __init__(self, session: Session) -> None:
    self._session = session

  async def execute(self, statement):
    return self._session.execute(statement)

  async def get(self, model, key):
    return self._session.get(model, key)

  def add(self, row):
    self._session.add(row)


@pytest.fixture
def engine(monkeypatch):
  engine = create_engine("sqlite://", poolclass=StaticPool)
  Trade.__table__.create(engine)
  ACCOUNTS.create(engine)
  AccountBotLink.__table__.create(engine)
  TradeNotification.__table__.create(engine)

  @contextlib.asynccontextmanager
  async def get_session():
    with Session(engine) as session:
      yield _AsyncSession(session)
      session.commit()

  monkeypatch.setattr(repo_mod._session, "get_session", get_session)
  yield engine
  engine.dispose()


def _open_trade(gateway: str | None = "MT5") -> Trade:
  return _trade("ref-1", FOREX, gateway, account_id="555")


def _add_card(
  engine,
  trade: Trade,
  user_id: int,
  *,
  message_id: int | None = 42,
  status: TradeStatusEnum = TradeStatusEnum.OPENED,
) -> None:
  with Session(engine) as session:
    session.add(
      TradeNotification(
        id=uuid.uuid4(),
        trade_id=trade.id,
        platform=BotPlatformTypeEnum.TELEGRAM,
        chat_id=str(user_id),
        message_id=message_id,
        status=status,
      )
    )
    session.commit()


def _cards(engine) -> dict[str, TradeStatusEnum]:
  """The cards still followed: chat id to the status recorded for it."""
  with Session(engine) as session:
    rows = session.execute(select(TradeNotification)).scalars()
    return {row.chat_id: row.status for row in rows}


def _service(notifier, broadcasts=None) -> TradeCardService:
  return TradeCardService(
    broadcast_repository=broadcasts or SqlAlchemyTradeBroadcastRepository(),
    notification_repository=SqlAlchemyTradeNotificationRepository(),
    setting_repository=FakeSettingRepo(),
    notifier=notifier,
    retry_delays=(0, 0),
  )


async def _close(trade: Trade, notifier: FakeCardNotifier, broadcasts=None) -> None:
  """Deliver the TP2 that ends *trade*: no event follows it."""
  trade.status = TradeStatusEnum.CLOSED
  await _deliver(_service(notifier, broadcasts), _event("TP2"), trade)


async def _take_profit(trade: Trade, notifier: FakeCardNotifier) -> None:
  """Deliver the TP1 that moves *trade* on from the OPENED its cards show."""
  trade.status = TradeStatusEnum.PARTIALLY_CLOSED
  await _deliver(_service(notifier), _event("TP1"), trade)


async def test_a_card_for_another_owners_trade_is_withdrawn(engine):
  """User 1 was carded while a gateway-less account matched every gateway."""
  _add_account(engine, FOREX, None, account_id="555", linked=True, user_id=1)
  _add_account(engine, FOREX, "MT5", account_id="555", linked=True, user_id=2)
  trade = _open_trade()
  _add_card(engine, trade, 1, message_id=41)
  _add_card(engine, trade, 2, message_id=42)
  notifier = FakeCardNotifier()

  await _take_profit(trade, notifier)

  edits = {chat_id: rest for chat_id, *rest in notifier.edits}
  assert edits["1"] == ["41", CARD_UNAVAILABLE_TEXT, None]
  message_id, body, markup = edits["2"]
  assert message_id == "42" and "XAUUSD" in body and markup is not None
  assert notifier.sent == []
  assert _cards(engine) == {"2": TradeStatusEnum.PARTIALLY_CLOSED}


async def test_a_card_is_withdrawn_once_after_unlink(engine):
  _add_account(engine, FOREX, "MT5", account_id="555", linked=True, user_id=1)
  trade = _open_trade()
  _add_card(engine, trade, 1)
  with Session(engine) as session:
    session.execute(delete(AccountBotLink))
    session.commit()
  notifier = FakeCardNotifier()

  # An event that changes no status is enough, and only the first one edits.
  await _deliver(_service(notifier), _event("OPENED"), trade)
  await _take_profit(trade, notifier)

  assert notifier.edits == [("1", "42", CARD_UNAVAILABLE_TEXT, None)]
  assert notifier.sent == []
  assert _cards(engine) == {}


async def test_a_card_still_follows_the_trade_after_unsubscribe(engine):
  _add_account(engine, FOREX, "MT5", account_id="555", linked=True, user_id=1)
  trade = _open_trade()
  _add_card(engine, trade, 1)
  with Session(engine) as session:
    session.execute(update(AccountBotLink).values(trade_cards_enabled=False))
    session.commit()
  notifier = FakeCardNotifier()

  await _take_profit(trade, notifier)

  [(_, _, body, markup)] = notifier.edits
  assert "XAUUSD" in body and markup is not None
  assert _cards(engine) == {"1": TradeStatusEnum.PARTIALLY_CLOSED}


async def test_a_failed_access_lookup_leaves_every_card_alone(engine):
  """The link tables cannot be read, the cards can: nothing may be edited or
  forgotten, and the event after the outage refreshes the card."""
  _add_account(engine, FOREX, "MT5", account_id="555", linked=True, user_id=1)
  trade = _open_trade()
  _add_card(engine, trade, 1)
  notifier = FakeCardNotifier()
  with engine.begin() as connection:
    connection.exec_driver_sql("ALTER TABLE account_bot_links RENAME TO away")

  await _take_profit(trade, notifier)

  assert notifier.edits == [] and notifier.sent == []
  assert _cards(engine) == {"1": TradeStatusEnum.OPENED}

  with engine.begin() as connection:
    connection.exec_driver_sql("ALTER TABLE away RENAME TO account_bot_links")
  await _take_profit(trade, notifier)

  [(_, _, body, _)] = notifier.edits
  assert "XAUUSD" in body
  assert _cards(engine) == {"1": TradeStatusEnum.PARTIALLY_CLOSED}


@pytest.mark.parametrize(
  "outcome, still_followed", [(EditOutcome.FAILED, True), (EditOutcome.MISSING, False)]
)
async def test_a_withdrawal_telegram_did_not_take_is_retried_unless_the_card_is_gone(
  engine, outcome, still_followed
):
  _add_account(engine, FOREX, "MT5", account_id="555")
  trade = _open_trade()
  _add_card(engine, trade, 1)
  notifier = FakeCardNotifier(edit_outcome=outcome)

  await _take_profit(trade, notifier)

  assert ("1" in _cards(engine)) is still_followed


async def test_a_card_without_a_message_id_is_forgotten_not_reposted(engine):
  _add_account(engine, FOREX, "MT5", account_id="555")
  trade = _open_trade()
  _add_card(engine, trade, 1, message_id=None)
  notifier = FakeCardNotifier()

  await _take_profit(trade, notifier)

  assert notifier.edits == [] and notifier.sent == []
  assert _cards(engine) == {}


async def test_the_card_of_a_finished_trade_is_not_withdrawn(engine):
  """It is the record of the trade, and nothing more will be written to it."""
  _add_account(engine, FOREX, "MT5", account_id="555")
  trade = _open_trade()
  _add_card(engine, trade, 1, status=TradeStatusEnum.CLOSED)
  trade.status = TradeStatusEnum.CLOSED
  notifier = FakeCardNotifier()

  await _deliver(_service(notifier), _event("TP2"), trade)

  assert notifier.edits == [] and notifier.sent == []
  assert _cards(engine) == {"1": TradeStatusEnum.CLOSED}


class _FlakyAccess(SqlAlchemyTradeBroadcastRepository):
  """The real lookup, after *failures* answers of "could not tell"."""

  def __init__(self, failures: int) -> None:
    self.failures = failures

  async def list_users_with_access(self, *args, **kwargs):
    if self.failures:
      self.failures -= 1
      return None
    return await super().list_users_with_access(*args, **kwargs)


class _FlakyNotifier(FakeCardNotifier):
  """Telegram refuses the first *failures* edits."""

  def __init__(self, failures: int) -> None:
    super().__init__()
    self.failures = failures

  async def edit_message(self, *args, **kwargs):
    await super().edit_message(*args, **kwargs)
    if self.failures:
      self.failures -= 1
      return EditOutcome.FAILED
    return EditOutcome.OK


async def test_the_closing_event_survives_a_brief_failure_of_the_access_lookup(engine):
  """No event follows it, so leaving the card for the next one would strand it."""
  _add_account(engine, FOREX, "MT5", account_id="555", linked=True, user_id=1)
  trade = _open_trade()
  _add_card(engine, trade, 1)
  notifier = FakeCardNotifier()

  await _close(trade, notifier, _FlakyAccess(failures=2))

  [(_, _, body, markup)] = notifier.edits
  assert "CLOSED" in body and markup is None
  assert _cards(engine) == {"1": TradeStatusEnum.CLOSED}


async def test_a_card_that_lost_access_is_withdrawn_on_the_closing_event(engine):
  _add_account(engine, FOREX, "MT5", account_id="555")
  trade = _open_trade()
  _add_card(engine, trade, 1)
  notifier = _FlakyNotifier(failures=2)

  await _close(trade, notifier)

  assert notifier.edits == [("1", "42", CARD_UNAVAILABLE_TEXT, None)] * 3
  assert _cards(engine) == {}


async def test_a_refused_withdrawal_waits_for_the_next_event_while_the_trade_runs(
  engine,
):
  """The drain task serves every trade, so it only lingers when nothing else
  will come back to the card."""
  _add_account(engine, FOREX, "MT5", account_id="555")
  trade = _open_trade()
  _add_card(engine, trade, 1)
  notifier = _FlakyNotifier(failures=1)

  await _take_profit(trade, notifier)

  assert len(notifier.edits) == 1
  assert _cards(engine) == {"1": TradeStatusEnum.OPENED}


async def test_a_withdrawal_telegram_keeps_refusing_is_given_up(engine):
  _add_account(engine, FOREX, "MT5", account_id="555")
  trade = _open_trade()
  _add_card(engine, trade, 1)
  notifier = FakeCardNotifier(edit_outcome=EditOutcome.FAILED)

  await _close(trade, notifier)

  assert len(notifier.edits) == 3
  assert _cards(engine) == {"1": TradeStatusEnum.OPENED}
