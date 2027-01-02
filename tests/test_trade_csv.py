"""The trade export: the file itself, and the endpoint that hands it out."""

from __future__ import annotations

import csv
import io
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from broker.db.models import Account, Trade
from broker.helpers.trade_csv import export_filename, render_trades_csv
from broker.providers import get_account_repository, get_trade_repository
from broker.router import get_core_router
from broker.schemas.account_schema import MarketTypeEnum
from broker.schemas.core import SignalActionEnum
from broker.schemas.trade_schema import TradeResponse, TradeStatusEnum
from broker.security.ensure_api_key import ensure_api_key

OWNER = 4242


def _trade(**overrides) -> Trade:
  values = {
    "id": uuid.uuid4(),
    "account_id": "12345678",
    "market": MarketTypeEnum.FOREX,
    "gateway": "MT5",
    "account_leverage": 100,
    "account_balance_init": Decimal("10000.00000000"),
    "account_balance": Decimal("9880.50000000"),
    "ref_id": "987654321",
    "strategy": "gold",
    "strategy_code": "LONG|SIG-001",
    "symbol": "XAUUSD",
    "action": SignalActionEnum.LONG,
    "price": Decimal("2350.50000000"),
    "quantity": Decimal("0.00001000"),
    "is_running": False,
    "risk_percent": Decimal("1.0000"),
    "realized_pnl": Decimal("-119.50000000"),
    "exit_reason": "Stop loss",
    "status": TradeStatusEnum.CLOSED,
    "createdAt": datetime(2027, 1, 1, 8, 30, tzinfo=timezone.utc),
    "updatedAt": datetime(2027, 1, 1, 16, tzinfo=timezone(timedelta(hours=7))),
  }
  return Trade(**(values | overrides))


def _rows(content: bytes) -> list[dict[str, str]]:
  text = content.decode("utf-8-sig")
  return list(csv.DictReader(io.StringIO(text, newline="")))


def test_a_trade_is_written_in_full():
  (row,) = _rows(render_trades_csv([_trade()]))
  assert row["created_at_utc"] == "2027-01-01 08:30:00"
  assert row["updated_at_utc"] == "2027-01-01 09:00:00"
  assert (row["market"], row["action"], row["status"]) == ("FOREX", "LONG", "CLOSED")
  assert row["is_running"] == "false"
  # No trailing zeros, and no exponent.
  assert (row["price"], row["quantity"]) == ("2350.5", "0.00001")
  assert (row["account_balance_init"], row["account_leverage"]) == ("10000", "100")
  assert (row["realized_pnl"], row["exit_reason"]) == ("-119.5", "Stop loss")
  assert row["sl"] == row["comment"] == row["last_action"] == ""


def test_the_file_has_every_field_the_trades_endpoint_shows():
  (row,) = _rows(render_trades_csv([_trade()]))
  renamed = {"created_at_utc": "createdAt", "updated_at_utc": "updatedAt"}
  assert {renamed.get(name, name) for name in row} == set(TradeResponse.model_fields)


@pytest.mark.parametrize(
  "text",
  [
    '=HYPERLINK("http://evil.example","x")',
    "+1+1",
    "-1+1",
    "@SUM(A1)",
    "\t=1+1",
    "  =1+1",
    "\tharmless",
  ],
)
@pytest.mark.parametrize(
  "field",
  [
    "comment",
    "reject_reason",
    "exit_reason",
    "strategy",
    "strategy_code",
    "ref_id",
    "symbol",
  ],
)
def test_text_never_starts_a_formula(field, text):
  (row,) = _rows(render_trades_csv([_trade(**{field: text})]))
  assert row[field] == f"'{text}"


@pytest.mark.parametrize(
  "text", ["a=b", "TP1 -0.5", "'quoted'", "", 'Đóng lệnh, "TP"\nx']
)
def test_other_text_is_left_as_it_is(text):
  (row,) = _rows(render_trades_csv([_trade(comment=text)]))
  assert row["comment"] == text


@pytest.mark.parametrize(
  ("text", "stored"),
  [
    ("x;=1+1;y", "x;'=1+1;y"),
    ("x; \t+1", "x; \t'+1"),
    ("x\n@SUM(A1)", "x\n'@SUM(A1)"),
    ('x;"=1+1"', 'x;"\'=1+1"'),
    ("=1;-2", "'=1;'-2"),
    ("\r=1+1", "'\r'=1+1"),
    ("\n=1+1", "'\n'=1+1"),
  ],
)
def test_text_that_can_start_a_new_cell_never_starts_a_formula(text, stored):
  (row,) = _rows(render_trades_csv([_trade(comment=text)]))
  assert row["comment"] == stored


def test_a_negative_number_stays_a_number():
  content = render_trades_csv([_trade(account_balance=Decimal("-12.50000000"))])
  (row,) = _rows(content)
  assert row["account_balance"] == "-12.5"
  assert b",-12.5," in content


def test_the_file_is_utf8_and_says_so():
  content = render_trades_csv([_trade(comment="Đóng lệnh")])
  assert content.startswith(b"\xef\xbb\xbf")
  assert "Đóng lệnh".encode() in content


@pytest.mark.parametrize(
  "account_id, gateway, expected",
  [
    ("12345678", "MT5", "trades_FOREX_MT5_12345678.csv"),
    ("12345678", None, "trades_FOREX_12345678.csv"),
    ('a"\r\nX-Evil: 1/../é', "MT5", "trades_FOREX_MT5_a---X-Evil--1-----.csv"),
  ],
)
def test_the_file_name_is_safe_in_a_header(account_id, gateway, expected):
  account = Account(account_id=account_id, market=MarketTypeEnum.FOREX, gateway=gateway)
  assert export_filename(account) == expected


# ── the endpoint ────────────────────────────────────────────────────


class Trades:
  def __init__(self, trades):
    self.trades = trades
    self.scopes: list[tuple] = []

  async def list_all_by_account(self, account_id, *, market, gateway, telegram_user_id):
    self.scopes.append((account_id, market, gateway, telegram_user_id))
    if isinstance(self.trades, Exception):
      raise self.trades
    return self.trades


def _export(trades, user_id=OWNER):
  repo = Trades(trades)
  account = Account(
    id=uuid.uuid4(),
    account_id="12345678",
    market=MarketTypeEnum.FOREX,
    gateway="MT5",
  )

  class Accounts:
    async def get_active_account(self, telegram_user_id, platform=None):
      return account if telegram_user_id == OWNER else None

  app = FastAPI()
  app.include_router(get_core_router())
  app.dependency_overrides[get_account_repository] = Accounts
  app.dependency_overrides[get_trade_repository] = lambda: repo
  app.dependency_overrides[ensure_api_key] = lambda: None
  client = TestClient(app, raise_server_exceptions=False)
  return client.get(f"/v1/telegram/{user_id}/trades/export"), repo


def test_the_export_is_a_named_file_of_all_trades():
  # More than the 100 rows a page of GET …/trades may have.
  response, repo = _export([_trade(ref_id=str(n)) for n in range(250)])
  assert response.status_code == 200
  assert response.headers["content-type"] == "text/csv; charset=utf-8"
  assert response.headers["content-disposition"] == (
    'attachment; filename="trades_FOREX_MT5_12345678.csv"'
  )
  assert response.headers["x-trade-count"] == "250"
  assert [row["ref_id"] for row in _rows(response.content)] == [
    str(n) for n in range(250)
  ]
  assert repo.scopes == [("12345678", MarketTypeEnum.FOREX, "MT5", OWNER)]


def test_no_trades_is_a_file_with_a_count_of_zero():
  response, _ = _export([])
  assert response.status_code == 200
  assert response.headers["x-trade-count"] == "0"
  assert _rows(response.content) == []


def test_a_database_error_does_not_look_like_no_trades():
  response, _ = _export(ConnectionError("database unavailable"))
  assert response.status_code == 503
  assert "x-trade-count" not in response.headers


def test_an_unlinked_user_gets_no_file():
  response, repo = _export([_trade()], user_id=1)
  assert response.status_code == 404
  assert repo.scopes == []
