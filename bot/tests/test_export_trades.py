"""Tests for /exporttrades: the file that is sent, and the two ways there is none."""

from __future__ import annotations

from typing import Any, Optional

import httpx
import pytest

from app.handlers.trades import cmd_export_trades
from app.services.broker_client import BrokerClientUser, TradesFile

CONTENT = b'\xef\xbb\xbf"created_at_utc"\r\n"2027-01-01 08:30:00"\r\n'


class FakeMessage:
  def __init__(self) -> None:
    self.texts: list[str] = []
    self.documents: list[tuple[Any, str]] = []
    self.from_user = type("U", (), {"id": 777})()

  async def answer(self, text: str, **_: Any) -> None:
    self.texts.append(text)

  async def answer_document(self, document: Any, caption: str) -> None:
    self.documents.append((document, caption))


class FakeBroker:
  def __init__(self, export: Optional[TradesFile]) -> None:
    self._export = export

  async def export_trades(self, telegram_user_id: int) -> Optional[TradesFile]:
    assert telegram_user_id == 777
    return self._export


@pytest.mark.parametrize("count, label", [(1, "1 trade<"), (1250, "1,250 trades<")])
async def test_the_file_is_sent_as_the_broker_made_it(count, label):
  message = FakeMessage()
  export = TradesFile("trades_FOREX_MT5_12345678.csv", CONTENT, count)
  await cmd_export_trades(message, FakeBroker(export))
  ((document, caption),) = message.documents
  assert document.filename == "trades_FOREX_MT5_12345678.csv"
  assert document.data == CONTENT
  assert label in caption
  assert "decimal point" in caption and len(caption) <= 1024
  assert message.texts == []


async def test_no_trades_is_said_instead_of_sending_an_empty_file():
  message = FakeMessage()
  await cmd_export_trades(message, FakeBroker(TradesFile("trades.csv", CONTENT, 0)))
  assert message.documents == []
  assert "No trades yet" in message.texts[0]


async def test_a_failed_export_does_not_read_as_no_trades():
  message = FakeMessage()
  await cmd_export_trades(message, FakeBroker(None))
  assert message.documents == []
  assert "Failed to export" in message.texts[0]


def _client(response: httpx.Response, seen: Optional[list[str]] = None):
  def handler(request: httpx.Request) -> httpx.Response:
    if seen is not None:
      seen.append(f"{request.method} {request.url.path}")
    return response

  return BrokerClientUser(
    base_url="http://broker:80",
    api_key="secret-key",
    transport=httpx.MockTransport(handler),
  )


async def test_the_client_reads_the_name_and_the_count():
  seen: list[str] = []
  response = httpx.Response(
    200,
    content=CONTENT,
    headers={
      "Content-Disposition": 'attachment; filename="trades_FOREX_MT5_1.csv"',
      "X-Trade-Count": "1",
    },
  )
  client = _client(response, seen)
  assert await client.export_trades(7) == TradesFile(
    "trades_FOREX_MT5_1.csv", CONTENT, 1
  )
  assert seen == ["GET /v1/telegram/7/trades/export"]
  await client.aclose()


@pytest.mark.parametrize("status", [404, 422, 503])
async def test_the_client_has_no_file_after_an_error(status):
  client = _client(httpx.Response(status, json={"detail": "x"}))
  assert await client.export_trades(7) is None
  await client.aclose()
