"""Tests for /dailyreport and /resetpropstats: what the owner is told, and that
nothing is deleted without a confirmed tap for the account it was asked about."""

from __future__ import annotations

import copy
import itertools
import json
from typing import Any, Optional

import httpx
import pytest
from aiogram import Bot
from aiogram.exceptions import (
  AiogramError,
  ClientDecodeError,
  TelegramBadRequest,
  TelegramNetworkError,
  TelegramRetryAfter,
)
from aiogram.methods import EditMessageText
from aiogram.types import Chat, InaccessibleMessage

from app.handlers import get_routers, prop
from app.handlers.prop import (
  cb_reset_cancel,
  cb_reset_confirm,
  cmd_daily_report,
  cmd_reset_prop_stats,
)
from app.middlewares.auth import AuthMiddleware
from app.presenters.messages import UserMessages
from app.services.broker_client import BrokerClientUser, PropAnswer

ACCOUNT = {
  "id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "account_id": "12345678",
  "market": "FOREX",
  "gateway": "MT5",
}
OTHER = {**ACCOUNT, "id": "b5dc0374-9639-4861-acf4-2d239aa5c1b4", "account_id": "999"}
REPORT = {
  "account_id": "12345678",
  "market": "FOREX",
  "gateway": "MT5",
  "generated_at": "2027-01-01T10:00:00Z",
  "currency": "USD",
  "total": {
    "capital": 10000.0,
    "balance": 1000.0,
    "real_balance": 9880.0,
    "trades": 1200,
    "profit": 300.0,
    "loss": 420.0,
    "max_loss": 1000.0,
    "remaining_max_loss": 880.0,
  },
  "daily": {
    "day": "2027-01-01",
    "balance": -120.0,
    "trades": 3,
    "profit": 40.0,
    "loss": 160.0,
    "max_daily_loss": 300.0,
    "remaining_daily_loss": 180.0,
    "remaining_daily_equity": 150.0,
  },
  "unpriced_exits": 0,
}
DELETED = {
  "account_id": "12345678",
  "market": "FOREX",
  "gateway": "MT5",
  "deleted_rows": 7,
}

# Every code of the broker's PropErrorEnum, plus the client's own.
CODES = [
  "PROP_DISABLED",
  "WRONG_ACCOUNT",
  "INVALID_REQUEST",
  "UNAVAILABLE",
  "NO_WORKER",
  "WORKER_OFFLINE",
  "BROKER_DISCONNECTED",
  "ACCOUNT_SWITCHED",
  "WORKER_TIMEOUT",
  "INVALID_REPLY",
  "BROKER_UNREACHABLE",
  "BROKER_REFUSED",
  "NO_ANSWER",
]
UNSURE = {"WORKER_TIMEOUT", "INVALID_REPLY", "NO_ANSWER", "UNAVAILABLE"}

_message_ids = itertools.count(1)


class FakeMessage:
  def __init__(self) -> None:
    self.texts: list[str] = []
    self.markups: list[Any] = []
    self.from_user = type("U", (), {"id": 777})()
    self.chat = type("C", (), {"id": 777})()
    self.message_id = next(_message_ids)

  async def answer(self, text: str, reply_markup: Any = None) -> None:
    self.texts.append(text)
    self.markups.append(reply_markup)

  async def edit_text(self, text: str, reply_markup: Any = None, **_: Any) -> None:
    await self.answer(text, reply_markup)


class FakeCall:
  def __init__(self, data: str, message: Optional[FakeMessage] = None) -> None:
    self.data = data
    self.message = message or FakeMessage()
    self.from_user = self.message.from_user
    self.answered = 0

  async def answer(self, text: Optional[str] = None, show_alert: bool = False) -> None:
    self.answered += 1


class FakeBroker:
  def __init__(self, answer: PropAnswer, message: Optional[FakeMessage] = None):
    self._answer = answer
    self._message = message
    self.resets: list[tuple[int, str]] = []
    self.markup_when_asked: Any = "not asked"

  async def get_prop_stats(self, telegram_user_id: int) -> PropAnswer:
    return self._answer

  async def reset_prop_stats(self, telegram_user_id: int, account_uuid: str):
    self.resets.append((telegram_user_id, account_uuid))
    if self._message is not None:
      self.markup_when_asked = self._message.markups[-1]
    return self._answer


class FakeBrokerAdmin:
  async def get_notification_timezone(self):
    return {"value": "7"}


async def _report(answer: PropAnswer) -> str:
  message = FakeMessage()
  await cmd_daily_report(message, FakeBroker(answer), FakeBrokerAdmin())
  (text,) = message.texts
  return text


async def _question(account: dict[str, Any] = ACCOUNT):
  """The confirm step; returns its message and the two buttons."""
  message = FakeMessage()
  await cmd_reset_prop_stats(message, account)
  (row,) = message.markups[0].inline_keyboard
  return message, row


# ── /dailyreport ────────────────────────────────────────────────────


async def test_the_report_has_a_total_and_a_daily_block():
  header, total, daily = (await _report(PropAnswer(REPORT))).split("\n\n")
  assert "12345678" in header and "FOREX/MT5" in header and "USD" in header
  assert "2027-01-01 17:00:00 (UTC+7)" in header
  assert total.splitlines() == [
    "<b>TOTAL</b>",
    "• Capital: <b>10,000.00</b>",
    "• Balance (sizes entries): <b>1,000.00</b>",
    "• Real balance: <b>9,880.00</b>",
    "• Trades: <b>1,200</b>",
    "• Profit: <b>300.00</b>",
    "• Loss: <b>420.00</b>",
    "• Max loss: <b>1,000.00</b>",
    "• Remaining max loss: <b>880.00</b>",
  ]
  assert daily.splitlines() == [
    "<b>DAILY · 2027-01-01 (UTC day)</b>",
    "• Balance: <b>-120.00</b>",
    "• Trades: <b>3</b>",
    "• Profit: <b>40.00</b>",
    "• Loss: <b>160.00</b>",
    "• Max daily loss: <b>300.00</b>",
    "• Remaining daily loss: <b>180.00</b>",
    "• Remaining daily equity: <b>150.00</b>",
  ]


@pytest.mark.parametrize(
  "block, field, label",
  [
    ("total", "balance", "Balance (sizes entries)"),
    ("total", "real_balance", "Real balance"),
    ("total", "remaining_max_loss", "Remaining max loss"),
    ("daily", "remaining_daily_loss", "Remaining daily loss"),
    ("daily", "remaining_daily_equity", "Remaining daily equity"),
  ],
)
async def test_a_value_the_worker_does_not_have_gets_no_line(block, field, label):
  report = copy.deepcopy(REPORT)
  report[block][field] = None
  text = await _report(PropAnswer(report))
  assert f"{label}:" not in text
  assert text.count("•") == (await _report(PropAnswer(REPORT))).count("•") - 1


async def test_zero_is_a_value_and_keeps_its_line():
  report = copy.deepcopy(REPORT)
  report["daily"]["remaining_daily_loss"] = 0.0
  report["daily"]["trades"] = 0
  text = await _report(PropAnswer(report))
  assert "Remaining daily loss: <b>0.00</b>" in text and "Trades: <b>0</b>" in text


@pytest.mark.parametrize(
  "block, field, label",
  [
    ("total", "remaining_max_loss", "Remaining max loss"),
    ("daily", "remaining_daily_loss", "Remaining daily loss"),
    ("daily", "remaining_daily_equity", "Remaining daily equity"),
  ],
)
async def test_a_passed_limit_says_by_how_much(block, field, label):
  report = copy.deepcopy(REPORT)
  report[block][field] = -1020.5
  text = await _report(PropAnswer(report))
  assert f"• {label}: <b>0.00</b> (exceeded by 1,020.50)\n" in f"{text}\n"


async def test_a_negative_balance_is_not_an_exceeded_limit():
  assert "• Balance: <b>-120.00</b>\n" in await _report(PropAnswer(REPORT))


@pytest.mark.parametrize(
  "count, expected", [(0, None), (1, "1 closed exit has"), (4, "4 closed exits have")]
)
async def test_exits_without_pnl_are_mentioned(count, expected):
  text = await _report(PropAnswer({**REPORT, "unpriced_exits": count}))
  if expected is None:
    assert "PnL" not in text
  else:
    assert f"{expected} no PnL" in text


async def test_what_the_worker_wrote_is_escaped():
  text = await _report(PropAnswer({**REPORT, "currency": "<b>$"}))
  assert "&lt;b&gt;$" in text


async def test_every_reason_for_no_report_reads_differently():
  # ACCOUNT_SWITCHED is an answer to a reset only.
  texts = {
    code: await _report(PropAnswer(None, code))
    for code in CODES
    if code not in ("ACCOUNT_SWITCHED", "BROKER_REFUSED", "NO_ANSWER")
  }
  assert len(set(texts.values())) == len(texts)
  assert "Prop trading is off" in texts["PROP_DISABLED"]
  assert "offline" in texts["WORKER_OFFLINE"]
  assert "too old" in texts["WORKER_TIMEOUT"]


@pytest.mark.parametrize("code", ["BROKER_REFUSED", "NO_ANSWER", "ADDED_LATER", None])
async def test_an_unknown_reason_still_gets_an_answer(code):
  assert "could not be read" in await _report(PropAnswer(None, code))


# ── /resetpropstats ─────────────────────────────────────────────────


async def test_the_command_only_asks():
  message, (confirm, cancel) = await _question()
  text = message.texts[0]
  assert "12345678" in text
  assert "every daily row" in text and "totals to 0" in text
  assert "cannot be undone" in text
  assert "Confirm" in confirm.text and "Cancel" in cancel.text
  assert len(confirm.callback_data.encode()) <= 64


async def test_confirm_deletes_and_says_how_much():
  message, (confirm, _) = await _question()
  call = FakeCall(confirm.callback_data, message)
  broker = FakeBroker(PropAnswer(DELETED), message)
  await cb_reset_confirm(call, ACCOUNT, broker)

  assert broker.resets == [(777, ACCOUNT["id"])]
  # The buttons go before the worker is asked, which may take seconds.
  assert broker.markup_when_asked is None
  assert "Rows deleted: <b>7</b>" in message.texts[-1]
  assert call.answered == 1


async def test_cancel_deletes_nothing():
  message, (confirm, cancel) = await _question()
  broker = FakeBroker(PropAnswer(DELETED))
  await cb_reset_cancel(FakeCall(cancel.callback_data, message))
  assert message.texts[-1] == "Cancelled. Nothing was deleted."
  assert message.markups[-1] is None

  # Nor does a Confirm that was already on its way.
  await cb_reset_confirm(FakeCall(confirm.callback_data, message), ACCOUNT, broker)
  assert broker.resets == []
  assert message.texts[-1] == "Cancelled. Nothing was deleted."


async def test_only_the_first_tap_counts():
  message, (confirm, cancel) = await _question()
  broker = FakeBroker(PropAnswer(DELETED))
  for _ in range(2):
    await cb_reset_confirm(FakeCall(confirm.callback_data, message), ACCOUNT, broker)
  await cb_reset_cancel(FakeCall(cancel.callback_data, message))
  assert len(broker.resets) == 1
  assert "Rows deleted" in message.texts[-1]


async def test_a_confirm_after_a_switch_deletes_nothing():
  message, (confirm, _) = await _question()
  broker = FakeBroker(PropAnswer(DELETED))
  await cb_reset_confirm(FakeCall(confirm.callback_data, message), OTHER, broker)
  assert broker.resets == []
  assert "Nothing was deleted" in message.texts[-1]


@pytest.mark.parametrize("code", CODES)
async def test_a_failed_reset_says_whether_it_may_have_happened(code):
  message, (confirm, _) = await _question()
  broker = FakeBroker(PropAnswer(None, code))
  await cb_reset_confirm(FakeCall(confirm.callback_data, message), ACCOUNT, broker)
  text = message.texts[-1]
  assert ("may or may not have been deleted" in text) is (code in UNSURE)
  assert ("Nothing was deleted" in text) is (code not in UNSURE)
  assert message.markups[-1] is None


FLOOD = TelegramRetryAfter(None, "Too Many Requests", 7)
OFFLINE = TelegramNetworkError(None, "connection lost")
GONE = TelegramBadRequest(None, "message to edit not found")
SAME = TelegramBadRequest(None, "message is not modified")


def _unreadable() -> ClientDecodeError:
  """What aiogram itself makes of a gateway's error page."""
  bot = Bot("1:test")
  with pytest.raises(ClientDecodeError) as caught:
    bot.session.check_response(
      bot, EditMessageText(text="x"), 502, "<html>502 Bad Gateway</html>"
    )
  return caught.value


UNREADABLE = _unreadable()


class RefusingMessage(FakeMessage):
  """Telegram refuses the edit that shows the result, then the first *errors* of the
  new messages."""

  def __init__(self, edit_error: AiogramError, *errors: AiogramError) -> None:
    super().__init__()
    self._edit_error = edit_error
    self._errors = list(errors)
    self.sent: list[str] = []

  async def edit_text(self, text: str, reply_markup: Any = None, **_: Any) -> None:
    if "Deleting" not in text:
      raise self._edit_error
    self.texts.append(text)

  async def answer(self, text: str, reply_markup: Any = None) -> None:
    if self._errors:
      raise self._errors.pop(0)
    self.sent.append(text)


@pytest.fixture
def pauses(monkeypatch) -> list[float]:
  waited: list[float] = []

  async def sleep(seconds: float) -> None:
    waited.append(seconds)

  monkeypatch.setattr(prop.asyncio, "sleep", sleep)
  return waited


async def _confirm(message: FakeMessage, answer: PropAnswer) -> FakeBroker:
  broker = FakeBroker(answer)
  call = FakeCall(f"prst:confirm:{ACCOUNT['id']}", message)
  await cb_reset_confirm(call, ACCOUNT, broker)
  return broker


@pytest.mark.parametrize(
  "edit_error, errors, expected_pauses",
  [
    (GONE, [], [0]),
    (OFFLINE, [], [0]),
    (FLOOD, [], [7]),
    (OFFLINE, [OFFLINE, FLOOD], [0, 5, 15]),
    (UNREADABLE, [UNREADABLE], [0, 5]),
  ],
)
async def test_the_result_is_sent_anew_when_the_edit_fails(
  pauses, edit_error, errors, expected_pauses
):
  message = RefusingMessage(edit_error, *errors)
  broker = await _confirm(message, PropAnswer(DELETED))
  (text,) = message.sent
  assert "Rows deleted: <b>7</b>" in text
  assert pauses == expected_pauses
  assert len(broker.resets) == 1


async def test_a_failed_reset_is_not_lost_either(pauses):
  message = RefusingMessage(OFFLINE)
  await _confirm(message, PropAnswer(None, "WORKER_TIMEOUT"))
  (text,) = message.sent
  assert "may or may not have been deleted" in text


async def test_a_result_already_shown_is_not_sent_twice(pauses):
  message = RefusingMessage(SAME)
  await _confirm(message, PropAnswer(DELETED))
  assert message.sent == [] and pauses == []


async def test_a_result_nobody_can_be_told_ends_as_an_error(pauses):
  message = RefusingMessage(OFFLINE, OFFLINE, OFFLINE, FLOOD)
  with pytest.raises(TelegramRetryAfter):
    await _confirm(message, PropAnswer(DELETED))
  assert message.sent == [] and len(pauses) == 3


class NoProgressMessage(FakeMessage):
  """Telegram refuses the first edit, the one that says "Deleting…"."""

  def __init__(self, error: AiogramError) -> None:
    super().__init__()
    self._error: Optional[AiogramError] = error

  async def edit_text(self, text: str, reply_markup: Any = None, **_: Any) -> None:
    if self._error is not None:
      error, self._error = self._error, None
      raise error
    self.texts.append(text)


@pytest.mark.parametrize("error", [OFFLINE, FLOOD, GONE, SAME, UNREADABLE])
async def test_a_progress_note_that_fails_does_not_stop_the_reset(pauses, error):
  message = NoProgressMessage(error)
  broker = await _confirm(message, PropAnswer(DELETED))
  assert broker.resets == [(777, ACCOUNT["id"])]
  (text,) = message.texts
  assert "Rows deleted: <b>7</b>" in text
  assert pauses == []


async def test_the_log_leaves_out_the_answer_it_could_not_read(pauses, caplog):
  error = ClientDecodeError("Failed to deserialize object", ValueError(), "chat 777")
  message = RefusingMessage(error, error)
  with caplog.at_level("WARNING"):
    await _confirm(message, PropAnswer(DELETED))
  assert caplog.text.count("Failed to deserialize object") == 2
  assert "chat 777" not in caplog.text


@pytest.mark.parametrize(
  "tap, account, expected, resets",
  [
    (f"prst:confirm:{ACCOUNT['id']}", ACCOUNT, "Rows deleted", 1),
    (f"prst:confirm:{ACCOUNT['id']}", OTHER, "Another account is active", 0),
    ("prst:cancel", ACCOUNT, "Cancelled", 0),
  ],
)
async def test_a_question_too_old_to_be_edited_is_answered_below_it(
  monkeypatch, pauses, tap, account, expected, resets
):
  sent: list[str] = []

  async def answer(self, text: str) -> None:
    sent.append(text)

  monkeypatch.setattr(InaccessibleMessage, "answer", answer)
  call = FakeCall(tap)
  call.message = InaccessibleMessage(
    chat=Chat(id=777, type="private"), message_id=next(_message_ids)
  )
  broker = FakeBroker(PropAnswer(DELETED))
  if tap == "prst:cancel":
    await cb_reset_cancel(call)
  else:
    await cb_reset_confirm(call, account, broker)
  (text,) = sent
  assert expected in text
  assert len(broker.resets) == resets


@pytest.mark.parametrize(
  "tap, account, expected",
  [
    (f"prst:confirm:{ACCOUNT['id']}", OTHER, "Another account is active"),
    ("prst:cancel", ACCOUNT, "Cancelled"),
  ],
)
async def test_an_answer_that_deletes_nothing_is_not_lost_either(
  pauses, tap, account, expected
):
  message = RefusingMessage(OFFLINE)
  broker = FakeBroker(PropAnswer(DELETED))
  if tap == "prst:cancel":
    await cb_reset_cancel(FakeCall(tap, message))
  else:
    await cb_reset_confirm(FakeCall(tap, message), account, broker)
  (text,) = message.sent
  assert expected in text
  assert broker.resets == []


def test_both_commands_need_a_linked_account():
  get_routers()
  for observer in (prop.router.message, prop.router.callback_query):
    assert any(isinstance(m, AuthMiddleware) for m in observer.middleware)


def test_the_help_text_names_the_commands():
  for command in ("/dailyreport", "/resetpropstats", "/exporttrades"):
    assert command in UserMessages.HELP_TEXT


# ── the client ──────────────────────────────────────────────────────


def _client(handler) -> BrokerClientUser:
  return BrokerClientUser(
    base_url="http://broker:80",
    api_key="secret-key",
    transport=httpx.MockTransport(handler),
  )


async def test_the_client_asks_for_the_report_and_waits_longer_than_the_broker():
  seen = {}

  def handler(request: httpx.Request) -> httpx.Response:
    seen.update(
      method=request.method,
      path=request.url.path,
      timeout=request.extensions["timeout"]["read"],
    )
    return httpx.Response(200, json=REPORT)

  client = _client(handler)
  assert await client.get_prop_stats(7) == PropAnswer(REPORT)
  assert (seen["method"], seen["path"]) == ("GET", "/v1/telegram/7/prop-stats")
  assert seen["timeout"] > 8
  await client.aclose()


async def test_the_client_names_the_account_to_reset():
  seen = {}

  def handler(request: httpx.Request) -> httpx.Response:
    seen.update(
      method=request.method, path=request.url.path, body=json.loads(request.content)
    )
    return httpx.Response(200, json=DELETED)

  client = _client(handler)
  assert await client.reset_prop_stats(7, ACCOUNT["id"]) == PropAnswer(DELETED)
  assert seen == {
    "method": "POST",
    "path": "/v1/telegram/7/prop-stats/reset",
    "body": {"account_id": ACCOUNT["id"]},
  }
  await client.aclose()


def _raises(error: type[httpx.HTTPError]):
  def handler(request: httpx.Request) -> httpx.Response:
    raise error("x", request=request)

  return handler


@pytest.mark.parametrize(
  "handler, code",
  [
    (
      lambda _: httpx.Response(504, json={"detail": {"code": "WORKER_TIMEOUT"}}),
      "WORKER_TIMEOUT",
    ),
    (lambda _: httpx.Response(404, json={"detail": "Not Found"}), "BROKER_REFUSED"),
    (lambda _: httpx.Response(422, json={"detail": [{}]}), "BROKER_REFUSED"),
    (lambda _: httpx.Response(500, json={"detail": "Internal"}), "NO_ANSWER"),
    (lambda _: httpx.Response(502, text="<html>"), "NO_ANSWER"),
    (_raises(httpx.ConnectError), "BROKER_UNREACHABLE"),
    (_raises(httpx.ConnectTimeout), "BROKER_UNREACHABLE"),
    (_raises(httpx.ReadTimeout), "NO_ANSWER"),
  ],
)
async def test_the_client_tells_a_refusal_from_a_missing_answer(handler, code):
  client = _client(handler)
  assert await client.get_prop_stats(7) == PropAnswer(None, code)
  assert await client.reset_prop_stats(7, ACCOUNT["id"]) == PropAnswer(None, code)
  await client.aclose()
