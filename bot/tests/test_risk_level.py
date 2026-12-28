"""Tests for the /risk handler: the keyboard, the tap, and the account it is for."""

from __future__ import annotations

from typing import Any, Optional

import pytest

from app.handlers.commands import cb_risk, cmd_risk

ACCOUNT = {"id": "3fa85f64-5717-4562-b3fc-2c963f66afa6", "account_id": "acc-1"}
OTHER = {"id": "b5dc0374-9639-4861-acf4-2d239aa5c1b4", "account_id": "acc-2"}


class FakeMessage:
  def __init__(self) -> None:
    self.texts: list[str] = []
    self.markup: Any = None
    self.from_user = type("U", (), {"id": 777})()

  async def answer(self, text: str, reply_markup: Any = None) -> None:
    self.texts.append(text)
    self.markup = reply_markup

  async def edit_text(self, text: str, reply_markup: Any = None, **_: Any) -> None:
    self.texts.append(text)


class FakeCall:
  def __init__(self, data: str) -> None:
    self.data = data
    self.message = FakeMessage()
    self.from_user = self.message.from_user
    self.alerts: list[Optional[str]] = []

  async def answer(self, text: Optional[str] = None, show_alert: bool = False) -> None:
    self.alerts.append(text)


class FakeState:
  def __init__(self) -> None:
    self.cleared = 0

  async def clear(self) -> None:
    self.cleared += 1


class FakeBroker:
  def __init__(self, level: Optional[int] = 0, fails: bool = False) -> None:
    self._level, self._fails = level, fails
    self.set_calls: list[tuple[int, str]] = []

  async def get_risk_level(self, telegram_user_id: int):
    return None if self._level is None else {"risk_level": self._level}

  async def set_risk_level(
    self, telegram_user_id: int, risk_level: int, account_uuid: str
  ):
    self.set_calls.append((risk_level, account_uuid))
    return None if self._fails else {"risk_level": risk_level}


async def _buttons(level: int):
  message = FakeMessage()
  await cmd_risk(message, FakeState(), ACCOUNT, FakeBroker(level))
  return message, [b for row in message.markup.inline_keyboard for b in row]


@pytest.mark.parametrize("level, ticked", [(2, "2"), (0, "Default")])
async def test_the_prompt_offers_every_level_and_ticks_the_current_one(level, ticked):
  message, buttons = await _buttons(level)
  assert "acc-1" in message.texts[0]
  assert [b.callback_data.split(":")[1] for b in buttons] == list("123450")
  assert all(len(b.callback_data.encode()) <= 64 for b in buttons)
  marked = [b.text for b in buttons if not b.text[0].isalnum()]
  assert len(marked) == 1 and ticked in marked[0]


async def test_a_failed_read_offers_no_buttons():
  message = FakeMessage()
  await cmd_risk(message, FakeState(), ACCOUNT, FakeBroker(None))
  assert message.markup is None and "Failed" in message.texts[0]


@pytest.mark.parametrize(
  "index, expected, label", [(0, 1, "Level 1"), (5, 0, "Default")]
)
async def test_a_tap_sets_the_level(index, expected, label):
  _, buttons = await _buttons(3)
  call, broker = FakeCall(buttons[index].callback_data), FakeBroker()
  await cb_risk(call, ACCOUNT, broker)
  assert broker.set_calls == [(expected, ACCOUNT["id"])]
  assert label in call.message.texts[-1] and "acc-1" in call.message.texts[-1]


async def test_a_tap_after_a_switch_changes_nothing():
  _, buttons = await _buttons(0)
  call, broker = FakeCall(buttons[4].callback_data), FakeBroker()
  await cb_risk(call, OTHER, broker)
  assert broker.set_calls == []
  assert "Nothing was changed" in call.message.texts[-1]


async def test_a_failed_write_keeps_the_buttons():
  _, buttons = await _buttons(0)
  call = FakeCall(buttons[0].callback_data)
  await cb_risk(call, ACCOUNT, FakeBroker(fails=True))
  assert call.message.texts == []
  assert "Failed" in call.alerts[0]


async def test_risk_ends_an_open_maxorders_prompt():
  """Otherwise a level typed instead of tapped becomes the cap on open orders."""
  state = FakeState()
  await cmd_risk(FakeMessage(), state, ACCOUNT, FakeBroker())
  assert state.cleared == 1
