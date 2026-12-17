"""Tests for /admin_signal: finding one trade's messages by its signal id.

What an operator does with the single line a collapsed message leaves behind.
The answer carries the private body and a link into every chat that has a copy,
so the tests are mostly about the id getting through and about nothing being
claimed that the broker did not say.
"""

from __future__ import annotations

from typing import Any, Optional

import pytest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.memory import MemoryStorage, StorageKey

from app.handlers.admin import (
  cancel_admin_signal,
  cmd_admin_signal,
  receive_admin_signal,
)
from app.states import AdminFindSignal

UXID = "4330216F2E02A8B9"


def _trade(**overrides) -> dict[str, Any]:
  trade = {
    "signal_uxid": UXID,
    "symbol": "XAGUSD",
    "strategy": "strat",
    "timeframe": "15",
    "status": "CLOSED",
    "latest_action": "TP2",
    "created_at": "2026-12-14T00:00:00Z",
    "expires_at": "2026-12-17T00:00:00Z",
    "cleaned_at": None,
    "body": "[CLOSED]\nLONG XAGUSD (M15)\n</pre>\n<pre>Actions:\nTP2",
    "chats": [
      {
        "audience": "PRIVATE",
        "chat_id": "-1002173777783",
        "message_id": "101",
        "telegram_state": "ON_TELEGRAM",
        "link": "https://t.me/c/2173777783/101",
      },
      {
        "audience": "PUBLIC",
        "chat_id": "@signals",
        "message_id": "102",
        "telegram_state": "EXPIRED",
        "link": "https://t.me/signals/102",
      },
    ],
  }
  trade.update(overrides)
  return trade


class FakeMessage:
  def __init__(self, text: str = ""):
    self.text = text
    self.answers: list[tuple[str, Any]] = []

  async def answer(self, text: str, reply_markup: Any = None, **kwargs: Any) -> None:
    self.answers.append((text, reply_markup))


class FakeCommand:
  def __init__(self, args: Optional[str] = None):
    self.args = args


class FakeAdminBroker:
  def __init__(self, answered: bool = True, trade: Optional[dict] = None):
    self.answered = answered
    self.trade = trade
    self.asked: list[str] = []

  async def find_broadcast_signal(self, signal_uxid: str):
    self.asked.append(signal_uxid)
    return self.answered, self.trade


@pytest.fixture
def state() -> FSMContext:
  return FSMContext(
    storage=MemoryStorage(), key=StorageKey(bot_id=1, chat_id=1, user_id=1)
  )


def _urls(markup) -> list[str]:
  return [button.url for row in markup.inline_keyboard for button in row]


# ── The command with an id ──────────────────────────────────────────


async def test_the_trade_comes_back_with_a_link_into_every_chat(state):
  message = FakeMessage()
  broker = FakeAdminBroker(trade=_trade())

  await cmd_admin_signal(message, FakeCommand(UXID), state, broker)

  text, markup = message.answers[-1]
  assert broker.asked == [UXID]
  assert f"Signal {UXID}" in text
  assert "XAGUSD · M15 · CLOSED" in text
  assert "<code>strat</code>" in text
  # The body the broker rendered, boxed for Telegram.
  assert "<pre>[CLOSED]" in text and text.rstrip().endswith("</a>")
  # Each chat, what its message is now, and the link in the text to copy.
  assert "PRIVATE <code>-1002173777783</code> — shows the trade" in text
  assert "PUBLIC <code>@signals</code> — collapsed (expired)" in text
  assert _urls(markup) == [
    "https://t.me/c/2173777783/101",
    "https://t.me/signals/102",
  ]
  assert await state.get_state() is None


async def test_a_pasted_closed_line_is_the_id(state):
  """What the public channel leaves behind is copied whole, not retyped."""
  broker = FakeAdminBroker(trade=_trade())

  await cmd_admin_signal(
    FakeMessage(), FakeCommand(f"[CLOSED]Signal: {UXID.lower()}"), state, broker
  )

  assert broker.asked == [UXID]


async def test_a_trade_an_operator_cleaned_says_so(state):
  message = FakeMessage()

  await cmd_admin_signal(
    message,
    FakeCommand(UXID),
    state,
    FakeAdminBroker(trade=_trade(cleaned_at="2026-12-15T00:00:00Z")),
  )

  assert "Cleaned by an operator" in message.answers[-1][0]


async def test_a_trade_broadcast_nowhere_offers_no_buttons(state):
  message = FakeMessage()

  await cmd_admin_signal(
    message, FakeCommand(UXID), state, FakeAdminBroker(trade=_trade(chats=[]))
  )

  text, markup = message.answers[-1]
  assert "Not broadcast to any chat." in text
  assert markup is None


async def test_a_chat_with_no_link_still_gets_its_line(state):
  """A conversation with the bot: Telegram opens no link into one."""
  message = FakeMessage()
  chats = [
    {
      "audience": "PRIVATE",
      "chat_id": "123456789",
      "message_id": "101",
      "telegram_state": "ON_TELEGRAM",
      "link": None,
    }
  ]

  await cmd_admin_signal(
    message, FakeCommand(UXID), state, FakeAdminBroker(trade=_trade(chats=chats))
  )

  text, markup = message.answers[-1]
  assert "PRIVATE <code>123456789</code> — shows the trade" in text
  assert "https://" not in text
  assert markup is None


async def test_an_unknown_id_is_said_to_be_unknown(state):
  message = FakeMessage()

  await cmd_admin_signal(message, FakeCommand(UXID), state, FakeAdminBroker(trade=None))

  assert f"No signal <code>{UXID}</code>" in message.answers[-1][0]


async def test_an_unreachable_broker_is_not_an_unknown_id(state):
  """One is a typo to fix, the other a command to run again."""
  message = FakeMessage()

  await cmd_admin_signal(
    message, FakeCommand(UXID), state, FakeAdminBroker(answered=False)
  )

  text = message.answers[-1][0]
  assert "Couldn't reach the broker" in text
  assert "No signal" not in text


async def test_something_that_is_not_an_id_is_not_looked_up(state):
  message = FakeMessage()
  broker = FakeAdminBroker(trade=_trade())

  await cmd_admin_signal(message, FakeCommand("yesterday's gold trade"), state, broker)

  assert broker.asked == []
  assert "not a signal id" in message.answers[-1][0]


# ── The command without one ─────────────────────────────────────────


async def test_a_bare_command_asks_for_the_id(state):
  message = FakeMessage()
  broker = FakeAdminBroker(trade=_trade())

  await cmd_admin_signal(message, FakeCommand(None), state, broker)

  assert "Send the signal id" in message.answers[-1][0]
  assert broker.asked == []
  assert await state.get_state() == AdminFindSignal.waiting_for_id.state


async def test_the_id_sent_next_is_answered_and_ends_the_flow(state):
  await state.set_state(AdminFindSignal.waiting_for_id)
  message = FakeMessage(f"Signal: {UXID}")
  broker = FakeAdminBroker(trade=_trade())

  await receive_admin_signal(message, state, broker)

  assert broker.asked == [UXID]
  assert await state.get_state() is None


async def test_an_id_that_finds_nothing_leaves_the_prompt_open(state):
  """So a mistyped id can be corrected without running the command again."""
  await state.set_state(AdminFindSignal.waiting_for_id)
  broker = FakeAdminBroker(trade=None)

  await receive_admin_signal(FakeMessage(UXID), state, broker)

  assert await state.get_state() == AdminFindSignal.waiting_for_id.state


async def test_the_prompt_can_be_cancelled(state):
  await state.set_state(AdminFindSignal.waiting_for_id)
  message = FakeMessage()

  await cancel_admin_signal(message, state)

  assert message.answers[-1][0] == "Cancelled."
  assert await state.get_state() is None
