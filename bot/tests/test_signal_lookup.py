"""Tests for /signal: showing a trade back by the id its message carries.

The user-facing half of the lookup. The body comes from the broker already
rendered, so what is covered here is the id getting through, the prompt flow,
and the two "nothing to show" answers staying apart.
"""

from __future__ import annotations

from typing import Any, Optional

import pytest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.memory import MemoryStorage, StorageKey

from app.handlers import get_routers, signals
from app.handlers.signals import cancel_signal, cmd_signal, receive_signal
from app.middlewares.auth import AuthMiddleware
from app.states import FindSignal

UXID = "4330216F2E02A8B9"
TG_ID = 4242


def _trade(**overrides) -> dict[str, Any]:
  trade = {
    "signal_uxid": UXID,
    "symbol": "XAGUSD",
    "timeframe": "15",
    "status": "CLOSED",
    "latest_action": "TP2",
    "body": "[CLOSED]\nLONG XAGUSD (M15)\n</pre>\n<pre>Actions:\nTP2",
  }
  trade.update(overrides)
  return trade


class FakeUser:
  id = TG_ID


class FakeMessage:
  def __init__(self, text: str = ""):
    self.text = text
    self.from_user = FakeUser()
    self.answers: list[str] = []

  async def answer(self, text: str, reply_markup: Any = None, **kwargs: Any) -> None:
    self.answers.append(text)


class FakeCommand:
  def __init__(self, args: Optional[str] = None):
    self.args = args


class FakeBroker:
  def __init__(self, answered: bool = True, trade: Optional[dict] = None):
    self.answered = answered
    self.trade = trade
    self.asked: list[tuple[int, str]] = []

  async def find_signal(self, telegram_user_id: int, signal_uxid: str):
    self.asked.append((telegram_user_id, signal_uxid))
    return self.answered, self.trade


@pytest.fixture
def state() -> FSMContext:
  return FSMContext(
    storage=MemoryStorage(), key=StorageKey(bot_id=1, chat_id=1, user_id=1)
  )


# ── The command with an id ──────────────────────────────────────────


async def test_the_trade_comes_back_rendered(state):
  message = FakeMessage()
  broker = FakeBroker(trade=_trade())

  await cmd_signal(message, FakeCommand(UXID), state, broker)

  text = message.answers[-1]
  assert broker.asked == [(TG_ID, UXID)]
  assert f"Signal {UXID}" in text
  assert "XAGUSD · M15 · CLOSED" in text
  # The broker's body, boxed for Telegram so its own <pre> joins stay valid.
  assert "<pre>[CLOSED]" in text and text.endswith("</pre>")
  assert "Actions:" in text
  assert await state.get_state() is None


@pytest.mark.parametrize(
  ("timeframe", "label"), [("H1", "H1"), ("60", "H1"), ("1440", "D1")]
)
async def test_signal_headings_and_long_timelines(state, timeframe, label):
  message = FakeMessage()
  trade = _trade(timeframe=timeframe, body="entry\n" + "event\n" * 1000 + "exit")
  await cmd_signal(message, FakeCommand(UXID), state, FakeBroker(trade=trade))
  assert len(message.answers) > 1
  assert all(f"XAGUSD · {label} · CLOSED" in text for text in message.answers)
  assert sum(text.count("event") for text in message.answers) == 1000
  assert "exit" in message.answers[-1]


async def test_a_pasted_collapsed_line_is_the_id(state):
  """The one line a collapsed message leaves behind is copied, not retyped."""
  broker = FakeBroker(trade=_trade())

  await cmd_signal(
    FakeMessage(), FakeCommand(f"[CLOSED]Signal: {UXID.lower()}"), state, broker
  )

  assert broker.asked == [(TG_ID, UXID)]


async def test_an_unknown_id_is_said_to_be_unknown(state):
  message = FakeMessage()

  await cmd_signal(message, FakeCommand(UXID), state, FakeBroker(trade=None))

  assert f"No signal <code>{UXID}</code>" in message.answers[-1]


async def test_an_unreachable_broker_is_not_an_unknown_id(state):
  message = FakeMessage()

  await cmd_signal(message, FakeCommand(UXID), state, FakeBroker(answered=False))

  text = message.answers[-1]
  assert "Couldn't reach the broker" in text
  assert "No signal" not in text


async def test_something_that_is_not_an_id_is_not_looked_up(state):
  message = FakeMessage()
  broker = FakeBroker(trade=_trade())

  await cmd_signal(message, FakeCommand("the gold one"), state, broker)

  assert broker.asked == []
  assert "not a signal id" in message.answers[-1]


# ── The command without one ─────────────────────────────────────────


async def test_a_bare_command_asks_for_the_id(state):
  message = FakeMessage()
  broker = FakeBroker(trade=_trade())

  await cmd_signal(message, FakeCommand(None), state, broker)

  assert "Send the signal id" in message.answers[-1]
  assert broker.asked == []
  assert await state.get_state() == FindSignal.waiting_for_id.state


async def test_the_id_sent_next_is_answered_and_ends_the_flow(state):
  await state.set_state(FindSignal.waiting_for_id)
  broker = FakeBroker(trade=_trade())

  await receive_signal(FakeMessage(f"Signal: {UXID}"), state, broker)

  assert broker.asked == [(TG_ID, UXID)]
  assert await state.get_state() is None


async def test_an_id_that_finds_nothing_leaves_the_prompt_open(state):
  """So a mistyped id can be corrected without running the command again."""
  await state.set_state(FindSignal.waiting_for_id)

  await receive_signal(FakeMessage(UXID), state, FakeBroker(trade=None))

  assert await state.get_state() == FindSignal.waiting_for_id.state


async def test_the_prompt_can_be_cancelled(state):
  await state.set_state(FindSignal.waiting_for_id)
  message = FakeMessage()

  await cancel_signal(message, state)

  assert message.answers[-1] == "Cancelled."
  assert await state.get_state() is None


# ── Where the router sits ───────────────────────────────────────────


def test_the_lookup_is_only_offered_to_a_linked_user():
  """The broker answers linked users only, so the bot turns the rest away."""
  routers = get_routers()

  assert signals.router in routers
  assert any(
    isinstance(middleware, AuthMiddleware)
    for middleware in signals.router.message.middleware
  )
