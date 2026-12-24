"""Tests for /admin_signal: finding one trade's messages by its signal id.

What an operator does with the single line a collapsed message leaves behind.
The answer carries the private body and a link into every chat that has a copy,
so the tests are mostly about the id getting through and about nothing being
claimed that the broker did not say.
"""

from __future__ import annotations

import html
import re
from types import SimpleNamespace
from typing import Any, Optional
from unittest.mock import AsyncMock

import pytest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.memory import MemoryStorage, StorageKey
from aiogram.types import CallbackQuery, Chat, Message, User

from app import paged_lists
from app.config import settings
from app.handlers.admin import (
  cancel_admin_signal,
  cb_signal_chats_page,
  cmd_admin_signal,
  receive_admin_signal,
  router,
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

  async def get_notification_timezone(self):
    return {"value": "7"}

  async def find_broadcast_signal(self, signal_uxid: str):
    self.asked.append(signal_uxid)
    return self.answered, self.trade


@pytest.fixture
def state() -> FSMContext:
  return FSMContext(
    storage=MemoryStorage(), key=StorageKey(bot_id=1, chat_id=1, user_id=1)
  )


def _urls(markup) -> list[str]:
  return [button.url for row in markup.inline_keyboard for button in row if button.url]


def _incoming(chat_type: str, text: str) -> Message:
  return Message(
    message_id=1,
    date=1,
    chat=Chat(id=1 if chat_type == "private" else -1, type=chat_type),
    from_user=User(id=1, is_bot=False, first_name="Test"),
    text=text,
  )


@pytest.mark.parametrize("chat_type", ["private", "group", "supergroup"])
@pytest.mark.parametrize("command", ["admin_signal", "find_signal", "prompt", "reply"])
async def test_only_private_admin_chats_can_start_or_finish_a_lookup(
  state, monkeypatch, chat_type, command
):
  monkeypatch.setattr(settings, "TELEGRAM_ADMIN_IDS", "1")
  answer = AsyncMock()
  monkeypatch.setattr(Message, "answer", answer)
  broker = FakeAdminBroker(trade=_trade())
  text = f"/{command} {UXID}"
  if command == "reply":
    text = UXID
    await state.set_state(AdminFindSignal.waiting_for_id)
  elif command == "prompt":
    text = "/admin_signal"
  await router.propagate_event(
    "message",
    _incoming(chat_type, text),
    bot=AsyncMock(),
    state=state,
    raw_state=await state.get_state(),
    broker_admin=broker,
  )
  if chat_type != "private":
    assert not broker.asked
    answer.assert_not_awaited()
    if command == "prompt":
      assert await state.get_state() is None
  elif command == "prompt":
    assert await state.get_state() == AdminFindSignal.waiting_for_id.state
  else:
    assert broker.asked == [UXID]
    assert "strat" in answer.await_args.args[0]


@pytest.mark.parametrize(
  ("chat_type", "admin"), [("supergroup", True), ("private", False), ("private", True)]
)
async def test_page_turns_also_require_a_private_chat_and_an_admin(
  chat_type, admin, monkeypatch
):
  monkeypatch.setattr(settings, "TELEGRAM_ADMIN_IDS", "1" if admin else "")
  edit = AsyncMock()
  monkeypatch.setattr(Message, "edit_text", edit)
  monkeypatch.setattr(CallbackQuery, "answer", AsyncMock())
  message = _incoming(chat_type, "Messages")
  call = CallbackQuery(
    id="test",
    chat_instance="test",
    from_user=message.from_user,
    message=message,
    data=f"asig:{UXID}:0",
  )
  broker = FakeAdminBroker(trade=_trade())
  await router.propagate_event("callback_query", call, broker_admin=broker)
  allowed = admin and chat_type == "private"
  assert broker.asked == ([UXID] if allowed else [])
  assert edit.await_count == int(allowed)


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


async def test_chat_links_and_text_turn_together_without_reposting_the_body(state):
  message = FakeMessage()
  size = paged_lists.SIGNAL_CHATS.page_size
  chats = [
    dict(
      _trade()["chats"][1], chat_id=f"@chat{index}", link=f"https://t.me/chat{index}/1"
    )
    for index in range(80)
  ]
  chats[0]["link"] = None
  broker = FakeAdminBroker(trade=_trade(chats=chats))
  await cmd_admin_signal(message, FakeCommand(UXID), state, broker)
  [(details, no_buttons), (first, keyboard)] = message.answers
  assert "Actions:" in details and no_buttons is None
  assert "Actions:" not in first and f"1–{size} / 80" in first
  assert "@chat0" in first and f"@chat{size}<" not in first
  assert _urls(keyboard) == [chat["link"] for chat in chats[1:size]]
  callback = keyboard.inline_keyboard[-1][-1].callback_data
  assert callback == f"asig:{UXID}:{size}"
  assert len(callback.encode()) <= 64
  call = SimpleNamespace(data=callback, message=AsyncMock(), answer=AsyncMock())
  await cb_signal_chats_page(call, broker)
  edit = call.message.edit_text.await_args
  assert f"@chat{size}<" in edit.args[0] and "@chat0" not in edit.args[0]
  assert "Actions:" not in edit.args[0]
  assert edit.kwargs["link_preview_options"].is_disabled
  markup = edit.kwargs["reply_markup"]
  assert _urls(markup) == [chat["link"] for chat in chats[size : 2 * size]]
  assert markup.inline_keyboard[-1][0].callback_data == f"asig:{UXID}:0"
  call.answer.assert_awaited_once()


@pytest.mark.parametrize("data", ["asig:wrong:0", "asig:0", f"asig:{UXID}:bad"])
async def test_malformed_page_turn_never_starts_a_lookup(data):
  broker = FakeAdminBroker(trade=_trade())
  call = SimpleNamespace(data=data, message=AsyncMock(), answer=AsyncMock())
  await cb_signal_chats_page(call, broker)
  assert broker.asked == []
  call.answer.assert_awaited_once()
  call.message.edit_text.assert_not_awaited()


async def test_a_long_body_is_split_without_losing_text_or_breaking_html(state):
  message = FakeMessage()
  raw = "A < B & C\n" + "🟩" * 5000 + "\n" + "level & value\n" * 700
  trade = _trade(body="Entry\n</pre>\n<pre>" + html.escape(raw))
  await cmd_admin_signal(
    message, FakeCommand(UXID), state, FakeAdminBroker(trade=trade)
  )
  assert len(message.answers) > 2
  parts = []
  for text, _ in message.answers:
    visible = html.unescape(re.sub("<[^>]+>", "", text))
    assert len(visible.encode("utf-16-le")) // 2 <= 4096
    assert text.count("<pre>") == text.count("</pre>")
    parts.extend(re.findall(r"<pre>(.*?)</pre>", text, re.S))
  assert html.unescape("".join(parts)) == "Entry\n" + raw.rstrip()
  assert all(markup is None for _, markup in message.answers[:-1])
  assert _urls(message.answers[-1][1])


async def test_a_trade_an_operator_cleaned_says_so(state):
  message = FakeMessage()

  await cmd_admin_signal(
    message,
    FakeCommand(UXID),
    state,
    FakeAdminBroker(trade=_trade(cleaned_at="2026-12-15T00:00:00Z")),
  )

  assert "Cleaned by an operator" in message.answers[-1][0]


@pytest.mark.parametrize(
  ("status", "expires_at", "chat", "expected"),
  [
    ("RUNNING", None, {"telegram_state": "ON_TELEGRAM"}, "opened"),
    # A reopened trade keeps no claim to the deadline of its earlier close.
    ("TP1", "2026-12-17T00:00:00Z", {"telegram_state": "ON_TELEGRAM"}, "opened"),
    ("CLOSED", None, {"telegram_state": "ON_TELEGRAM"}, "closed"),
    (
      "CLOSED",
      "2026-12-17T00:00:00Z",
      {"telegram_state": "ON_TELEGRAM"},
      "closed · cleans after 2026-12-17 07:00:00 (UTC+7)",
    ),
    ("CLOSED", "2026-12-17T00:00:00Z", {"telegram_state": "UNCONFIRMED"}, "closed"),
    (
      "CLOSED",
      None,
      {"telegram_state": "EXPIRED", "collapsed_at": "2026-12-18T17:00:00Z"},
      "cleaned · 2026-12-19 00:00:00 (UTC+7)",
    ),
    (
      "RUNNING",
      None,
      {"telegram_state": "CLEANED", "collapsed_at": "2026-12-18T17:00:00Z"},
      "cleaned · 2026-12-19 00:00:00 (UTC+7)",
    ),
    ("CLOSED", None, {"telegram_state": "CLEANED"}, "cleaned"),
    # Deleted by an older clean run, or by hand after it was collapsed.
    (
      "CLOSED",
      None,
      {
        "telegram_state": "CLEANED",
        "message_id": None,
        "collapsed_at": "2026-12-17T05:28:24Z",
      },
      "deleted",
    ),
    ("CLOSED", None, {"telegram_state": "GONE"}, None),
    ("RUNNING", None, {"telegram_state": "NOT_SENT"}, None),
  ],
)
async def test_a_public_message_says_where_it_stands(
  state, status, expires_at, chat, expected
):
  message = FakeMessage()
  trade = _trade(status=status, expires_at=expires_at)
  trade["chats"][1] = {**trade["chats"][1], **chat}

  await cmd_admin_signal(
    message, FakeCommand(UXID), state, FakeAdminBroker(trade=trade)
  )

  text = message.answers[-1][0]
  # The private copy is never collapsed and gets no status line.
  lines = [line.strip() for line in text.splitlines() if "Status:" in line]
  assert lines == ([f"Status: {expected}"] if expected else [])


async def test_no_clean_time_is_promised_while_auto_clean_is_off(state):
  message = FakeMessage()
  trade = _trade(expiry_enabled=False)
  trade["chats"][1] = {**trade["chats"][1], "telegram_state": "ON_TELEGRAM"}

  await cmd_admin_signal(
    message, FakeCommand(UXID), state, FakeAdminBroker(trade=trade)
  )

  text = message.answers[-1][0]
  assert "Status: closed\n" in text
  assert "cleans after" not in text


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
