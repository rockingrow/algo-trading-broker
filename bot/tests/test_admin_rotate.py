"""Tests for /admin_rotate — the account whose token is rotated is addressed by
row UUID from the first button to the broker call, because two owners may share
an account_id and rotating unlinks everyone holding the account."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock

import pytest
from aiogram.filters.command import CommandObject
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.memory import MemoryStorage, StorageKey
from aiogram.types import CallbackQuery, Chat, Message, User

from app.config import settings
from app.handlers.admin import cb_rotate, cb_rotate_pick, cmd_rotate, router
from app.states import CreateAccount

ACCOUNT_A = {
  "id": "11111111-1111-1111-1111-111111111111",
  "account_id": "100234",
  "market": "FOREX",
  "gateway": "MT5",
  "account_name": "Main",
}
# Another owner's account under the same id, from before gateways were recorded.
ACCOUNT_B = {
  "id": "22222222-2222-2222-2222-222222222222",
  "account_id": "100234",
  "market": "FOREX",
  "gateway": None,
  "account_name": "Main",
}
ACCOUNT_C = {
  "id": "33333333-3333-3333-3333-333333333333",
  "account_id": "555",
  "market": "CRYPTO",
  "gateway": "BINANCE",
  "account_name": None,
}


class FakeMessage:
  def __init__(self):
    self.answers: list[str] = []
    self.keyboards: list[Any] = []

  async def answer(self, text, reply_markup=None, **_):
    self.answers.append(text)
    self.keyboards.append(reply_markup)

  async def edit_text(self, text, reply_markup=None, **_):
    await self.answer(text, reply_markup)

  @property
  def buttons(self) -> dict[str, str]:
    """Callback data of the last keyboard, mapped to the button text."""
    rows = self.keyboards[-1].inline_keyboard
    return {button.callback_data: button.text for row in rows for button in row}


class FakeCall:
  def __init__(self, data):
    self.data = data
    self.message = FakeMessage()
    self.alerts: list[str] = []

  async def answer(self, text=None, show_alert=False):
    self.alerts.append(text)


class FakeAdminBroker:
  def __init__(self, accounts, rotates=True):
    self.accounts = accounts
    self.rotates = rotates
    self.rotated: list[str] = []

  async def admin_list_accounts(self):
    return self.accounts

  async def admin_rotate_token(self, account_uuid):
    self.rotated.append(account_uuid)
    if not self.rotates:
      return None
    account = next(a for a in self.accounts if a["id"] == account_uuid)
    keys = ("account_id", "market", "gateway")
    return {**{key: account[key] for key in keys}, "link_token": "new-tok"}


async def _run(broker, arg=None) -> FakeMessage:
  message = FakeMessage()
  await cmd_rotate(message, CommandObject(command="admin_rotate", args=arg), broker)
  return message


async def test_bare_command_offers_every_account_by_uuid():
  message = await _run(FakeAdminBroker([ACCOUNT_A, ACCOUNT_B, ACCOUNT_C]))

  assert list(message.buttons) == [
    f"arotp:{account['id']}" for account in (ACCOUNT_A, ACCOUNT_B, ACCOUNT_C)
  ]
  # The two that share an id and a name can still be told apart.
  assert "FOREX/MT5" in message.buttons[f"arotp:{ACCOUNT_A['id']}"]
  assert "FOREX/?" in message.buttons[f"arotp:{ACCOUNT_B['id']}"]


async def test_a_unique_id_goes_straight_to_the_confirm_step():
  message = await _run(FakeAdminBroker([ACCOUNT_A, ACCOUNT_C]), "555")

  assert "CRYPTO/BINANCE" in message.answers[-1]
  assert "unlinked" in message.answers[-1]
  assert list(message.buttons) == [
    f"arot:{ACCOUNT_C['id']}:ok",
    f"arot:{ACCOUNT_C['id']}:no",
  ]


async def test_an_ambiguous_id_asks_which_account():
  broker = FakeAdminBroker([ACCOUNT_A, ACCOUNT_B, ACCOUNT_C])
  message = await _run(broker, "100234")

  assert "matches 2 accounts" in message.answers[-1]
  assert list(message.buttons) == [
    f"arotp:{ACCOUNT_A['id']}",
    f"arotp:{ACCOUNT_B['id']}",
  ]
  assert broker.rotated == []


async def test_an_unknown_id_offers_nothing_to_confirm():
  message = await _run(FakeAdminBroker([ACCOUNT_A]), "<b>nope")

  assert "No account found" in message.answers[-1]
  assert "&lt;b&gt;nope" in message.answers[-1]
  assert message.keyboards == [None]


@pytest.mark.parametrize("arg", [None, "555"])
async def test_a_failed_account_fetch_is_not_reported_as_no_account(arg):
  message = await _run(FakeAdminBroker(None), arg)
  assert "Failed to fetch account list" in message.answers[-1]


async def test_picking_then_confirming_rotates_the_picked_account_only():
  broker = FakeAdminBroker([ACCOUNT_A, ACCOUNT_B])
  pick = FakeCall(f"arotp:{ACCOUNT_B['id']}")
  await cb_rotate_pick(pick, broker)
  assert "FOREX/?" in pick.message.answers[-1]
  assert broker.rotated == []

  confirm = FakeCall(next(iter(pick.message.buttons)))
  await cb_rotate(confirm, broker)

  assert broker.rotated == [ACCOUNT_B["id"]]
  assert "new-tok" in confirm.message.answers[-1]


async def test_cancelling_rotates_nothing():
  broker = FakeAdminBroker([ACCOUNT_A])
  call = FakeCall(f"arot:{ACCOUNT_A['id']}:no")
  await cb_rotate(call, broker)
  assert broker.rotated == []
  assert call.message.answers == ["Cancelled."]


async def test_a_refused_rotation_is_reported():
  call = FakeCall(f"arot:{ACCOUNT_A['id']}:ok")
  await cb_rotate(call, FakeAdminBroker([ACCOUNT_A], rotates=False))
  assert "Token rotation failed" in call.message.answers[-1]


@pytest.mark.parametrize(
  ("handler", "data"),
  [(cb_rotate_pick, "arotp:100234"), (cb_rotate, "arot:100234:ok")],
)
async def test_a_button_from_before_the_uuids_has_expired(handler, data):
  broker = FakeAdminBroker([ACCOUNT_A, ACCOUNT_B])
  call = FakeCall(data)
  await handler(call, broker)
  assert broker.rotated == []
  assert call.message.answers == []
  assert "Expired" in call.alerts[-1]


# ── Only in a private chat ──────────────────────────────────────────


@pytest.mark.parametrize("chat_type", ["private", "group", "supergroup"])
@pytest.mark.parametrize(
  ("event_type", "content"),
  [
    ("message", "/admin_rotate 555"),
    ("message", "/admin_newaccount"),
    ("message", "/admin_invite_url"),
    ("message", "new-account-id"),
    ("callback_query", f"arotp:{ACCOUNT_C['id']}"),
    ("callback_query", f"arot:{ACCOUNT_C['id']}:ok"),
    ("callback_query", f"ainv:{ACCOUNT_C['id']}"),
    ("callback_query", "nacc:m:FOREX"),
    ("callback_query", "nacc:g:FOREX:MT5"),
  ],
)
async def test_steps_to_a_link_token_answer_only_in_a_private_chat(
  monkeypatch, chat_type, event_type, content
):
  """In a group every member could read the token and link themselves."""
  monkeypatch.setattr(settings, "TELEGRAM_ADMIN_IDS", "1")
  shown = AsyncMock()
  monkeypatch.setattr(Message, "answer", shown)
  monkeypatch.setattr(Message, "edit_text", shown)
  monkeypatch.setattr(CallbackQuery, "answer", AsyncMock())
  monkeypatch.setattr("app.handlers.admin._invite_url", AsyncMock(return_value="url"))
  broker = AsyncMock()
  account = {**ACCOUNT_C, "link_token": "tok"}
  broker.admin_list_accounts.return_value = [account]
  broker.admin_create_account.return_value = account
  broker.admin_rotate_token.return_value = account
  state = FSMContext(MemoryStorage(), StorageKey(bot_id=1, chat_id=1, user_id=1))
  if content == "new-account-id":
    await state.set_state(CreateAccount.waiting_for_account_id)
    await state.update_data(market="FOREX", gateway="MT5")
  admin = User(id=1, is_bot=False, first_name="Test")
  event = Message(
    message_id=1,
    date=1,
    chat=Chat(id=1 if chat_type == "private" else -1, type=chat_type),
    from_user=admin,
    text=content,
  )
  if event_type == "callback_query":
    event = CallbackQuery(
      id="1", from_user=admin, chat_instance="1", message=event, data=content
    )

  await router.propagate_event(
    event_type,
    event,
    bot=AsyncMock(),
    state=state,
    raw_state=await state.get_state(),
    broker_admin=broker,
  )

  private = chat_type == "private"
  assert shown.await_count == (1 if private else 0)
  assert bool(broker.mock_calls) is (
    private and content not in ("/admin_newaccount", "nacc:m:FOREX")
  )
