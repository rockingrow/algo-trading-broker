"""Tests for /admin_broadcast_reply_chats.

The list this command edits is the whole authorisation of the reader lookups,
so the cases that matter are the ones an operator can get wrong: the mapped
form a channel needs, and the explicit "turn it off" answer.
"""

from __future__ import annotations

from typing import Any, Optional

from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.memory import MemoryStorage, StorageKey

from app.handlers.admin import (
  cancel_admin_broadcast_reply_chats,
  cmd_admin_broadcast_reply_chats,
  receive_admin_broadcast_reply_chats,
)
from app.states import AdminBroadcastReplyChats


class FakeMessage:
  def __init__(self, text: str = ""):
    self.text = text
    self.answers: list[str] = []

  async def answer(self, text: str, reply_markup: Any = None, **kwargs: Any) -> None:
    self.answers.append(text)

  @property
  def last(self) -> str:
    return self.answers[-1]


class FakeAdminBroker:
  def __init__(
    self,
    current: Optional[dict[str, Any]] = None,
    set_result: Optional[dict[str, Any]] = None,
  ):
    self._current = current
    self._set_result = set_result
    self.set_calls: list[list[str]] = []

  async def get_broadcast_reply_chat_ids(self):
    return self._current

  async def set_broadcast_reply_chat_ids(self, chat_ids: list[str]):
    self.set_calls.append(chat_ids)
    return self._set_result


def _state() -> FSMContext:
  return FSMContext(
    storage=MemoryStorage(), key=StorageKey(bot_id=1, chat_id=1, user_id=1)
  )


async def test_the_prompt_shows_the_current_list():
  message = FakeMessage()
  state = _state()
  await cmd_admin_broadcast_reply_chats(
    message, state, FakeAdminBroker({"value": "-1002222=-1001111"})
  )
  assert "-1002222=-1001111" in message.last
  assert await state.get_state() == AdminBroadcastReplyChats.waiting_for_chat_ids


async def test_an_empty_list_reads_as_off():
  message = FakeMessage()
  await cmd_admin_broadcast_reply_chats(
    message, _state(), FakeAdminBroker({"value": ""})
  )
  assert "replies off" in message.last


async def test_a_broker_that_cannot_be_read_leaves_the_state_alone():
  message = FakeMessage()
  state = _state()
  await cmd_admin_broadcast_reply_chats(message, state, FakeAdminBroker(None))
  assert await state.get_state() is None
  assert "Failed to fetch" in message.last


async def test_a_mapped_entry_is_submitted_as_typed():
  broker = FakeAdminBroker(set_result={"value": "-1002222=-1001111"})
  message = FakeMessage("-1002222=-1001111")
  await receive_admin_broadcast_reply_chats(message, _state(), broker)
  assert broker.set_calls == [["-1002222=-1001111"]]
  assert "-1002222=-1001111" in message.last


async def test_several_chats_are_split_and_trimmed():
  broker = FakeAdminBroker(set_result={"value": "-1001111,-1003333"})
  await receive_admin_broadcast_reply_chats(
    FakeMessage(" -1001111 , -1003333 "), _state(), broker
  )
  assert broker.set_calls == [["-1001111", "-1003333"]]


async def test_a_dash_turns_the_lookups_off():
  broker = FakeAdminBroker(set_result={"value": ""})
  message = FakeMessage("-")
  await receive_admin_broadcast_reply_chats(message, _state(), broker)
  assert broker.set_calls == [[]]
  assert "replies off" in message.last


async def test_a_failed_write_says_how_to_retry():
  broker = FakeAdminBroker(set_result=None)
  message = FakeMessage("-1001111")
  await receive_admin_broadcast_reply_chats(message, _state(), broker)
  assert "/admin_broadcast_reply_chats" in message.last


async def test_cancel_clears_the_state():
  state = _state()
  await state.set_state(AdminBroadcastReplyChats.waiting_for_chat_ids)
  message = FakeMessage()
  await cancel_admin_broadcast_reply_chats(message, state)
  assert await state.get_state() is None
  assert message.last == "Cancelled."
