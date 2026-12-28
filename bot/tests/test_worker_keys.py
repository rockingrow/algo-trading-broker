"""Tests for the /admin_worker_* commands.

What matters here: a key only ever goes into a private chat, "all strategies" is
never assumed, and a revoke says plainly when positions are still open or the
worker has not been cut off.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, Optional
from unittest.mock import AsyncMock

import pytest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.memory import MemoryStorage, StorageKey
from aiogram.types import Chat, Message, User

from app.config import settings
from app.handlers import worker_keys as handlers
from app.services.broker_client import BrokerAnswer
from app.states import AdminWorkerStrategies

KEY = "11111111-2222-4333-8444-55555555abcd"


def _worker(name="tung", **overrides) -> dict[str, Any]:
  return {
    "id": f"id-{name}",
    "name": name,
    "key_last4": "abcd",
    "strategies": ["gold"],
    "market": "FOREX",
    "gateway": "MT5",
    "account_id": "123",
    "status": "online",
    "connections": 2,
    "shared_key_suspected": False,
    "open_strategies": [],
    "unfollowed_strategies": [],
    "last_connected_at": "2026-12-24T00:00:00Z",
    **overrides,
  }


class FakeBroker:
  def __init__(self, *workers: dict[str, Any], in_force: bool = True):
    self.workers = list(workers)
    self.in_force = in_force
    self.issued: list[tuple] = []
    self.changed: list[tuple] = []
    self.revoked: list[list[str]] = []
    self.flats: list[dict] = []
    self.refusal: Optional[BrokerAnswer] = None
    self.disconnected = True

  def _listing(self, workers):
    return BrokerAnswer({"workers": workers, "in_force": self.in_force})

  async def list_workers(self):
    return self._listing(self.workers)

  async def match_workers(self, selector):
    return self._listing(
      [
        worker
        for worker in self.workers
        if selector in ("all", worker["name"], worker["key_last4"])
      ]
    )

  async def issue_worker_key(self, name, strategies):
    self.issued.append((name, strategies))
    return self.refusal or BrokerAnswer(
      {
        "name": name,
        "key": KEY,
        "strategies": strategies,
        "nats_url": "tls://broker.example:8443",
        "in_force": self.in_force,
      }
    )

  async def set_worker_strategies(self, name, strategies):
    self.changed.append((name, strategies))
    worker = next(worker for worker in self.workers if worker["name"] == name)
    return self.refusal or BrokerAnswer({**worker, "strategies": strategies})

  async def revoke_workers(self, ids):
    self.revoked.append(ids)
    names = [worker["name"] for worker in self.workers if worker["id"] in ids]
    return BrokerAnswer(
      {"names": names, "disconnected": self.disconnected, "problem": "no answer"}
    )

  async def admin_flat(self, **scope):
    self.flats.append(scope)
    return {}

  async def get_notification_timezone(self):
    return None


class FakeMessage:
  def __init__(self, text: str = ""):
    self.text = text
    self.answers: list[tuple[str, Any]] = []
    self.edits: list[str] = []
    self.keyboard: Any = None
    self.deleted = False

  async def answer(self, text, reply_markup=None, **_):
    self.answers.append((text, reply_markup))
    self.keyboard = reply_markup

  async def edit_text(self, text, reply_markup=None, **_):
    self.edits.append(text)
    self.keyboard = reply_markup

  async def edit_reply_markup(self, reply_markup=None):
    pass

  async def delete(self):
    self.deleted = True

  @property
  def last(self) -> str:
    return self.answers[-1][0]

  @property
  def buttons(self) -> list[str]:
    rows = self.keyboard.inline_keyboard
    return [button.callback_data for row in rows for button in row]


class FakeCall:
  def __init__(self, data: str):
    self.data = data
    self.message = FakeMessage()
    self.alerts: list[str] = []

  async def answer(self, text=None, show_alert=False):
    if text:
      self.alerts.append(text)


@pytest.fixture
def state() -> FSMContext:
  return FSMContext(
    storage=MemoryStorage(), key=StorageKey(bot_id=1, chat_id=1, user_id=1)
  )


def _args(text: Optional[str]):
  return SimpleNamespace(args=text)


@pytest.mark.parametrize("chat_type", ["private", "group", "supergroup"])
async def test_a_key_is_only_ever_shown_in_a_private_chat(
  state, monkeypatch, chat_type
):
  monkeypatch.setattr(settings, "TELEGRAM_ADMIN_IDS", "1")
  answer = AsyncMock()
  monkeypatch.setattr(Message, "answer", answer)
  broker = FakeBroker()
  incoming = Message(
    message_id=1,
    date=1,
    chat=Chat(id=1 if chat_type == "private" else -1, type=chat_type),
    from_user=User(id=1, is_bot=False, first_name="Test"),
    text="/admin_worker_add tung gold",
  )
  await handlers.router.propagate_event(
    "message",
    incoming,
    bot=AsyncMock(),
    state=state,
    raw_state=None,
    broker_admin=broker,
  )

  assert bool(broker.issued) is (chat_type == "private")
  assert answer.await_count == (1 if chat_type == "private" else 0)


@pytest.mark.parametrize(
  ("typed", "expected"),
  [
    ("gold,btc", ["gold", "btc"]),
    ("gold, btc", ["gold", "btc"]),
    ("all", None),
    ("ALL", None),
    ("none", []),
  ],
)
async def test_add_with_strategies_answers_with_lines_to_paste(state, typed, expected):
  broker, message = FakeBroker(), FakeMessage()
  await handlers.cmd_worker_add(message, _args(f"tung {typed}"), state, broker)

  assert broker.issued == [("tung", expected)]
  for line in (
    "NATS_URL=tls://broker.example:8443",
    "NATS_USER=tung",
    f"NATS_TOKEN={KEY}",
  ):
    assert line in message.last
  assert "NATS_SUBJECTS" not in message.last

  call = FakeCall(message.buttons[0])
  await handlers.cb_delete_key_message(call)
  assert call.message.deleted


async def test_add_without_strategies_asks_and_issues_nothing_yet(state):
  broker, message = FakeBroker(), FakeMessage()
  await handlers.cmd_worker_add(message, _args("tung"), state, broker)
  assert broker.issued == [] and message.buttons == ["wkv:all", "wkv:none"]

  call = FakeCall("wkv:all")
  await handlers.cb_strategies_button(call, state, broker)
  assert broker.issued == [("tung", None)]
  # The question is spent: another tap finds no state to act on.
  assert await state.get_state() is None


async def test_a_refused_list_can_be_corrected(state):
  broker = FakeBroker()
  await handlers.cmd_worker_add(FakeMessage(), _args("tung"), state, broker)
  broker.refusal = BrokerAnswer(None, "'ADMIN' is a system subject")
  message = FakeMessage("ADMIN")
  await handlers.receive_strategies(message, state, broker)
  assert "system subject" in message.last
  assert await state.get_state() == AdminWorkerStrategies.waiting_for_strategies

  empty = FakeMessage(" , ")
  await handlers.receive_strategies(empty, state, broker)
  assert len(broker.issued) == 1  # a stray comma is not "none"

  broker.refusal = None
  await handlers.receive_strategies(FakeMessage("gold"), state, broker)
  assert broker.issued[-1] == ("tung", ["gold"])
  assert await state.get_state() is None


async def test_changing_strategies_names_the_positions_left_behind(state):
  broker = FakeBroker(_worker(open_strategies=["gold", "gold", "btc"]))
  message = FakeMessage()
  await handlers.cmd_worker_strategies(message, _args("tung btc"), state, broker)

  assert broker.changed == [("tung", ["btc"])]
  assert "gold: 2 open" in message.last and "btc: 1" not in message.last
  assert "TP/SL/FLAT" in message.last


async def test_strategies_without_a_name_lets_the_admin_pick(state):
  broker, message = FakeBroker(_worker(), _worker("bob")), FakeMessage()
  await handlers.cmd_worker_strategies(message, _args(None), state, broker)
  assert message.buttons == ["wks:id-tung", "wks:id-bob"]

  call = FakeCall("wks:id-bob")
  await handlers.cb_pick_for_strategies(call, state, broker)
  assert "Now: gold" in call.message.last
  assert (await state.get_data()) == {"name": "bob", "is_new": False}


async def test_the_list_shows_status_and_what_looks_wrong():
  broker = FakeBroker(
    _worker(),
    _worker("bob", status="offline", strategies=None),
    _worker("new", status="unactivated", account_id=None, strategies=[]),
    _worker("twice", connections=4, shared_key_suspected=True),
    in_force=False,
  )
  message = FakeMessage()
  await handlers.cmd_worker_list(message, broker)

  text = message.last
  assert "FOREX-MT5-123" in text and "…abcd" in text
  assert "offline, last connected" in text and "all strategies" in text
  assert "unactivated" in text and "no account yet" in text
  assert "4 connections instead of 2" in text
  assert "shared token" in text


async def test_positions_on_strategies_it_was_not_given_stand_out(state):
  claimed = _worker(open_strategies=["gold", "btc"], unfollowed_strategies=["btc"])
  broker, message = FakeBroker(claimed), FakeMessage()
  await handlers.cmd_worker_list(message, broker)
  assert "not given: btc" in message.last

  # Nor does the bot promise their exits when the list changes.
  await handlers.cmd_worker_strategies(message, _args("tung fx"), state, broker)
  assert "gold: 1 open" in message.last and "btc" not in message.last


async def test_long_strategy_lists_fit_into_one_message():
  names = [f"{number:02}".ljust(100, "X") for number in range(60)]
  broker = FakeBroker(*(_worker(f"w{n:02}", strategies=names) for n in range(30)))
  message = FakeMessage()
  await handlers.cmd_worker_list(message, broker)
  assert len(message.last) <= 4096 and "and 57 more" in message.last

  await handlers._ask_strategies(message, AsyncMock(), "w00", broker.workers[0])
  assert len(message.last) <= 4096 and "and 35 more" in message.last


async def test_revoke_warns_about_open_positions_and_offers_flat_first():
  broker = FakeBroker(_worker(open_strategies=["gold"]), _worker("bob"))
  message = FakeMessage()
  await handlers.cmd_worker_revoke(message, _args("tung"), broker)
  assert broker.revoked == []
  assert "1 open position" in message.last
  assert message.buttons == [f"wkx:id-tung:{what}" for what in ("go", "flat", "no")]

  flat = FakeCall("wkx:id-tung:flat")
  await handlers.cb_revoke_decision(flat, broker)
  assert broker.flats == [{"account_id": "123", "market": "FOREX", "gateway": "MT5"}]
  assert broker.revoked == [] and "Nothing is revoked yet" in flat.message.edits[-1]

  cancel = FakeCall("wkx:id-tung:no")
  await handlers.cb_revoke_decision(cancel, broker)
  assert broker.revoked == []

  go = FakeCall("wkx:id-tung:go")
  await handlers.cb_revoke_decision(go, broker)
  assert broker.revoked == [["id-tung"]]
  assert "Revoked and disconnected" in go.message.edits[-1]


async def test_revoke_all_and_an_ambiguous_tail():
  broker = FakeBroker(_worker(), _worker("bob"))
  message = FakeMessage()
  await handlers.cmd_worker_revoke(message, _args("abcd"), broker)
  assert message.buttons == ["wkr:id-tung", "wkr:id-bob"]

  await handlers.cmd_worker_revoke(message, _args("all"), broker)
  go, cancel = message.buttons
  assert go.startswith("wkx:all-") and cancel.endswith(":no")
  await handlers.cb_revoke_decision(FakeCall(go), broker)
  assert broker.revoked == [["id-tung", "id-bob"]]


@pytest.mark.parametrize("decision", ["go", "flat"])
async def test_an_old_revoke_all_prompt_asks_again_when_the_workers_changed(decision):
  broker = FakeBroker(_worker(open_strategies=["gold"]))
  message = FakeMessage()
  await handlers.cmd_worker_revoke(message, _args("all"), broker)
  button = next(data for data in message.buttons if data.endswith(decision))
  broker.workers.append(_worker("bob", open_strategies=["btc"]))

  call = FakeCall(button)
  await handlers.cb_revoke_decision(call, broker)
  assert broker.revoked == [] and broker.flats == []
  # The same message now names both, and its buttons are for both.
  assert "bob" in call.message.edits[-1]
  assert button not in call.message.buttons

  again = next(data for data in call.message.buttons if data.endswith(decision))
  await handlers.cb_revoke_decision(FakeCall(again), broker)
  assert len(broker.revoked[0] if decision == "go" else broker.flats) == 2


async def test_a_revoke_all_button_from_before_the_digest_only_asks():
  broker = FakeBroker(_worker())
  await handlers.cb_revoke_decision(FakeCall("wkx:all:go"), broker)
  assert broker.revoked == []


async def test_a_worker_not_cut_off_yet_is_not_called_disconnected():
  broker = FakeBroker(_worker())
  broker.disconnected = False
  call = FakeCall("wkx:id-tung:go")
  await handlers.cb_revoke_decision(call, broker)

  assert "not disconnected yet" in call.message.edits[-1]


async def test_a_lost_answer_is_not_reported_as_nothing_done(state):
  broker, message = FakeBroker(), FakeMessage()
  broker.refusal = BrokerAnswer(None, "no answer from the broker", unsure=True)
  await handlers.cmd_worker_add(message, _args("tung all"), state, broker)

  assert "may have been carried out" in message.last


def test_callback_data_fits_telegrams_limit():
  row_id = "11111111-2222-4333-8444-555555555555"
  every = handlers._all_target([_worker()] * 200)
  buttons = (f"wkx:{row_id}:flat", f"wkx:{every}:flat", f"wkr:{row_id}")
  assert max(map(len, buttons)) <= 64
