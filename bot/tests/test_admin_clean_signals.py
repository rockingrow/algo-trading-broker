"""Tests for /admin_clean_signals: the scope buttons, the confirmation and the
progress message, and the two broker calls behind them.

Cutting a message down to its line cannot be undone, so most of what is covered
is what must *not* start a run: a cancel, a second tap, a Confirm button from an
older message, a scope with nothing in it.
"""

from __future__ import annotations

import time
from typing import Any, Optional

import httpx
import pytest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.memory import MemoryStorage, StorageKey

from app.handlers import admin as admin_handlers
from app.handlers.admin import (
  cb_clean,
  cb_clean_pick,
  cb_clean_status,
  cmd_clean_signals,
  router,
)
from app.filters.is_admin import IsAdmin
from app.services.broker_client import BrokerClientAdmin, CleanStart

COUNTED_AT = "2026-12-17T09:00:00Z"


def _overview(
  run: Optional[dict[str, Any]] = None,
  unconfirmed: int = 0,
  trades_per_run: int = 500,
):
  return {
    "counted_at": COUNTED_AT,
    "trades_per_run": trades_per_run,
    "scopes": {
      "CLOSED": {"trades": 10, "messages": 41, "unconfirmed": unconfirmed},
      "ALL": {"trades": 13, "messages": 48, "unconfirmed": unconfirmed},
    },
    "run": run,
  }


def _run(state: str = "RUNNING", **overrides) -> dict[str, Any]:
  run = {
    "scope": "CLOSED",
    "state": state,
    "trades": 10,
    "processed": 4,
    "collapsed": 17,
    "failed": 0,
  }
  run.update(overrides)
  return run


class FakeMessage:
  def __init__(self, message_id: int = 500):
    self.message_id = message_id
    self.answers: list[tuple[str, Any]] = []
    self.edits: list[tuple[str, Any]] = []

  async def answer(self, text: str, reply_markup: Any = None) -> None:
    self.answers.append((text, reply_markup))

  async def edit_text(self, text: str, reply_markup: Any = None) -> None:
    self.edits.append((text, reply_markup))


class FakeCall:
  def __init__(self, data: str, message: Optional[FakeMessage] = None):
    self.data = data
    self.message = message or FakeMessage()
    self.alerts: list[Optional[str]] = []

  async def answer(self, text: Optional[str] = None, show_alert: bool = False) -> None:
    self.alerts.append(text)


class FakeAdminBroker:
  def __init__(
    self,
    overview: Optional[dict[str, Any]] = None,
    start: CleanStart = CleanStart(None, "not scripted"),
  ):
    self.overview = overview
    self.start = start
    self.started: list[str] = []
    self.cutoffs: list[Optional[str]] = []

  async def get_broadcast_messages(self):
    return self.overview

  async def start_broadcast_clean(self, scope: str, created_before=None):
    self.started.append(scope)
    self.cutoffs.append(created_before)
    return self.start


@pytest.fixture
def state() -> FSMContext:
  return FSMContext(
    storage=MemoryStorage(), key=StorageKey(bot_id=1, chat_id=1, user_id=1)
  )


def _buttons(markup) -> list[str]:
  return [button.callback_data for row in markup.inline_keyboard for button in row]


async def _picked(state: FSMContext, scope: str = "CLOSED") -> FakeMessage:
  """The confirmation for *scope* is on screen; returns the message asking."""
  call = FakeCall(f"aclean:pick:{scope}")
  await cb_clean_pick(call, state, FakeAdminBroker(_overview()))
  return call.message


# ── The command ─────────────────────────────────────────────────────


async def test_the_command_shows_what_is_left_and_the_three_scopes(state):
  message = FakeMessage()

  await cmd_clean_signals(message, state, FakeAdminBroker(_overview()))

  text, markup = message.answers[-1]
  assert "CLOSED: <b>41</b> message(s) of 10 trade(s)" in text
  assert "ALL: <b>48</b> message(s) of 13 trade(s)" in text
  assert "by hand" not in text
  # Safest scope first, and none for the running trades on their own.
  assert _buttons(markup) == [
    "aclean:pick:CLOSED",
    "aclean:pick:ALL",
    "aclean:cancel",
  ]


async def test_messages_that_cannot_be_edited_are_pointed_out(state):
  message = FakeMessage()

  await cmd_clean_signals(message, state, FakeAdminBroker(_overview(unconfirmed=2)))

  assert "2 more may be posted" in message.answers[-1][0]


async def test_a_run_in_progress_is_shown_instead_of_the_scopes(state):
  message = FakeMessage()

  await cmd_clean_signals(message, state, FakeAdminBroker(_overview(run=_run())))

  text, markup = message.answers[-1]
  assert "Collapsing signal messages" in text
  assert "<b>4/10</b>" in text
  assert _buttons(markup) == ["aclean:status"]


async def test_a_finished_run_does_not_block_a_new_one(state):
  message = FakeMessage()
  overview = _overview(run=_run("FINISHED", processed=10))

  await cmd_clean_signals(message, state, FakeAdminBroker(overview))

  assert "aclean:pick:ALL" in _buttons(message.answers[-1][1])


async def test_an_unreachable_broker_offers_no_buttons(state):
  message = FakeMessage()

  await cmd_clean_signals(message, state, FakeAdminBroker(None))

  text, markup = message.answers[-1]
  assert "Couldn't count" in text
  assert markup is None


# ── Picking a scope ─────────────────────────────────────────────────


@pytest.mark.parametrize(
  ("scope", "expected"),
  [
    (
      "ALL",
      "Cut <b>48</b> message(s) of <b>13</b> trade(s), running and closed down to "
      "one line",
    ),
    (
      "CLOSED",
      "Cut <b>41</b> message(s) of <b>10</b> closed trade(s) down to one line",
    ),
  ],
)
async def test_picking_a_scope_asks_for_confirmation_with_its_numbers(
  state, scope, expected
):
  call = FakeCall(f"aclean:pick:{scope}")
  broker = FakeAdminBroker(_overview())

  await cb_clean_pick(call, state, broker)

  text, markup = call.message.edits[-1]
  assert expected in text
  assert "can't be undone" in text
  assert "no position is closed" in text
  assert "Charts are removed from Rich Messages" in text
  assert "Older photo messages keep their pictures" in text
  assert _buttons(markup) == ["aclean:confirm", "aclean:cancel"]
  assert broker.started == []


async def test_only_the_all_confirmation_warns_about_the_running_trades(state):
  """``ALL`` is the only scope that stops a live trade updating."""
  everything = FakeCall("aclean:pick:ALL")
  closed = FakeCall("aclean:pick:CLOSED")

  await cb_clean_pick(everything, state, FakeAdminBroker(_overview()))
  await cb_clean_pick(closed, state, FakeAdminBroker(_overview()))

  assert "still running are included" in everything.message.edits[-1][0]
  assert "still running" not in closed.message.edits[-1][0]


async def test_a_scope_with_nothing_in_it_is_not_offered_for_confirmation(state):
  overview = _overview()
  overview["scopes"]["CLOSED"] = {"trades": 0, "messages": 0, "unconfirmed": 0}
  call = FakeCall("aclean:pick:CLOSED")

  await cb_clean_pick(call, state, FakeAdminBroker(overview))

  assert call.message.edits == []
  assert call.alerts == ["Nothing to collapse for CLOSED."]
  assert not (await state.get_data()).get("aclean_scope")


# ``OPENED`` was a scope of its own before: a button left over in an old
# message must not be taken for one of the two that remain.
@pytest.mark.parametrize("scope", ["EVERYTHING", "OPENED"])
async def test_an_unknown_scope_in_the_callback_is_ignored(state, scope):
  call = FakeCall(f"aclean:pick:{scope}")

  await cb_clean_pick(call, state, FakeAdminBroker(_overview()))

  assert call.message.edits == []
  assert not (await state.get_data()).get("aclean_scope")


async def test_a_pick_the_broker_cannot_count_asks_nothing(state):
  call = FakeCall("aclean:pick:ALL")

  await cb_clean_pick(call, state, FakeAdminBroker(None))

  assert call.message.edits == []
  assert "Couldn't reach" in call.alerts[-1]


# ── Confirming ──────────────────────────────────────────────────────


@pytest.mark.parametrize("scope", ["ALL", "CLOSED"])
async def test_confirm_starts_the_run_for_the_picked_scope(state, scope):
  message = await _picked(state, scope)
  broker = FakeAdminBroker(
    start=CleanStart(_run(scope=scope, processed=0, collapsed=0))
  )

  await cb_clean(FakeCall("aclean:confirm", message), state, broker)

  assert broker.started == [scope]
  text, markup = message.edits[-1]
  assert "Collapsing signal messages" in text
  assert f"<code>{scope}</code>" in text
  assert _buttons(markup) == ["aclean:status"]


async def test_the_run_collapses_only_what_the_operator_was_shown(state):
  """The broker's own count time goes back as the run's cutoff.

  Without it a confirmation answered later would cover whatever has been
  broadcast since — for ``ALL``, trades that were not even open when the
  question was asked.
  """
  message = await _picked(state, "ALL")
  broker = FakeAdminBroker(start=CleanStart(_run(scope="ALL")))

  await cb_clean(FakeCall("aclean:confirm", message), state, broker)

  assert broker.cutoffs == [COUNTED_AT]


async def test_a_confirmation_left_sitting_too_long_starts_nothing(state, monkeypatch):
  """The number on screen is a snapshot, and a collapse cannot be undone."""
  message = await _picked(state)
  broker = FakeAdminBroker(start=CleanStart(_run()))
  # Captured first: the handler's ``time`` is the module itself, so a lambda
  # calling ``time.monotonic()`` would call the replacement.
  clock = time.monotonic
  monkeypatch.setattr(admin_handlers.time, "monotonic", lambda: clock() + 3600)

  await cb_clean(FakeCall("aclean:confirm", message), state, broker)

  assert broker.started == []
  assert "out of date" in message.edits[-1][0]


async def test_an_answer_that_never_came_is_not_reported_as_nothing_done(state):
  """The broker may be editing right now — say so, and offer a refresh."""
  message = await _picked(state)
  broker = FakeAdminBroker(
    start=CleanStart(None, "the broker did not answer in time", unsure=True)
  )

  await cb_clean(FakeCall("aclean:confirm", message), state, broker)

  text, markup = message.edits[-1]
  assert "Couldn't tell whether the clean started" in text
  assert _buttons(markup) == ["aclean:status"]


async def test_the_confirmation_says_when_one_run_will_not_cover_it_all(state):
  """Said before the tap: the count above it is what is in Telegram, and only
  part of it goes this time."""
  call = FakeCall("aclean:pick:ALL")
  await cb_clean_pick(call, state, FakeAdminBroker(_overview(trades_per_run=5)))

  text = call.message.edits[-1][0]
  # The question names what this run collapses; the totals follow it.
  assert "Cut the messages of the oldest <b>5</b> trade(s)" in text
  assert "<b>13</b> trade(s), running and closed with <b>48</b> message(s)" in text
  assert "has to be run again" in text


async def test_the_confirmation_says_nothing_of_a_limit_it_stays_under(state):
  message = await _picked(state, "ALL")

  assert "oldest" not in message.edits[-1][0]


async def test_a_capped_run_asks_to_be_run_again(state):
  message = await _picked(state)
  broker = FakeAdminBroker(
    start=CleanStart(_run(state="FINISHED", capped=True, processed=5, trades=5))
  )

  await cb_clean(FakeCall("aclean:confirm", message), state, broker)

  text = message.edits[-1][0]
  assert "oldest <b>5</b> trade(s) only" in text
  assert "Run /admin_clean_signals again" in text


async def test_a_second_tap_on_confirm_starts_nothing(state):
  message = await _picked(state)
  broker = FakeAdminBroker(start=CleanStart(_run()))
  await cb_clean(FakeCall("aclean:confirm", message), state, broker)

  second = FakeCall("aclean:confirm", message)
  await cb_clean(second, state, broker)

  assert broker.started == ["CLOSED"]
  assert "Expired" in second.alerts[-1]


async def test_a_confirm_button_from_an_older_message_starts_nothing(state):
  await _picked(state)
  broker = FakeAdminBroker(start=CleanStart(_run()))
  stale = FakeCall("aclean:confirm", FakeMessage(message_id=12))

  await cb_clean(stale, state, broker)

  assert broker.started == []
  assert stale.message.edits == []
  assert "Expired" in stale.alerts[-1]


async def test_confirm_without_a_picked_scope_starts_nothing(state):
  broker = FakeAdminBroker(start=(_run(), None))

  await cb_clean(FakeCall("aclean:confirm"), state, broker)

  assert broker.started == []


async def test_cancel_starts_nothing_and_spends_the_pick(state):
  message = await _picked(state)
  broker = FakeAdminBroker(start=(_run(), None))

  await cb_clean(FakeCall("aclean:cancel", message), state, broker)
  await cb_clean(FakeCall("aclean:confirm", message), state, broker)

  assert broker.started == []
  assert message.edits[-1] == ("Cancelled.", None)


async def test_running_the_command_again_spends_an_unanswered_pick(state):
  message = await _picked(state)
  broker = FakeAdminBroker(_overview(), start=(_run(), None))

  await cmd_clean_signals(FakeMessage(), state, broker)
  await cb_clean(FakeCall("aclean:confirm", message), state, broker)

  assert broker.started == []


async def test_a_refused_start_says_why(state):
  message = await _picked(state)
  broker = FakeAdminBroker(start=CleanStart(None, "a clean run is already in progress"))

  await cb_clean(FakeCall("aclean:confirm", message), state, broker)

  assert "Not started: a clean run is already in progress" in message.edits[-1][0]


# ── Progress ────────────────────────────────────────────────────────


async def test_refresh_keeps_the_button_while_the_run_goes():
  call = FakeCall("aclean:status")

  await cb_clean_status(call, FakeAdminBroker(_overview(run=_run(processed=7))))

  text, markup = call.message.edits[-1]
  assert "<b>7/10</b>" in text
  assert _buttons(markup) == ["aclean:status"]


async def test_refresh_after_the_run_shows_the_result_without_a_button():
  call = FakeCall("aclean:status")
  run = _run("FINISHED", processed=10, collapsed=41)

  await cb_clean_status(call, FakeAdminBroker(_overview(run=run)))

  text, markup = call.message.edits[-1]
  assert "Signal messages collapsed" in text
  assert "<b>41</b> message(s)" in text
  assert "again" not in text
  assert markup is None


@pytest.mark.parametrize(
  ("run", "expected"),
  [
    (_run("FINISHED", processed=10, failed=1), "Run /admin_clean_signals again"),
    (_run("FAILED", failed=5), "The clean stopped early"),
    (_run("STOPPED"), "The clean was interrupted"),
  ],
  ids=["some-failed", "gave-up", "interrupted"],
)
async def test_a_run_that_left_messages_behind_says_so(run, expected):
  call = FakeCall("aclean:status")

  await cb_clean_status(call, FakeAdminBroker(_overview(run=run)))

  assert expected in call.message.edits[-1][0]


async def test_refresh_after_a_broker_restart_says_the_run_is_gone():
  call = FakeCall("aclean:status")

  await cb_clean_status(call, FakeAdminBroker(_overview()))

  assert "no longer has this run" in call.message.edits[-1][0]


async def test_refresh_with_the_broker_unreachable_leaves_the_message():
  call = FakeCall("aclean:status")

  await cb_clean_status(call, FakeAdminBroker(None))

  assert call.message.edits == []
  assert "Couldn't reach" in call.alerts[-1]


# ── Who may tap these ───────────────────────────────────────────────


@pytest.mark.parametrize("observer", ["message", "callback_query"])
def test_the_command_and_its_buttons_sit_behind_the_admin_filter(observer):
  filters = router.observers[observer]._handler.filters or []
  assert any(isinstance(f.callback, IsAdmin) for f in filters)


# ── The broker client ───────────────────────────────────────────────


def _client(handler) -> BrokerClientAdmin:
  return BrokerClientAdmin(
    "http://broker", "key", transport=httpx.MockTransport(handler)
  )


async def test_client_reads_the_overview():
  seen: list[httpx.Request] = []

  def handler(request: httpx.Request) -> httpx.Response:
    seen.append(request)
    return httpx.Response(200, json=_overview())

  client = _client(handler)

  assert await client.get_broadcast_messages() == _overview()
  assert [(r.method, r.url.path) for r in seen] == [
    ("GET", "/admin/broadcast-messages")
  ]


async def test_client_starts_a_run():
  seen: list[httpx.Request] = []

  def handler(request: httpx.Request) -> httpx.Response:
    seen.append(request)
    return httpx.Response(202, json=_run())

  client = _client(handler)

  assert await client.start_broadcast_clean("CLOSED", COUNTED_AT) == CleanStart(_run())
  assert seen[0].url.path == "/admin/broadcast-messages/clean"
  assert seen[0].content == (
    b'{"scope":"CLOSED","created_before":"2026-12-17T09:00:00Z"}'
  )

  # Without a cutoff the field is left out, not sent as null.
  assert await client.start_broadcast_clean("CLOSED") == CleanStart(_run())
  assert seen[1].content == b'{"scope":"CLOSED"}'


@pytest.mark.parametrize(
  ("response", "reason"),
  [
    (
      httpx.Response(409, json={"detail": "A clean run is already in progress"}),
      "A clean run is already in progress",
    ),
    (httpx.Response(409, json={}), "the broker refused"),
    (httpx.Response(503, json={"detail": "db"}), "the broker answered 503"),
  ],
  ids=["already-running", "conflict-without-detail", "server-error"],
)
async def test_client_reports_why_a_run_did_not_start(response, reason):
  client = _client(lambda request: response)

  assert await client.start_broadcast_clean("ALL") == CleanStart(None, reason)


async def test_client_reports_an_unreachable_broker():
  """Nothing left the bot, so nothing was started — said plainly."""

  def handler(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("refused", request=request)

  client = _client(handler)

  assert await client.start_broadcast_clean("ALL") == CleanStart(
    None, "the broker could not be reached"
  )


async def test_client_is_unsure_when_only_the_answer_went_missing():
  """A read timeout: the broker has the request and may be editing already."""

  def handler(request: httpx.Request) -> httpx.Response:
    raise httpx.ReadTimeout("too slow", request=request)

  client = _client(handler)
  started = await client.start_broadcast_clean("ALL")

  assert started.run is None
  assert started.unsure is True
