"""Tests for the /admin_closed_expiry and /admin_closed_ttl handlers.

Both take their value as the command argument and show the current one without
it, so what is covered here is the parsing, the bounds that are answered before
the broker is called, and what the admin reads back.
"""

from __future__ import annotations

from typing import Any, Optional

import pytest
from aiogram.filters.command import CommandObject

from app.handlers.admin import cmd_closed_expiry, cmd_closed_ttl


class FakeMessage:
  def __init__(self):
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
    self.expiry_calls: list[bool] = []
    self.ttl_calls: list[int] = []

  async def get_closed_message_expiry(self) -> Optional[dict[str, Any]]:
    return self._current

  async def set_closed_message_expiry(self, enabled: bool) -> Optional[dict[str, Any]]:
    self.expiry_calls.append(enabled)
    return self._set_result

  async def get_closed_message_ttl(self) -> Optional[dict[str, Any]]:
    return self._current

  async def set_closed_message_ttl(self, seconds: int) -> Optional[dict[str, Any]]:
    self.ttl_calls.append(seconds)
    return self._set_result


def _cmd(name: str, args: Optional[str]) -> CommandObject:
  return CommandObject(command=name, args=args)


async def _expiry(args: Optional[str], broker: FakeAdminBroker) -> str:
  message = FakeMessage()
  await cmd_closed_expiry(message, _cmd("admin_closed_expiry", args), broker)
  return message.last


async def _ttl(args: Optional[str], broker: FakeAdminBroker) -> str:
  message = FakeMessage()
  await cmd_closed_ttl(message, _cmd("admin_closed_ttl", args), broker)
  return message.last


# ── /admin_closed_expiry ────────────────────────────────────────────


async def test_expiry_without_an_argument_shows_the_state_and_usage():
  broker = FakeAdminBroker(current={"state": "ENABLED"})

  reply = await _expiry(None, broker)

  assert "ENABLED" in reply
  assert "/admin_closed_expiry enable" in reply
  assert "/admin_closed_expiry disable" in reply
  assert broker.expiry_calls == []


async def test_expiry_shows_unknown_when_the_broker_does_not_answer():
  assert "UNKNOWN" in await _expiry("", FakeAdminBroker())


@pytest.mark.parametrize(
  ("args", "enabled", "state"),
  [("enable", True, "ENABLED"), ("DISABLE", False, "DISABLED")],
)
async def test_expiry_sets_the_switch(args, enabled, state):
  broker = FakeAdminBroker(set_result={"state": state})

  reply = await _expiry(args, broker)

  assert broker.expiry_calls == [enabled]
  assert state in reply


async def test_expiry_rejects_anything_but_enable_or_disable():
  broker = FakeAdminBroker()

  reply = await _expiry("sometimes", broker)

  assert "enable" in reply and "disable" in reply
  assert broker.expiry_calls == []


async def test_expiry_reports_a_failed_update():
  assert "Failed" in await _expiry("disable", FakeAdminBroker())


# ── /admin_closed_ttl ───────────────────────────────────────────────


@pytest.mark.parametrize(
  ("value", "shown"),
  [
    ("259200", "259200s (3d)"),
    ("90061", "90061s (1d 1h 1m 1s)"),
    ("7200", "7200s (2h)"),
  ],
)
async def test_ttl_without_an_argument_shows_the_current_lifetime(value, shown):
  broker = FakeAdminBroker(current={"value": value})

  reply = await _ttl(None, broker)

  assert shown in reply
  assert broker.ttl_calls == []


async def test_ttl_shows_unknown_when_the_broker_does_not_answer():
  assert "UNKNOWN" in await _ttl(None, FakeAdminBroker())


@pytest.mark.parametrize(("args", "seconds"), [("86400", 86400), (" 60 ", 60)])
async def test_ttl_sets_the_lifetime(args, seconds):
  broker = FakeAdminBroker(set_result={"value": str(seconds)})

  reply = await _ttl(args, broker)

  assert broker.ttl_calls == [seconds]
  assert f"{seconds}s" in reply


@pytest.mark.parametrize(
  "args", ["0", "59", "-5", "3.5", "3d", "soon", "999999999999", "٦٠٠"]
)
async def test_ttl_rejects_what_the_broker_would_refuse(args):
  broker = FakeAdminBroker()

  reply = await _ttl(args, broker)

  assert "whole number of seconds" in reply
  assert broker.ttl_calls == []


async def test_ttl_says_how_many_closed_trades_it_reached():
  reply = await _ttl("86400", FakeAdminBroker(set_result={"rescheduled": 8}))

  assert "<b>8</b> closed trade(s) still waiting" in reply


async def test_ttl_claims_nothing_for_closed_trades_on_an_older_broker():
  reply = await _ttl("86400", FakeAdminBroker(set_result={"value": "86400"}))

  assert "Applies to trades that close from now on." in reply


async def test_ttl_reports_a_failed_update():
  reply = await _ttl("3600", FakeAdminBroker())

  assert "Failed" in reply
  assert "<code>/admin_closed_ttl 3600</code>" in reply
