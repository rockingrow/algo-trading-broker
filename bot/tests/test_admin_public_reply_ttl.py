"""Tests for the /admin_public_reply_ttl handler."""

from __future__ import annotations

import pytest

from app.handlers.admin import cmd_public_reply_ttl
from tests.test_admin_closed_expiry import FakeMessage, _cmd


class FakeBroker:
  def __init__(self, current=None, fails=False):
    self.current = current
    self.fails = fails
    self.calls: list[int] = []

  async def get_public_reply_ttl(self):
    return self.current

  async def set_public_reply_ttl(self, seconds: int):
    self.calls.append(seconds)
    return None if self.fails else {"value": str(seconds)}


async def _send(args, broker) -> str:
  message = FakeMessage()
  await cmd_public_reply_ttl(message, _cmd("admin_public_reply_ttl", args), broker)
  return message.last


@pytest.mark.parametrize(
  ("current", "shown"),
  [
    ({"value": "86400"}, "86400s (1d)"),
    ({"value": "0"}, "never deleted"),
    (None, "UNKNOWN"),
  ],
)
async def test_without_an_argument_it_shows_the_value(current, shown):
  assert f"Current: <b>{shown}</b>" in await _send(None, FakeBroker(current))


@pytest.mark.parametrize(
  ("args", "seconds"), [("off", 0), ("0", 0), ("3600", 3600), ("165600", 165600)]
)
async def test_a_valid_value_is_sent(args, seconds):
  broker = FakeBroker()
  await _send(args, broker)
  assert broker.calls == [seconds]


@pytest.mark.parametrize("args", ["3599", "165601", "-5", "1d", "²"])
async def test_an_unusable_value_never_reaches_the_broker(args):
  broker = FakeBroker()
  assert "<code>3600</code>" in await _send(args, broker)
  assert broker.calls == []


async def test_a_failed_update_says_so():
  assert "Failed" in await _send("off", FakeBroker(fails=True))
