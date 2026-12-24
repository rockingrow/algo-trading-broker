"""Unit tests for reading a trade back by its ``signal_uxid``.

The service behind ``/signal`` and ``/admin_signal``: see
:mod:`broker.services.signal_lookup_service`. What each endpoint then shows of
it is tested with the endpoint.
"""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from broker.constants import (
  CLOSED_MESSAGE_EXPIRY_KEY,
  NOTIFICATION_INCLUDE_SIGNAL_RAW,
  NOTIFICATION_TIMEZONE_KEY,
)
from broker.interfaces.db_protocol import BroadcastCycleView
from broker.schemas.core import (
  BroadcastAudienceEnum,
  BroadcastStatusEnum,
  BroadcastTelegramStateEnum,
  SignalActionEnum,
)
from broker.services.signal_lookup_service import SignalLookupService

_ENTRY = {
  "action": "LONG",
  "price": 42.407,
  "quantity": 0.5,
  "sl": 41.488,
  "tp2": 44.233,
  "timestamp": "2026-01-01T00:00:00+00:00",
}


def _cycle(**overrides):
  values = dict(
    signal_uxid="9F2C4B7E18A3D605",
    symbol="XAGUSD",
    strategy="strat",
    timeframe="15",
    status=BroadcastStatusEnum.CLOSED,
    latest_action=SignalActionEnum.TP2,
    events=[_ENTRY, {"action": "TP2", "price": 44.233}],
    # A closed trade with a deadline is what renders as the compact body.
    expires_at=datetime(2026, 1, 4, tzinfo=timezone.utc),
    cleaned_at=None,
  )
  values.update(overrides)
  return SimpleNamespace(**values)


def _chat(chat_id, audience, message_id="101", state=None):
  return SimpleNamespace(
    chat_id=chat_id,
    audience=audience,
    message_id=message_id,
    telegram_state=state or BroadcastTelegramStateEnum.ON_TELEGRAM,
    collapsed_at=None,
  )


class _Repository:
  def __init__(self, view=None, error=None):
    self.view = view
    self.error = error
    self.asked: list[str] = []

  async def find_cycle_by_uxid(self, signal_uxid):
    self.asked.append(signal_uxid)
    if self.error is not None:
      raise self.error
    return self.view


class _Settings:
  def __init__(self, **values):
    self.values = values

  async def get_many(self, keys):
    return {key: self.values.get(key, "") for key in keys}


def _service(view=None, *, error=None, settings_values=None):
  repository = _Repository(view=view, error=error)
  return (
    SignalLookupService(
      repository=repository,
      setting_repository=_Settings(**(settings_values or {})),
    ),
    repository,
  )


async def test_a_closed_trade_is_shown_whole_not_as_its_compact_body():
  """The channel's copy was cut down on purpose; this is what was lost."""
  view = BroadcastCycleView(message=_cycle(), chats=[], workers=[])
  service, _ = _service(view)

  found = await service.find("9F2C4B7E18A3D605")

  assert found is not None
  for audience in BroadcastAudienceEnum:
    body = found.body(audience)
    assert "LONG XAGUSD · M15 · TP2" in body
    assert "Quantity: 0.5" in body
    assert "Actions:" in body


@pytest.mark.parametrize(
  ("values", "enabled"),
  [({}, True), ({CLOSED_MESSAGE_EXPIRY_KEY: "0"}, False)],
)
async def test_the_lookup_says_whether_closed_messages_are_being_collapsed(
  values, enabled
):
  view = BroadcastCycleView(message=_cycle(), chats=[], workers=[])
  service, _ = _service(view, settings_values=values)

  found = await service.find("9F2C4B7E18A3D605")

  assert found.expiry_enabled is enabled


async def test_the_private_body_carries_what_the_public_one_may_not():
  workers = [
    SimpleNamespace(
      account_id="12345678",
      gateway="MT5",
      market=None,
      latest_status=None,
      latest_action="TP2",
    )
  ]
  view = BroadcastCycleView(message=_cycle(), chats=[], workers=workers)
  service, _ = _service(view, settings_values={NOTIFICATION_TIMEZONE_KEY: "0"})

  found = await service.find("9F2C4B7E18A3D605")

  private = found.body(BroadcastAudienceEnum.PRIVATE)
  public = found.body(BroadcastAudienceEnum.PUBLIC)
  assert "strat" in private and "Workers (1)" in private
  assert "strat" not in public and "Workers" not in public


async def test_the_raw_dump_follows_the_setting():
  closing = {"action": "TP2", "price": 44.233, "inputs": {"risk": 1.5}}
  view = BroadcastCycleView(
    message=_cycle(events=[_ENTRY, closing]), chats=[], workers=[]
  )
  service, _ = _service(view, settings_values={NOTIFICATION_INCLUDE_SIGNAL_RAW: "1"})

  found = await service.find("9F2C4B7E18A3D605")

  private = found.body(BroadcastAudienceEnum.PRIVATE)
  assert "risk" in private and "1.5" in private
  assert "risk" not in found.body(BroadcastAudienceEnum.PUBLIC)


async def test_every_chat_comes_back_with_the_link_that_opens_it():
  view = BroadcastCycleView(
    message=_cycle(),
    chats=[
      _chat("-1002173777783", BroadcastAudienceEnum.PRIVATE),
      _chat(
        "@signals",
        BroadcastAudienceEnum.PUBLIC,
        message_id="102",
        state=BroadcastTelegramStateEnum.EXPIRED,
      ),
      # A conversation with the bot: nothing to link to.
      _chat("123456789", BroadcastAudienceEnum.PRIVATE, message_id="103"),
    ],
    workers=[],
  )
  service, _ = _service(view)

  found = await service.find("9F2C4B7E18A3D605")

  assert [chat.link for chat in found.chats] == [
    "https://t.me/c/2173777783/101",
    "https://t.me/signals/102",
    None,
  ]
  assert found.chats[1].telegram_state is BroadcastTelegramStateEnum.EXPIRED


@pytest.mark.parametrize(
  "asked, expected",
  [
    ("9f2c4b7e18a3d605", "9F2C4B7E18A3D605"),
    ("  9F2C4B7E18A3D605 ", "9F2C4B7E18A3D605"),
  ],
  ids=["lowercase", "padded"],
)
async def test_the_id_is_normalised_before_it_is_looked_up(asked, expected):
  """It was typed or pasted by hand; a stored uxid is always upper hex."""
  view = BroadcastCycleView(message=_cycle(), chats=[], workers=[])
  service, repository = _service(view)

  await service.find(asked)

  assert repository.asked == [expected]


@pytest.mark.parametrize("asked", ["", "   ", None])
async def test_no_id_is_not_a_lookup(asked):
  service, repository = _service(None)

  assert await service.find(asked) is None
  assert repository.asked == []


async def test_an_unknown_id_finds_nothing():
  service, _ = _service(None)

  assert await service.find("9F2C4B7E18A3D605") is None


async def test_a_lookup_that_cannot_run_is_raised():
  service, _ = _service(None, error=RuntimeError("db down"))

  with pytest.raises(RuntimeError):
    await service.find("9F2C4B7E18A3D605")
