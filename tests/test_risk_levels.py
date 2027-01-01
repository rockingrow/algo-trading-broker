"""An entry's alternative risk levels: relayed to workers, listed in private chats only."""

import hashlib
import json
from types import SimpleNamespace

import pytest

from broker.helpers.message_formatter import (
  TELEGRAM_MESSAGE_LIMIT,
  _format_worker_table,
  format_broadcast_caption,
  format_broadcast_message,
  visible_length,
)
from broker.helpers.signal_helper import (
  parse_signal,
  payload_from_stored,
  payload_idempotency_key,
)
from broker.schemas.webhook_schema import WebhookPayload
from broker.services.broadcast_service import build_broadcast_event

LEVELS = {
  "1": {"price": 100.0, "quantity": 4, "sl": 97.5, "tp": 105.25, "risk_percent": 1},
  "5": {"price": 100.0, "quantity": 9, "sl": 94.4, "tp": 111.7, "risk_percent": 5},
}


def _payload(action="LONG", **position) -> WebhookPayload:
  return WebhookPayload(
    strategy="S",
    symbol="XAUUSD",
    timeframe="15",
    timestamp="2026-06-02T10:15:00Z",
    signal_uxid="9F2C4B7E18A3D605",
    token="t",
    position={
      "action": action,
      "price": 100.0,
      "quantity": 8,
      "sl": 95.0,
      "tp": 110.5,
      "risk_percent": 4,
      **position,
    },
  )


def test_levels_reach_the_worker_and_the_default_stays_on_top():
  signal = parse_signal(_payload(risk_levels=LEVELS), "sig-1")
  assert (signal.sl, signal.tp, signal.quantity) == (95.0, 110.5, 8)
  assert signal.risk_levels["1"].sl == 97.5
  assert set(json.loads(signal.model_dump_json())["risk_levels"]) == {"1", "5"}


def test_a_replayed_signal_still_has_its_levels():
  stored = _payload(risk_levels=LEVELS).model_dump(mode="json", exclude={"token"})
  assert parse_signal(payload_from_stored(stored), "sig-1").risk_levels["5"].sl == 94.4


def test_an_exit_carries_none():
  assert parse_signal(_payload("TP", risk_levels=LEVELS), "sig-1").risk_levels is None


@pytest.mark.parametrize(
  "block, kept",
  [
    ("garbage", None),
    ([], None),
    ({}, None),
    (None, None),
    ({"9": LEVELS["1"]}, None),
    ({**LEVELS, "1": {"quantity": -1, "sl": 97.5, "risk_percent": 1}}, {"5"}),
    ({**LEVELS, "5": "garbage"}, {"1"}),
  ],
)
def test_a_bad_level_never_refuses_the_signal(block, kept):
  levels = _payload(risk_levels=block).position.risk_levels
  assert (set(levels) if levels else None) == kept


def test_the_levels_are_not_part_of_the_identity_of_an_alert():
  """The digest as the release before this field computed it, which dropped the
  levels it did not know. An alert resent across the update must be recognised."""
  payload = _payload()
  before = payload.model_dump(mode="json", exclude={"token"})
  del before["exit_reason"]
  del before["position"]["risk_levels"]
  text = json.dumps(before, sort_keys=True, separators=(",", ":"))
  digest = hashlib.sha256(text.encode()).hexdigest()
  assert payload_idempotency_key(payload) == digest
  assert payload_idempotency_key(_payload(risk_levels=LEVELS)) == digest
  assert payload_idempotency_key(_payload(sl=94.0, risk_levels=LEVELS)) != digest


def _record(payload: WebhookPayload, events: int = 1, **event) -> SimpleNamespace:
  entry = {**build_broadcast_event(payload), **event}
  return SimpleNamespace(
    strategy="S",
    symbol="XAUUSD",
    timeframe="15",
    signal_uxid="9F2C4B7E18A3D605",
    status="RUNNING",
    events=[entry] * events,
  )


FOUR = {"4": {"price": 100.0, "quantity": 8, "sl": 95, "tp": 110.5, "risk_percent": 4}}


@pytest.mark.parametrize("render", [format_broadcast_message, format_broadcast_caption])
def test_the_private_message_lists_every_level_and_marks_the_default(render):
  body = render(_record(_payload(risk_levels={**LEVELS, **FOUR})), include_meta=True)
  assert "L1 1% | SL: 97.5 | TP: 105.25 | Qty: 4" in body
  assert "L4 4% (default) | SL: 95 | TP: 110.5 | Qty: 8" in body
  assert "L5 5% | SL: 94.4 | TP: 111.7 | Qty: 9" in body


@pytest.mark.parametrize("render", [format_broadcast_message, format_broadcast_caption])
def test_the_public_message_is_the_one_of_a_signal_without_levels(render):
  assert render(_record(_payload(risk_levels=LEVELS))) == render(_record(_payload()))


def test_an_event_stored_before_the_field_renders_without_the_list():
  record = _record(_payload())
  del record.events[0]["risk_levels"]
  assert "Risk options" not in format_broadcast_message(record, include_meta=True)


def test_an_exit_records_no_levels():
  assert (
    build_broadcast_event(_payload("TP", risk_levels=LEVELS))["risk_levels"] is None
  )


def test_the_list_gives_way_when_the_message_would_be_too_long():
  payload = _payload(risk_levels=LEVELS)
  bare = _payload()
  lengths = {}
  for count in range(1, 80):
    record, without = _record(payload, count), _record(bare, count)
    body = format_broadcast_message(record, include_meta=True)
    lengths[count] = "Risk options" in body
    if not lengths[count]:
      assert body == format_broadcast_message(without, include_meta=True)
      break
    assert visible_length(body) <= TELEGRAM_MESSAGE_LIMIT
  assert lengths[1] and not lengths[count]


def test_a_caption_drops_the_list_before_the_worker_table():
  worker = SimpleNamespace(
    worker_id="FOREX-MT5-acc-1",
    account_id="acc-1",
    market="FOREX",
    gateway="MT5",
    latest_status="OPENED",
    latest_action="OPENED",
    reject_reason=None,
    closed_price=None,
    updated_at=None,
  )
  record = _record(_payload(risk_levels=LEVELS))
  full = format_broadcast_message(record, include_meta=True, workers=[worker])
  caption = format_broadcast_caption(
    record, include_meta=True, workers=[worker], limit=visible_length(full) - 1
  )
  assert "Risk options" in full and "Risk options" not in caption
  table = _format_worker_table([worker])
  assert table and table in full and table in caption
