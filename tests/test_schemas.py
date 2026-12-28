import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
from pydantic import ValidationError

from broker.constants import (
  ACCOUNT_SETTING_MAX_OPEN_ORDERS,
  ACCOUNT_SETTING_RISK_LEVEL,
  ACCOUNT_SETTING_SIGNAL_BLOCKED,
)
from broker.db.models import Account, BroadcastMessageWorker, Trade
from broker.schemas.account_schema import AccountSettings, MarketTypeEnum
from broker.schemas.core import SignalActionEnum
from broker.schemas.publisher_schema import (
  AdminActionEnum,
  AdminSignal,
  PublishTopicEnum,
  SystemWorkerConnectedAck,
  TradingSignal,
  compose_admin_subject,
)
from broker.schemas.trade_event_schema import (
  WORKER_TEXT_MAX_LENGTH,
  PositionEvent,
  PositionEventType,
)
from broker.schemas.webhook_schema import (
  IndicatorsSchema,
  InputsSchema,
  PositionSchema,
  WebhookPayload,
)


# ── WebhookPayload ─────────────────────────────────────────────────


def _payload_dict(**overrides):
  base = {
    "strategy": "s",
    "symbol": "OANDA:XAUUSD",
    "timeframe": "60",
    "timestamp": "2026-01-01T00:00:00Z",
    "position": {"action": "LONG", "price": 1.0, "quantity": 1.0},
    "token": "t",
  }
  base.update(overrides)
  return base


def test_webhook_payload_minimal_valid():
  p = WebhookPayload(**_payload_dict())
  assert p.symbol == "OANDA:XAUUSD"
  assert p.position.action == SignalActionEnum.LONG
  assert p.indicators is None
  assert p.inputs is None


def test_webhook_payload_requires_a_timestamp():
  """The freshness gate measures every entry against this field, so a payload
  without one must be refused at the boundary, not defaulted to "now"."""
  body = _payload_dict()
  del body["timestamp"]
  with pytest.raises(ValidationError) as exc:
    WebhookPayload(**body)
  assert exc.value.errors()[0]["loc"] == ("timestamp",)


@pytest.mark.parametrize("blank", [None, ""])
def test_webhook_payload_rejects_a_blank_timestamp(blank):
  with pytest.raises(ValidationError):
    WebhookPayload(**_payload_dict(timestamp=blank))


def test_webhook_payload_generates_a_signal_uxid_when_absent():
  """Alerts that don't send one still work — each simply becomes its own
  broadcast cycle, which is the pre-cycle behaviour."""
  p = WebhookPayload(**_payload_dict())
  assert len(p.signal_uxid) == 16
  assert p.signal_uxid != WebhookPayload(**_payload_dict()).signal_uxid


def test_webhook_payload_keeps_the_signal_uxid_it_was_given():
  """Upper-cased on the way in, but the same id: the hex digits are kept."""
  p = WebhookPayload(**_payload_dict(signal_uxid="9f2c4b7e18a3d605"))
  assert p.signal_uxid == "9F2C4B7E18A3D605"


def test_webhook_payload_blank_signal_uxid_is_replaced():
  """A TradingView template that interpolates an empty placeholder must not
  key every cycle to the same blank id."""
  blank = WebhookPayload(**_payload_dict(signal_uxid="   "))
  null = WebhookPayload(**_payload_dict(signal_uxid=None))
  assert len(blank.signal_uxid) == 16
  assert len(null.signal_uxid) == 16
  assert blank.signal_uxid != null.signal_uxid


def test_webhook_payload_signal_uxid_survives_a_json_roundtrip():
  """The retry job rebuilds the payload from ``signals.raw``; a regenerated id
  there would split one cycle across two messages."""
  original = WebhookPayload(**_payload_dict(signal_uxid="9f2c4b7e18a3d605"))
  assert (
    WebhookPayload(**json.loads(original.model_dump_json())).signal_uxid
    == "9F2C4B7E18A3D605"
  )


def test_webhook_payload_generator_produces_a_valid_uxid():
  """Whatever the generator emits must itself pass the validator — otherwise
  the ``default_factory`` path could produce ids the ``mode=before`` validator
  would reject."""
  # A round-trip through the model exercises both the generator and the
  # validator on that generator's output.
  p1 = WebhookPayload(**_payload_dict())
  p2 = WebhookPayload(**_payload_dict(signal_uxid=p1.signal_uxid))
  assert p2.signal_uxid == p1.signal_uxid
  assert len(p1.signal_uxid) == 16
  assert p1.signal_uxid == p1.signal_uxid.upper()


def test_webhook_payload_uxid_lowercase_hex_is_normalised():
  """Different Pine templates write UUID hex in either case; that must not
  create a second cycle for the same underlying id."""
  p = WebhookPayload(**_payload_dict(signal_uxid="9f2c4b7e18a3d605"))
  assert p.signal_uxid == "9F2C4B7E18A3D605"


def test_webhook_payload_uxid_trims_surrounding_whitespace():
  p = WebhookPayload(**_payload_dict(signal_uxid=" 9f2c4b7e18a3d605  "))
  assert p.signal_uxid == "9F2C4B7E18A3D605"


def test_webhook_payload_uxid_wrong_length_is_rejected():
  """Rejecting at ingress is deliberate: a shortened id could collide with a
  real cycle and quietly merge two unrelated trades."""
  for bad in ("9f2c4b7e18a3d60", "9f2c4b7e18a3d6055", "abc", "a" * 32):
    with pytest.raises(ValidationError):
      WebhookPayload(**_payload_dict(signal_uxid=bad))


def test_webhook_payload_uxid_non_hex_is_rejected():
  """A UUID with dashes, or any other 16-char string that isn't hex."""
  for bad in ("9f2c-4b7e-18a3d6", "not-a-hex-id-abc", "9f2c4b7e18a3d60Z"):
    with pytest.raises(ValidationError):
      WebhookPayload(**_payload_dict(signal_uxid=bad))


def test_webhook_payload_invalid_action_rejected():
  with pytest.raises(ValidationError):
    WebhookPayload(**_payload_dict(position={"action": "BUY"}))


def test_webhook_payload_missing_token_rejected():
  d = _payload_dict()
  del d["token"]
  with pytest.raises(ValidationError):
    WebhookPayload(**d)


def test_indicators_and_inputs_allow_extra_fields():
  ind = IndicatorsSchema(wt1=1.0, custom_metric=42)
  assert ind.model_dump()["custom_metric"] == 42
  inp = InputsSchema(bb_len=20, my_param="x")
  assert inp.model_dump()["my_param"] == "x"


def test_inputs_skip_windows_accepts_string_and_list():
  assert InputsSchema(skip_windows="08:00-09:00").skip_windows == ["08:00-09:00"]
  assert InputsSchema(skip_windows=["08:00-09:00", "20:00-21:00"]).skip_windows == [
    "08:00-09:00",
    "20:00-21:00",
  ]
  assert InputsSchema(skip_windows=[]).skip_windows == []
  assert InputsSchema(skip_windows="  ").skip_windows == []
  assert InputsSchema().skip_windows is None
  assert InputsSchema(skip_windows=None).skip_windows is None


def test_inputs_skip_windows_rejects_non_string_items():
  with pytest.raises(ValidationError):
    InputsSchema(skip_windows=[1, 2])


def test_position_optional_numbers_default_none():
  pos = PositionSchema(action=SignalActionEnum.SHORT)
  assert pos.price is None
  assert pos.sl is None
  assert pos.is_running is None


# ── TradingSignal ──────────────────────────────────────────────────


def test_trading_signal_serialises_enum_as_value():
  sig = TradingSignal(
    signal_id="id",
    strategy="s",
    action=SignalActionEnum.TP1,
    symbol="XAUUSD",
    price=1.0,
    quantity=1.0,
  )
  body = json.loads(sig.model_dump_json())
  assert body["action"] == "TP1"


def test_trading_signal_default_timestamp_is_utc():
  sig = TradingSignal(
    signal_id="id",
    strategy="s",
    action=SignalActionEnum.LONG,
    symbol="XAUUSD",
    price=1.0,
    quantity=1.0,
  )
  assert sig.timestamp.tzinfo is not None


# ── AdminSignal (regression: duplicate model_config must keep enum values) ──


def test_admin_signal_uses_enum_values_on_dump():
  sig = AdminSignal(action=AdminActionEnum.FLAT, strategy="s", symbol="XAUUSD")
  dumped = sig.model_dump()
  # use_enum_values=True must survive — the action is the raw string, not the enum.
  assert dumped["action"] == "FLAT"
  assert not isinstance(dumped["action"], AdminActionEnum)


def test_admin_signal_json_roundtrip():
  sig = AdminSignal(
    action=AdminActionEnum.FLAT,
    timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc),
    account_id="acc",
    market=MarketTypeEnum.FOREX,
    gateway="MT5",
  )
  body = json.loads(sig.model_dump_json())
  assert body["action"] == "FLAT"
  assert body["account_id"] == "acc"
  assert body["market"] == "FOREX"
  assert body["gateway"] == "MT5"
  assert body["strategy"] is None


def test_admin_signal_requires_market_and_gateway_with_account_id():
  with pytest.raises(ValidationError):
    AdminSignal(action=AdminActionEnum.FLAT, account_id="acc")


def test_admin_signal_allows_no_account_id_without_market_and_gateway():
  # Global scope (flat/block everything) needs no account identification.
  sig = AdminSignal(action=AdminActionEnum.FLAT)
  assert sig.account_id is None


def test_publish_topic_enum_values():
  assert PublishTopicEnum.SIGNAL.value == "SIGNAL"
  assert PublishTopicEnum.ADMIN.value == "ADMIN"
  assert PublishTopicEnum.TRADE.value == "TRADE"


def test_compose_admin_subject_from_enum_market():
  from broker.schemas.account_schema import MarketTypeEnum

  assert (
    compose_admin_subject(MarketTypeEnum.FOREX, "MT5", "12345678")
    == "ADMIN.FOREX.MT5.12345678"
  )


def test_compose_admin_subject_from_string_market():
  assert (
    compose_admin_subject("CRYPTO", "BINANCE", "7654321")
    == "ADMIN.CRYPTO.BINANCE.7654321"
  )


# ── AccountSettings (accounts.settings ⇄ the ACK's settings block) ──


def test_account_settings_default_to_no_command_ever_run():
  # An account with `{}` in the column must still produce a complete block.
  # max_open_orders is the one field whose default is None rather than a value:
  # it means "this account set no cap of its own", and the broker resolves it
  # against the global setting before the block reaches a worker.
  assert AccountSettings().model_dump() == {
    "signal_blocked": False,
    "max_open_orders": None,
    "risk_level": 0,
  }


def test_account_settings_keys_match_the_constants():
  # The constant is what the command endpoint writes into the JSONB blob and
  # the field is what the worker reads out of the ACK — a rename that touches
  # only one of them would silently stop persisting.
  assert ACCOUNT_SETTING_SIGNAL_BLOCKED in AccountSettings.model_fields
  assert ACCOUNT_SETTING_MAX_OPEN_ORDERS in AccountSettings.model_fields
  assert ACCOUNT_SETTING_RISK_LEVEL in AccountSettings.model_fields


def test_account_settings_drops_unknown_keys():
  # A key written by a newer broker is not forwarded to the worker (it stays in
  # the row — writes merge rather than replace).
  settings = AccountSettings(**{"signal_blocked": True, "from_the_future": "x"})
  assert settings.model_dump() == {
    "signal_blocked": True,
    "max_open_orders": None,
    "risk_level": 0,
  }


def test_account_settings_rejects_a_wrong_typed_value():
  # Callers catch this and fall back to the defaults rather than failing a
  # handshake; see _parse_account_settings.
  with pytest.raises(ValidationError):
    AccountSettings(signal_blocked="maybe")


def test_worker_connected_ack_always_carries_a_settings_block():
  ack = SystemWorkerConnectedAck(account_id="FOREX-MT5-1")
  body = json.loads(ack.model_dump_json())
  assert body["settings"] == {
    "signal_blocked": False,
    "max_open_orders": None,
    "risk_level": 0,
  }


def test_account_settings_rejects_a_negative_max_open_orders():
  # 0 is the documented "no cap", so the bound is ge=0 — but a negative value
  # is a caller bug, not a way of spelling "unlimited".
  with pytest.raises(ValidationError):
    AccountSettings(max_open_orders=-1)


def test_account_settings_accepts_zero_max_open_orders():
  # 0 disables the cap on the worker and must survive the round trip as 0
  # rather than being coerced to the "unset" None.
  assert AccountSettings(max_open_orders=0).max_open_orders == 0


# ── PositionEvent ──────────────────────────────────────────────────


def _event_dict(**overrides):
  base = {
    "event": "CREATED",
    "market": "FOREX",
    "strategy": "strat",
    "id": 1,
    "ref_source_id": "rs-1",
    "ref_id": "r-1",
    "symbol": "XAUUSD",
    "action": "LONG",
    "volume": 0.1,
    "opened_price": 100.0,
    "status": "OPENED",
    "account_id": "acc-1",
  }
  base.update(overrides)
  return base


def test_position_event_valid():
  ev = PositionEvent(**_event_dict())
  assert ev.event == PositionEventType.CREATED.value
  assert ev.risk_percent == 0.0  # default
  assert ev.closed_price is None
  assert ev.reject_reason is None  # default


def test_position_event_carries_reject_reason():
  ev = PositionEvent(
    **_event_dict(status="REJECTED", reject_reason="MAX ORDER limit reached")
  )
  assert ev.status == "REJECTED"
  assert ev.reject_reason == "MAX ORDER limit reached"


def test_position_event_rejected_for_open_position():
  # A worker that already holds an open position rejects the broker's new
  # SIGNAL and fires the same REJECTED TRADE, only the reason differs.
  ev = PositionEvent(
    **_event_dict(
      status="REJECTED", reject_reason="Open position already exists for XAUUSD"
    )
  )
  assert ev.status == "REJECTED"
  assert ev.reject_reason == "Open position already exists for XAUUSD"


@pytest.mark.parametrize("field", ["comment", "reject_reason", "account_name"])
@pytest.mark.parametrize(
  "sent, kept",
  [
    (None, None),
    ("", ""),
    ("x" * 254 + "y", "x" * 254 + "y"),
    ("x" * 254 + "yz", "x" * 254 + "…"),
    ("x" * 284, "x" * 254 + "…"),
    # The column counts characters, not bytes.
    ("ế" * 255, "ế" * 255),
  ],
  ids=["null", "empty", "255", "256", "284", "255-multibyte"],
)
def test_position_event_cuts_free_text_to_its_column(field, sent, kept):
  assert getattr(PositionEvent(**_event_dict(**{field: sent})), field) == kept


def test_position_event_never_cuts_an_identifier():
  """Cut, two references could become one and share a trade row."""
  reference = "r" * 284
  event = PositionEvent(
    **_event_dict(ref_id=reference, ref_source_id=reference, strategy_code=reference)
  )
  assert event.ref_id == event.ref_source_id == event.strategy_code == reference


@pytest.mark.parametrize(
  "column",
  [
    Trade.comment,
    Trade.reject_reason,
    BroadcastMessageWorker.reject_reason,
    Account.account_name,
  ],
  ids=str,
)
def test_worker_free_text_limit_is_the_column_length(column):
  assert column.type.length == WORKER_TEXT_MAX_LENGTH


def test_position_event_missing_required_rejected():
  d = _event_dict()
  del d["account_id"]
  with pytest.raises(ValidationError):
    PositionEvent(**d)


def test_position_event_invalid_market_rejected():
  with pytest.raises(ValidationError):
    PositionEvent(**_event_dict(market="STOCKS"))


# ── Single-target take-profit ──────────────────────────────────────


def test_single_target_entry_with_tp_is_valid():
  position = {"action": "LONG", "price": 1.0, "quantity": 1.0, "sl": 0.9, "tp": 1.2}
  payload = WebhookPayload(**_payload_dict(position=position))
  assert payload.position.tp == 1.2
  assert payload.position.tp1 is None and payload.position.tp2 is None


def test_tp_action_is_accepted():
  payload = WebhookPayload(**_payload_dict(position={"action": "TP", "price": 1.2}))
  assert payload.position.action is SignalActionEnum.TP


@pytest.mark.parametrize(
  "split", [{"tp1": 1.1}, {"tp2": 1.2}, {"tp1": 1.1, "tp2": 1.2}]
)
def test_tp_together_with_a_split_target_is_relayed(split):
  """Both shapes at once is a producer's business, not the broker's.

  The broker routes signals to workers; it never judges a bracket, because a
  refusal here would drop a live signal that the worker knows how to execute
  (it resolves the pair first). Every level is kept as sent.
  """
  position = {"action": "LONG", "price": 1.0, "quantity": 1.0, "tp": 1.3, **split}
  payload = WebhookPayload(**_payload_dict(position=position))
  assert payload.position.tp == 1.3
  assert payload.position.tp1 == split.get("tp1")
  assert payload.position.tp2 == split.get("tp2")


# ── The published single-target samples parse ──────────────────────

_EXAMPLES = Path(__file__).resolve().parents[1] / "examples"


def _sample(*parts: str) -> dict:
  return json.loads(_EXAMPLES.joinpath(*parts).read_text(encoding="utf-8"))


def test_single_target_webhook_samples_parse():
  entry = WebhookPayload(**_sample("webhook", "entry.long.tp.json"))
  assert entry.position.tp is not None and entry.position.tp2 is None
  close = WebhookPayload(**_sample("webhook", "close.tp.json"))
  assert close.position.action is SignalActionEnum.TP


def test_single_target_nats_samples_parse():
  entry = TradingSignal(**_sample("nats", "entry.long.tp.json"))
  assert entry.tp is not None and entry.tp2 is None
  close = TradingSignal(**_sample("nats", "close.tp.json"))
  # TradingSignal keeps enum values, the shape it publishes.
  assert close.action == SignalActionEnum.TP.value
  event = PositionEvent(**_sample("nats", "trade.updated.tp.json"))
  assert event.status == "TP" and event.tp is not None
