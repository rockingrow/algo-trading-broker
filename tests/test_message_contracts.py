"""The samples in ``examples/`` are what the broker and its peers really exchange.

``algo-trading-worker`` and ``quant-trading-engine`` keep the same files and test
their own side against them, so a field renamed in one repository fails a test
there instead of vanishing on the wire: Pydantic drops a key it does not know
without a word. That is why "the sample parses" is not enough here. What the
broker sends must equal its sample exactly, and every key it receives and does
not read is listed below with the reason.

The copies live in other repositories, so comparing them needs their location:
``ALGO_TRADING_WORKER_DIR`` and ``QUANT_TRADING_ENGINE_DIR``. Without them those
tests skip, because a checkout next door may be on any branch.
"""

import json
import os
from datetime import datetime
from pathlib import Path

import pytest
from pydantic import BaseModel

from broker.schemas.chart_schema import ChartRedraw, PositionChartMessage
from broker.schemas.prop_schema import (
  PropErrorReply,
  PropReportReply,
  PropRequest,
  PropResetReply,
)
from broker.schemas.publisher_schema import (
  AdminSignal,
  SystemCryptoLeverageInitSignal,
  SystemWorkerConnectedAck,
  SystemWorkerConnectedError,
  SystemWorkerConnectedSignal,
  SystemWorkerSettingsUpdateSignal,
  SystemWorkerStrategiesUpdateSignal,
  TradingSignal,
)
from broker.schemas.trade_event_schema import PositionEvent
from broker.schemas.webhook_schema import WebhookPayload
from broker.services.nats_service import NatsPublisher

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
NATS = EXAMPLES / "nats"

SENT = {
  "entry.long": TradingSignal,
  "entry.long.scale": TradingSignal,
  "entry.long.tp": TradingSignal,
  "entry.short": TradingSignal,
  "close.r_sl": TradingSignal,
  "close.sl": TradingSignal,
  "close.tp": TradingSignal,
  "close.tp1": TradingSignal,
  "close.tp2": TradingSignal,
  "admin.allow_signal": AdminSignal,
  "admin.block_signal": AdminSignal,
  "admin.flat": AdminSignal,
  "admin.flat.all": AdminSignal,
  "admin.flat.broadcast": AdminSignal,
  "admin.prop_report": PropRequest,
  "admin.prop_stats_reset": PropRequest,
  "chart_redraw": ChartRedraw,
  "system.crypto_leverage_init": SystemCryptoLeverageInitSignal,
  "system.worker_connected_ack": SystemWorkerConnectedAck,
  "system.worker_connected_ack.crypto": SystemWorkerConnectedAck,
  "system.worker_connected_error": SystemWorkerConnectedError,
  "system.worker_settings_update": SystemWorkerSettingsUpdateSignal,
  "system.worker_strategies_update": SystemWorkerStrategiesUpdateSignal,
}

#: The worker's answers to the two prop requests.
ANSWERS = {
  "reply.prop_report": PropReportReply,
  "reply.prop_stats_reset": PropResetReply,
  "reply.refused": PropErrorReply,
}

#: Built as a dict by ``NatsPublisher.publish_flat``, so no model describes it.
FLAT = "close.flat"

TRADE_EVENTS = sorted(path.stem for path in NATS.glob("trade.*.json"))
ENVELOPES = ["signals.webhook_envelope", "signals_demo.envelope"]
CHARTS = ["chart_entry", "chart_exit"]
HANDSHAKE = "system.worker_connected"
WEBHOOKS = sorted(path.stem for path in (EXAMPLES / "webhook").glob("*.json"))

#: Sent by the worker, not read here.
UNREAD_IN_TRADE_EVENT = {
  "signal_uxid",  # the broker finds the cycle through signal_id
}

#: Read here, never sent by the worker.
NEVER_IN_TRADE_EVENT = {
  "reject_reason",  # the worker puts the reason in `comment`
}


def _load(name: str, folder: Path = NATS) -> dict:
  return json.loads((folder / f"{name}.json").read_text(encoding="utf-8"))


def _unread(document, parsed) -> set[str]:
  """Keys of *document* that *parsed* has no field for, nested blocks included."""
  if isinstance(parsed, list):
    return set().union(
      *(_unread(*pair) for pair in zip(document, parsed, strict=True)), set()
    )
  if not isinstance(parsed, BaseModel):
    return set()
  known = set(type(parsed).model_fields) | set(parsed.model_extra or {})
  missing = set(document) - known
  for key in set(document) & known:
    missing |= {
      f"{key}.{name}" for name in _unread(document[key], getattr(parsed, key))
    }
  return missing


def test_every_nats_sample_is_checked_here():
  checked = {*SENT, *ANSWERS, FLAT, *TRADE_EVENTS, *ENVELOPES, *CHARTS, HANDSHAKE}
  assert {path.stem for path in NATS.glob("*.json")} == checked
  assert TRADE_EVENTS and WEBHOOKS


# ── What the broker sends ─────────────────────────────────────────


@pytest.mark.parametrize(("name", "model"), SENT.items(), ids=SENT)
def test_sent_sample_is_exactly_what_the_model_sends(name, model):
  document = _load(name)
  assert json.loads(model.model_validate(document).model_dump_json()) == document


async def test_flat_sample_is_exactly_what_the_publisher_sends():
  published = []

  class Connection:
    is_connected = True
    stats = {"reconnects": 0}

    async def publish(self, _subject, payload):
      published.append(json.loads(payload))

    async def flush(self, timeout):
      pass

  class Client:
    is_connected = True
    nc = Connection()

  document = _load(FLAT)
  arguments = {key: value for key, value in document.items() if key != "action"}
  arguments["timestamp"] = datetime.fromisoformat(document["timestamp"])
  await NatsPublisher(Client()).publish_flat(**arguments)
  assert published == [document]


def test_scaling_sample_carries_multipliers_of_the_levels_already_applied():
  """``scaling`` holds factors, not prices: a worker sizing an entry itself
  multiplies its volume by ``scaling.quantity``."""
  signal = TradingSignal(**_load("entry.long.scale"))
  full_size = TradingSignal(**_load("entry.long"))
  assert signal.quantity == pytest.approx(full_size.quantity * signal.scaling.quantity)
  assert all(0 < factor < 10 for factor in signal.scaling.model_dump().values())


# ── What the broker receives ──────────────────────────────────────


@pytest.mark.parametrize("name", TRADE_EVENTS)
def test_trade_event_sample_is_read_in_full(name):
  document = _load(name)
  event = PositionEvent(**document)
  assert _unread(document, event) == UNREAD_IN_TRADE_EVENT
  assert set(PositionEvent.model_fields) - set(document) == NEVER_IN_TRADE_EVENT


def test_handshake_sample_is_read_in_full():
  document = _load(HANDSHAKE)
  signal = SystemWorkerConnectedSignal(**document)
  assert _unread(document, signal) == set()
  assert signal.strategies == []  # the worker names none: the broker knows them


@pytest.mark.parametrize(("name", "model"), ANSWERS.items(), ids=ANSWERS)
def test_answer_sample_is_read_in_full(name, model):
  document = _load(name)
  answer = model.model_validate(document)
  assert _unread(document, answer) == set()
  assert json.loads(answer.model_dump_json()) == document


@pytest.mark.parametrize("name", WEBHOOKS)
def test_webhook_sample_is_read_in_full(name):
  document = _load(name, EXAMPLES / "webhook")
  assert _unread(document, WebhookPayload(**document)) == set()


@pytest.mark.parametrize("name", ENVELOPES)
def test_envelope_sample_is_read_in_full(name):
  document = _load(name)["payload"]
  assert _unread(document, WebhookPayload(**document)) == set()


@pytest.mark.parametrize("name", CHARTS)
def test_chart_sample_is_read_in_full(name):
  document = _load(name)
  chart = PositionChartMessage(**document)
  assert _unread(document, chart) == set()
  assert chart.image_bytes(max_bytes=1024)


# ── The copies in the other repositories ──────────────────────────


def _peer(variable: str) -> Path:
  location = os.environ.get(variable)
  if not location:
    pytest.skip(f"{variable} is not set")
  return Path(location)


def _different(ours: Path, theirs: Path, names) -> list[str]:
  """Names whose two copies are not the same text, or exist on one side only."""

  def text(folder: Path, name: str) -> str | None:
    path = folder / f"{name}.json"
    return path.read_text(encoding="utf-8") if path.is_file() else None

  return sorted(name for name in names if text(ours, name) != text(theirs, name))


def test_worker_keeps_the_same_samples():
  theirs = _peer("ALGO_TRADING_WORKER_DIR") / "examples" / "nats"
  shared = {*SENT, *ANSWERS, FLAT, *TRADE_EVENTS, HANDSHAKE} - {"chart_redraw"}
  names = shared | {path.stem for path in theirs.glob("*.json")}
  assert _different(NATS, theirs, names) == []


def test_engine_keeps_the_same_samples():
  theirs = _peer("QUANT_TRADING_ENGINE_DIR") / "examples" / "algo-trading-broker"
  webhooks = {*WEBHOOKS} | {path.stem for path in theirs.glob("*.json")}
  assert _different(EXAMPLES / "webhook", theirs, webhooks) == []
  shared = {*CHARTS, "chart_redraw", "signals_demo.envelope"}
  names = shared | {path.stem for path in (theirs / "nats").glob("*.json")}
  assert _different(NATS, theirs / "nats", names) == []
