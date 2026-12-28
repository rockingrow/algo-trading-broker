"""
broker/helpers/signal_helper.py — Converts raw WebhookPayload into a validated TradingSignal.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone

from broker.schemas.webhook_schema import WebhookPayload
from broker.schemas.publisher_schema import ScalingSchema, TradingSignal
from broker.logger import get_logger
from broker.schemas.core import SignalActionEnum
from broker.helpers import emoji_constants as em
from broker.helpers.timezone_helper import to_utc

log = get_logger(__name__)


def payload_idempotency_key(payload: WebhookPayload) -> str:
  """Identity of one alert, derived from what the alert says.

  Every other de-duplication guard on the signal path is about *transport*:
  ``Nats-Msg-Id`` covers one publish inside the stream's duplicate window, and
  ``delivery_key`` covers one stored JetStream message however often it is
  redelivered. Neither recognises the same alert arriving as two different
  stored messages — a producer that re-publishes straight to
  ``SIGNALS.<strategy>``, a replayed request — and that produced two
  ``signals`` rows, two ``signal_id`` values, and therefore two positions,
  while the broadcast layer's own content check kept the Telegram message
  showing a single line. This key is what makes "the same alert" a fact about
  the payload instead.

  The digest covers the whole payload bar ``risk_levels`` (below) and ``token`` (the shared secret, which
  says nothing about which alert this is), with object keys sorted so field
  order cannot change the key. Covering *every* field is deliberate: it can
  only ever merge two alerts that agree on price, quantity, levels,
  indicators, timestamp and cycle id alike — and two alerts that agree on all
  of those are indistinguishable to a worker too, so merging them cannot cost
  a trade. A genuine second scale-in on the same bar differs in price or
  quantity and therefore keys differently.

  ``risk_levels`` is the one other field left out. Brokers before it dropped the
  field and hashed the alert without it, so counting it would make an alert that is
  resent across the update look new and open a second position. Nothing is lost:
  the levels are derived from the fields that do count.
  """
  canonical = json.dumps(
    payload.model_dump(
      mode="json", exclude={"token": True, "position": {"risk_levels"}}
    ),
    sort_keys=True,
    separators=(",", ":"),
  )
  return hashlib.sha256(canonical.encode()).hexdigest()


# Entries open exposure; every other action closes or reduces it. Only an entry
# is held to the freshness limit — see
# ``SignalProcessingService._rejection_reason``.
_ENTRY_ACTIONS = frozenset({SignalActionEnum.LONG, SignalActionEnum.SHORT})


def is_entry_action(action: SignalActionEnum) -> bool:
  """Whether *action* opens or adds to a position rather than closing one."""
  return action in _ENTRY_ACTIONS


# Quotes only a crypto exchange uses; nothing on MT5 is priced in them.
_STABLECOIN_QUOTES = ("USDT", "USDC", "FDUSD", "BUSD")


def bare_symbol(symbol: str) -> str:
  """*symbol* without the exchange prefix, to compare two spellings of it."""
  return symbol.split(":")[-1].strip().upper().replace("/", "")


def crypto_symbols(raw: str | None) -> frozenset[str]:
  """The ``crypto_allowed_symbol`` setting as something to compare against."""
  return frozenset(bare_symbol(name) for name in (raw or "").split(",") if name.strip())


def is_crypto_symbol(symbol: str, listed: frozenset[str]) -> bool:
  """Whether *symbol* belongs to the crypto market.

  A signal does not say which market it is for. A stablecoin quote or a ``.P``
  perpetual is crypto; any other name is when the operator lists it among the
  crypto symbols (*listed*, from :func:`crypto_symbols`). The name has to match
  as it is: ``XAUUSDT`` on an exchange must not claim MT5's ``XAUUSD``.
  """
  name = bare_symbol(symbol)
  return name.endswith((".P", *_STABLECOIN_QUOTES)) or name in listed


def signal_age_seconds(payload: WebhookPayload, now: datetime | None = None) -> float:
  """Seconds between the payload's ``timestamp`` and *now* (UTC), signed.

  Positive: the producer stamped it in the past. Negative: it is stamped ahead
  of the broker's clock. A naive timestamp is read as UTC, like everywhere else
  on the signal path (``to_utc``).
  """
  reference = now if now is not None else datetime.now(timezone.utc)
  return (to_utc(reference) - to_utc(payload.timestamp)).total_seconds()


def payload_from_stored(raw: dict) -> WebhookPayload:
  """Rebuild a ``WebhookPayload`` from a persisted ``signals.raw``.

  ``raw`` is stored without ``token`` (it is WEBHOOK_SECRET, see
  ``SqlAlchemySignalRepository.log_signal``), but the model requires one. The
  token was verified before the signal was ever queued, so the rebuilt payload
  carries an empty one; nothing past the webhook reads it. A row written
  before the token was stripped keeps working, its value simply ignored.
  """
  return WebhookPayload(**{**raw, "token": ""})


def parse_signal(payload: WebhookPayload, signal_id: str) -> TradingSignal:
  """
  Validate and normalise a raw TradingView webhook payload into a TradingSignal.

  The payload is structured according to the examples/*.json format.

  Two ids travel to the worker and they answer different questions:

  * ``signal_id`` — this one signal, minted per persisted signal (the
    ``signals`` row id). Unique per action, and therefore the de-duplication
    key a worker uses to recognise a signal it has already acted on.
  * ``signal_uxid`` — the trade **cycle** the signal belongs to, shared by the
    entry and every TP/SL/FLAT that follows it, so a worker can tie a close
    back to the position it opened.
  """
  position = payload.position
  action = position.action

  # Normalise symbol (e.g. OANDA:XAUUSD -> XAUUSD)
  symbol = payload.symbol.split(":")[-1].upper().strip()

  # Only carry scaling information when the webhook explicitly flags a scale-in.
  is_scale_position = position.is_scale_position
  scaling = (
    ScalingSchema(**position.scaling.model_dump())
    if is_scale_position and position.scaling is not None
    else None
  )

  # Action is already validated by Pydantic
  signal = TradingSignal(
    signal_id=signal_id,
    signal_uxid=payload.signal_uxid,
    strategy=payload.strategy,
    action=action,
    symbol=symbol,
    price=position.price or 0.0,
    quantity=position.quantity or 0.0,
    sl=position.sl,
    tp1=position.tp1,
    tp2=position.tp2,
    tp=position.tp,
    tp1_percent=position.tp1_percent,
    move_sl_to_be=position.move_sl_to_be,
    is_running=position.is_running if position.is_running is not None else False,
    risk_percent=position.risk_percent
    if position.risk_percent is not None
    else (
      payload.inputs.risk_percent
      if payload.inputs is not None and payload.inputs.risk_percent is not None
      else 0.0
    ),
    risk_levels=position.risk_levels if is_entry_action(action) else None,
    use_equity_sizing=position.use_equity_sizing,
    is_scale_position=is_scale_position,
    scale_strategy=position.scale_strategy if is_scale_position else None,
    scaling=scaling,
  )

  log.debug("Parsed signal: %s", signal.model_dump_json())
  return signal


_ACTION_EMOJI: dict[SignalActionEnum, str] = {
  SignalActionEnum.LONG: em.LONG,
  SignalActionEnum.SHORT: em.SHORT,
  SignalActionEnum.TP1: em.TP1,
  SignalActionEnum.TP2: em.TP2,
  SignalActionEnum.TP: em.TP,
  SignalActionEnum.R_SL: em.R_SL,
  SignalActionEnum.SL: em.SL,
  SignalActionEnum.FLAT: em.FLAT,
}


def action_to_emoji(action: SignalActionEnum) -> str:
  """
  Convert a SignalActionEnum to a Telegram emoji. Adding a new action only
  requires extending ``_ACTION_EMOJI`` — no control-flow changes.
  """
  return _ACTION_EMOJI.get(action, em.DEFAULT_SIGNAL)
