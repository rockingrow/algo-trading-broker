"""
broker/services/nats_service.py — NATS service layer: outbound publishing and
inbound consumption.

- ``NatsPublisher`` implements the ``SignalPublisher`` Protocol and is the
  only outbound path — clients that only need to publish (e.g. the webhook
  flow) depend on this narrow interface and never see the inbound consumer
  machinery below.

- ``TradeEventConsumer`` drains the ``TRADES`` JetStream stream (which captures
  the core ``TRADE`` subject workers publish on) and applies each
  position event to the trades table via an injected ``TradeRepository``. It
  depends on the repository abstraction, not on a concrete persistence
  function.

- ``WorkerTradeEventConsumer`` is the same for workers that have a login of
  their own (``NATS_USER`` set): it drains ``WORKER_TRADES`` and first checks
  that the login may speak for the account in the report.

- ``SystemEventConsumer`` subscribes to the SYSTEM subject and reacts to
  ``WORKER_CONNECTED`` messages published by workers right after they
  successfully connect to NATS. Each event must carry ``account_id`` (the
  worker identifier in ``<market>-<gateway>-<account_id>`` format, e.g.
  ``CRYPTO-BINANCE-7654321``), ``market`` and ``gateway``; messages missing
  any of these are rejected by ``SystemWorkerConnectedSignal`` validation.

  Every valid handshake also records the announced market/gateway on the
  worker's ``accounts`` row (``AccountRepository.upsert_gateway``), so the
  broker can address it as ``<market>-<gateway>-<account_id>`` — notably from
  the admin ``/admin/settings/crypto-*`` push — without waiting for the
  account's first TRADE event.

  Request/reply vs. fire-and-forget
  ─────────────────────────────────
  Workers should announce themselves with NATS ``request`` and wait for a
  reply. When a message carries a reply inbox (``msg.reply``), the broker
  answers *that one worker* directly with **exactly one** message:

  * config OK                     → ``WORKER_CONNECTED_ACK``
  * crypto config missing/invalid → ``WORKER_CONNECTED_ERROR`` (with a reason)

  One and only one, because that is all a reply inbox accepts: ``request()``
  resolves its future (or, ``old_style``, auto-unsubscribes at ``max_msgs=1``)
  on the first reply and silently drops anything after it. So the ACK carries
  the worker's entire initial configuration in a single payload — the
  ``strategy_magic_map`` filtered to the strategies it announced, the
  ``retry_signals`` replay, the ``settings`` its owner set from the bot (the
  ``accounts.settings`` blob, e.g. ``signal_blocked`` from /prevent), and
  (crypto only) the ``crypto_leverage_init`` block. A crypto worker whose
  broker-wide crypto settings are missing or invalid gets the ERROR instead:
  it is not told the handshake succeeded when the config it needs could not be
  built.

  Because every path replies, a worker's ``request`` always resolves instead
  of silently hanging, and the worker can retry on timeout (e.g. if the
  broker was down or restarting when it first announced). The handshake is
  idempotent, so retries are safe.

  For backward compatibility, a plain fire-and-forget ``publish`` (no reply
  inbox) gets the same ACK broadcast on the shared SYSTEM subject, which the
  worker filters by ``account_id``; in that mode failures can only be logged,
  not signalled back to the worker.

  A worker with a login of its own sends the same request on
  ``WORKER_CONNECTED.<login>`` instead, and may neither read nor write
  ``SYSTEM``. The broker checks its key, answers on that login's inbox only, and
  takes the strategies from the key rather than from the request. Everything
  addressed to one worker later (FLAT, settings, leverage, strategies) goes to
  ``WORKER.<login>.ADMIN`` / ``.SYSTEM``, and its signals to
  ``WORKER.<login>.SIGNAL`` — ``NatsPublisher`` picks the subject, so callers
  do not know which kind of worker they are talking to.

  The broker's own outgoing SYSTEM messages are filtered by action so it
  never reacts to them (replies go to private inboxes and are never received
  here).

  nats-py processes one subscription's messages one at a time (a single task
  awaits each callback to completion before pulling the next message off the
  queue), so a reconnect storm serializes its WORKER_CONNECTED handshakes
  rather than running them concurrently. The two crypto BrokerSetting reads
  are combined into a single ``get_many`` query and cached briefly
  (``CRYPTO_SETTINGS_CACHE_TTL_SECONDS``) so that burst doesn't turn into one
  DB round trip per worker. The per-account ``settings`` read is deliberately
  left uncached — it is scoped to one account, so caching it would only ever
  serve the same worker reconnecting twice, at the cost of replying with a
  block that a command run in the meantime has already invalidated.
"""

from __future__ import annotations

import json
import time
from datetime import datetime
from enum import Enum
from typing import Optional, TYPE_CHECKING

if TYPE_CHECKING:
  from broker.services.broadcast_service import SignalBroadcastService
  from broker.services.trade_card_service import TradeCardService
  from broker.services.worker_key_service import WorkerKeyService

from nats.aio.subscription import Subscription
from nats.js import api
from nats.js.errors import APIError
from pydantic import ValidationError

from broker.constants import (
  CRYPTO_ALLOWED_SYMBOL_KEY,
  CRYPTO_MAX_LEVERAGE_KEY,
  DEFAULT_MAX_RETRY_TIMEOUT_SECONDS,
  MAX_OPEN_ORDERS_KEY,
  MAX_RETRY_TIMEOUT_KEY,
  STRATEGY_MAGIC_MAP_KEY,
)
from broker.helpers.signal_helper import (
  parse_signal,
  payload_from_stored,
)
from broker.interfaces import (
  AccountRepository,
  SettingRepository,
  SignalPublisher,
  SignalRepository,
  TradeRepository,
)
from broker.logger import get_logger
from broker.nats import (
  JETSTREAM_SIGNAL_SUBJECT_PREFIX,
  JETSTREAM_TRADE_STREAM,
  JETSTREAM_TRADE_SUBJECT,
  SHARED_INBOX_ROOT,
  WORKER_ADMIN_KIND,
  WORKER_CONNECTED_SUBJECT_FILTER,
  WORKER_SIGNAL_KIND,
  WORKER_SYSTEM_KIND,
  WORKER_TRADE_STREAM,
  WORKER_TRADE_SUBJECT_FILTER,
  NatsClient,
  nats_client,
  worker_inbox_prefix,
  worker_subject,
)
from broker.schemas.account_schema import (
  AccountSettings,
  MarketTypeEnum,
  compose_worker_id,
  decompose_worker_id,
)
from broker.services.broadcast_service import BroadcastRecordError
from broker.services.jetstream_service import JetStreamPullWorker, delivery_count
from broker.services.account_settings_service import (
  parse_account_settings,
  account_settings_lock,
  parse_global_max_open_orders,
  resolve_account_settings,
)
from broker.schemas.core import MarketEnum, SignalActionEnum
from broker.settings import settings
from broker.schemas.publisher_schema import (
  AdminSignal,
  CryptoLeverageConfig,
  PublishTopicEnum,
  compose_admin_subject,
  SystemActionEnum,
  SystemCryptoLeverageInitSignal,
  SystemWorkerConnectedAck,
  SystemWorkerConnectedError,
  SystemWorkerConnectedSignal,
  SystemWorkerSettingsUpdateSignal,
  SystemWorkerStrategiesUpdateSignal,
  TradingSignal,
)
from broker.schemas.trade_event_schema import PositionEvent
from broker.services.worker_key_service import AuthorizationEnum

log = get_logger(__name__)

# What a refused worker is told. It names no other account or worker.
_REFUSALS = {
  AuthorizationEnum.UNKNOWN_KEY: "this key is not active",
  AuthorizationEnum.OTHER_ACCOUNT: "this key belongs to another trading account",
  AuthorizationEnum.ACCOUNT_TAKEN: "this trading account already has another key",
}


def _jetstream_subject(strategy: str) -> str:
  """Return the JetStream subject a webhook envelope should be published on.

  Kept as a helper so producers and consumers agree on the layout without
  hard-coding string concatenation in two places.
  """
  return f"{JETSTREAM_SIGNAL_SUBJECT_PREFIX}.{strategy}"


# nats-py runs one asyncio task per subscription, pulling messages off an
# internal queue and awaiting the callback to completion before pulling the
# next one — WORKER_CONNECTED handshakes on SYSTEM are therefore processed
# one at a time, not concurrently. A reconnect storm (NATS/broker restart)
# can queue up dozens of these back-to-back, so caching the two crypto
# settings briefly keeps that burst from re-reading the DB on every single
# handshake. These settings can be changed via POST /admin/settings/crypto-*,
# so a short TTL is a deliberate trade-off between freshness and load: an
# admin update reaches new handshakes within CRYPTO_SETTINGS_CACHE_TTL_SECONDS.
CRYPTO_SETTINGS_CACHE_TTL_SECONDS = 30.0


def parse_strategy_magic_map(raw: Optional[str]) -> dict[str, int]:
  """Parse the ``strategy_magic_map`` JSON-text setting into {strategy: magic}.

  Returns an empty map for a missing/blank value, invalid JSON, or a non-object
  — anything unparseable is logged rather than raised, because the handshake
  must still send the mandatory ``strategy_magic_map`` (an empty map is a valid
  answer). Entries whose value isn't a plain integer are dropped individually
  (booleans are rejected even though ``bool`` is an ``int`` subclass — a magic
  number is never True/False).
  """
  if not raw:
    return {}
  try:
    data = json.loads(raw)
  except (json.JSONDecodeError, TypeError) as exc:
    log.error("%s is not valid JSON: %s | raw=%r", STRATEGY_MAGIC_MAP_KEY, exc, raw)
    return {}
  if not isinstance(data, dict):
    log.error(
      "%s must be a JSON object, got %s | raw=%r",
      STRATEGY_MAGIC_MAP_KEY,
      type(data).__name__,
      raw,
    )
    return {}
  result: dict[str, int] = {}
  for key, value in data.items():
    if isinstance(value, bool) or not isinstance(value, int):
      log.warning(
        "%s: skipping non-integer magic for strategy=%r value=%r",
        STRATEGY_MAGIC_MAP_KEY,
        key,
        value,
      )
      continue
    result[str(key)] = value
  return result


# Deliveries a TRADE report gets before it is given up on: one every
# ``NAK_DELAY_SECONDS`` (5s), so about an hour. Long enough to outlast a
# database restart; a report failing the same way for an hour (a value its
# column cannot hold) is a bug to read in the log, not something to retry
# forever.
TRADE_MAX_DELIVERIES = 720

# Longest a signal waits for the NATS server to confirm it has been received.
# The server answers in milliseconds, and signals are handled one at a time, so
# this is what one signal can cost the next when the connection has gone quiet.
SIGNAL_CONFIRM_TIMEOUT_SECONDS = 2.0


class TradeOutcome(Enum):
  """What happened to one TRADE report — decides ack, NAK or term."""

  PERSISTED = "persisted"
  UNREADABLE = "unreadable"
  RETRY = "retry"


class TradeEventConsumer(JetStreamPullWorker):
  """Consumes TRADE events from JetStream and persists them via a TradeRepository.

  Workers publish their reports as plain core NATS on ``TRADE``; the ``TRADES``
  stream captures them, and this durable pull consumer drains it. A report is
  acked only once it is persisted, so a database outage or a broker restart
  delays it instead of losing it (the core subscription it replaced dropped
  every report that arrived while the write failed). A report that can never
  be read — bad JSON, a schema mismatch — is terminated, not retried.

  When a ``TradeCardService`` is injected, each persisted event is also handed
  to it so the trade's live Telegram card is posted or refreshed for every
  subscribed owner. When a ``SignalBroadcastService`` is injected, the event is recorded
  against the signal's broadcast cycle too, so the public channel message shows
  which workers executed the signal and where each of them stands. Both are
  best-effort and never block persistence.
  """

  worker_name = "trade-worker"
  STREAM = JETSTREAM_TRADE_STREAM
  REPORT_SUBJECT = JETSTREAM_TRADE_SUBJECT

  def __init__(
    self,
    trade_repository: TradeRepository,
    connection: NatsClient | None = None,
    card_service: "TradeCardService | None" = None,
    signal_broadcast_service: "SignalBroadcastService | None" = None,
  ) -> None:
    super().__init__(
      connection=connection,
      stream=self.STREAM,
      subject=self.REPORT_SUBJECT,
      durable=settings.jetstream.TRADE_CONSUMER,
    )
    self._repo = trade_repository
    self._cards = card_service
    self._signal_broadcast = signal_broadcast_service
    self._core_sub: Optional[Subscription] = None

  async def start(self) -> None:
    """Pull from the ``TRADES`` stream, or fall back to core NATS.

    TRADE durability is an improvement, not a precondition: if the stream
    cannot be used (JetStream limits reached, another stream already owning
    the subject), the broker still starts and consumes ``TRADE`` the way it
    did before the stream existed — at most once — and says so at ``error``.
    """
    try:
      await super().start()
    except Exception as exc:
      self._log_core_fallback(exc)
      await self._subscribe_core()
      self._conn.on_new_client(self._subscribe_core)

  async def _resubscribe(self) -> None:
    """The same choice on a new client, or one stream would keep the broker off.

    Only a refusal counts here. No answer at all is a problem of the connection,
    which is rebuilt; falling back over it would cost the reports their
    durability until the next restart.
    """
    self._core_sub = None
    try:
      await super()._resubscribe()
    except APIError as exc:
      self._log_core_fallback(exc)
      await self._subscribe_core()

  def _log_core_fallback(self, exc: Exception) -> None:
    log.error(
      "%s stream unavailable (%s) — consuming %s over core NATS; "
      "reports that fail to persist will be lost",
      self.STREAM,
      exc,
      self.REPORT_SUBJECT,
    )

  async def _subscribe_core(self) -> None:
    self._core_sub = await self._conn.nc.subscribe(
      self.REPORT_SUBJECT, cb=self.handle_subject_trade
    )

  async def stop(self) -> None:
    self._conn.off_new_client(self._subscribe_core)
    if self._core_sub is not None:
      try:
        await self._core_sub.unsubscribe()
      except Exception as exc:
        log.warning("Failed to unsubscribe TRADE listener: %s", exc)
      self._core_sub = None
    await super().stop()

  async def _handle_one(self, msg) -> None:
    """Process one report and settle it according to the outcome."""
    deliveries = delivery_count(msg)
    outcome = await self.handle_subject_trade(msg, deliveries=deliveries)
    if outcome is TradeOutcome.PERSISTED:
      await self._ack(msg)
    elif outcome is TradeOutcome.UNREADABLE:
      await self._term(msg)
    elif deliveries >= TRADE_MAX_DELIVERIES:
      log.error(
        "TRADE report given up after %d deliveries: %r", deliveries, msg.data[:500]
      )
      await self._term(msg)
    else:
      await self._nak(msg)

  async def handle_subject_trade(self, msg, deliveries: int = 1) -> "TradeOutcome":
    """Parse, persist and fan out one TRADE report. Never raises."""
    try:
      raw = msg.data.decode()
      data = json.loads(raw)
      if not isinstance(data, dict):
        raise TypeError(f"expected a JSON object, got {type(data).__name__}")
      event = PositionEvent(**data)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError) as exc:
      log.error("TRADE listener: malformed report: %s | raw=%r", exc, msg.data[:500])
      return TradeOutcome.UNREADABLE
    except ValidationError as exc:
      log.error("TRADE listener: invalid PositionEvent: %s | raw=%s", exc, raw)
      return TradeOutcome.UNREADABLE

    log.info(
      "TRADE event=%s account_id=%s ref_id=%s status=%s",
      event.event,
      event.account_id,
      event.ref_source_id,
      event.status,
    )
    refusal = await self._refusal(event, msg)
    if refusal is not None:
      return refusal
    try:
      follow_exits = await self._may_follow(event, msg)
      trade = await self._repo.upsert_by_position_event(
        event, follow_exits=follow_exits
      )
    except Exception as exc:
      if deliveries <= 1:
        log.exception("Failed to apply TRADE event — left for redelivery: %s", exc)
      else:
        # Logged once with the traceback; the redeliveries of an outage stay
        # at warning so they do not flood the ERROR-to-Telegram forwarder.
        log.warning("Failed to apply TRADE event (delivery %d): %s", deliveries, exc)
      return TradeOutcome.RETRY

    if trade is not None and trade.is_running and not trade.follow_exits:
      await self._not_followed(event, msg)

    if self._cards is not None:
      try:
        await self._cards.handle_event(event, trade)
      except Exception as exc:
        # Card delivery must never break TRADE consumption.
        log.exception("Failed to queue trade card update: %s", exc)

    if self._signal_broadcast is not None:
      try:
        await self._signal_broadcast.record_execution(event, trade)
      except BroadcastRecordError as exc:
        # The cycle's Workers table — and whether the cycle closes — is
        # rebuilt from what this write stores, so a report acked without it
        # leaves the account reading OPENED for good. Redelivery is safe: the
        # trade upsert refuses downgrades, a card edits only on a status
        # change, and an unchanged worker status is dropped.
        if deliveries <= 1:
          log.exception(
            "Failed to record execution on the broadcast cycle — left for "
            "redelivery: %s",
            exc,
          )
        else:
          log.warning(
            "Failed to record execution on the broadcast cycle (delivery %d): %s",
            deliveries,
            exc,
          )
        return TradeOutcome.RETRY
      except Exception as exc:
        # Anything else is a bug in rendering-side code, not a lost write;
        # retrying would not fix it, so the TRADE row stands.
        log.exception("Failed to record execution on the broadcast cycle: %s", exc)

    return TradeOutcome.PERSISTED

  async def _refusal(self, event: PositionEvent, msg) -> "TradeOutcome | None":
    """Why this report must not be applied, or ``None``. With the shared token
    nothing says who sent it, so there is nothing to check."""
    return None

  async def _may_follow(self, event: PositionEvent, msg) -> bool:
    """Whether a position first heard of in this report brings its strategy's exits
    to its worker. With the shared token every worker may listen to everything."""
    return True

  async def _not_followed(self, event: PositionEvent, msg) -> None:
    """An open position was reported whose exits its worker will not get."""


class WorkerTradeEventConsumer(TradeEventConsumer):
  """The same for reports sent under a worker's own login (``TRADE.<login>``).

  The server guarantees who sent a report, by its subject; the body states whose
  account it is about. The two have to agree, or one worker could rewrite the
  trades of another.
  """

  worker_name = "worker-trade-worker"
  STREAM = WORKER_TRADE_STREAM
  REPORT_SUBJECT = WORKER_TRADE_SUBJECT_FILTER

  def __init__(self, *args, workers: "WorkerKeyService", **kwargs) -> None:
    super().__init__(*args, **kwargs)
    self._workers = workers

  async def _refusal(self, event: PositionEvent, msg) -> "TradeOutcome | None":
    login = msg.subject.split(".", 1)[1]
    if not event.gateway:
      log.warning("TRADE report of %s names no gateway — dropped", login)
      return TradeOutcome.UNREADABLE
    try:
      allowed = await self._workers.may_report(
        login,
        market=event.market,
        gateway=event.gateway,
        account_id=event.account_id,
        sent_at=_stored_at(msg),
      )
    except Exception as exc:
      log.warning("Could not check the key of %s — left for redelivery: %s", login, exc)
      return TradeOutcome.RETRY
    if allowed:
      return None
    # Not an error of the broker's: the operator has been told by the key service,
    # and a hostile worker could otherwise fill the error channel at will.
    log.warning(
      "TRADE report dropped: worker %s may not report for account_id=%r ref_id=%r",
      login,
      event.account_id,
      event.ref_source_id,
    )
    return TradeOutcome.UNREADABLE

  async def _may_follow(self, event: PositionEvent, msg) -> bool:
    return await self._workers.may_follow(
      msg.subject.split(".", 1)[1],
      strategy=event.strategy,
      symbol=event.symbol,
      sent_at=_stored_at(msg),
    )

  async def _not_followed(self, event: PositionEvent, msg) -> None:
    await self._workers.report_unfollowed(
      msg.subject.split(".", 1)[1], event.strategy, event.symbol
    )


def _stored_at(msg) -> datetime | None:
  """When JetStream stored *msg*, or ``None`` for a plain core NATS message."""
  try:
    return msg.metadata.timestamp
  except Exception:
    return None


class SystemEventConsumer:
  """Consumes SYSTEM events from NATS and answers the WORKER_CONNECTED handshake.

  Answers with a single WORKER_CONNECTED_ACK carrying the worker's whole initial
  configuration (strategy magic map, retry replay, the account's own settings,
  and the crypto leverage block for crypto workers), because a reply inbox only
  accepts one message.
  """

  SUBJECT = PublishTopicEnum.SYSTEM

  def __init__(
    self,
    setting_repository: SettingRepository,
    account_repository: AccountRepository,
    publisher: SignalPublisher,
    signal_repository: SignalRepository | None = None,
    connection: NatsClient | None = None,
    workers: "WorkerKeyService | None" = None,
  ) -> None:
    self._workers = workers
    self._worker_sub: Optional[Subscription] = None
    self._settings = setting_repository
    self._accounts = account_repository
    self._publisher = publisher
    self._signals = signal_repository
    self._conn = connection or nats_client
    self._sub: Optional[Subscription] = None
    self._crypto_settings_cache: tuple[Optional[str], Optional[str]] | None = None
    self._crypto_settings_cached_at: float = 0.0

  async def start(self) -> None:
    """Subscribe to the SYSTEM subject using the shared NATS connection."""
    await self._subscribe()
    self._conn.on_new_client(self._subscribe)

  async def _subscribe(self) -> None:
    self._sub = await self._conn.nc.subscribe(
      self.SUBJECT.value, cb=self.handle_subject_system
    )
    log.info("NATS system listener subscribed to '%s'", self.SUBJECT.value)
    if self._workers is not None:
      self._worker_sub = await self._conn.nc.subscribe(
        WORKER_CONNECTED_SUBJECT_FILTER, cb=self.handle_worker_connected
      )
      log.info(
        "NATS worker listener subscribed to '%s'", WORKER_CONNECTED_SUBJECT_FILTER
      )

  async def stop(self) -> None:
    """Unsubscribe from the SYSTEM subject and the workers' own."""
    self._conn.off_new_client(self._subscribe)
    for subscription in (self._sub, self._worker_sub):
      if subscription is None:
        continue
      try:
        await subscription.unsubscribe()
      except Exception as exc:
        log.warning("Failed to unsubscribe SYSTEM listener: %s", exc)
    log.info("NATS system listener stopped.")

  async def handle_subject_system(self, msg) -> None:
    """Handle an inbound SYSTEM event.

    When the message carries a reply inbox (``msg.reply`` — the worker used NATS
    ``request``) every outcome is answered on that inbox so the worker's request
    resolves and it can retry on timeout. Without a reply inbox the broker falls
    back to broadcasting the same answer on the SYSTEM subject.

    A message naming any other subject for its reply is dropped. The sender
    picks that subject and the broker may publish everywhere, so answering it
    would write on a strategy, ``ADMIN`` or ``SIGNALS`` for the sender.
    """
    reply_to = getattr(msg, "reply", "") or ""
    if reply_to and reply_to.split(".")[0] != SHARED_INBOX_ROOT:
      log.warning("SYSTEM listener: dropped a message with reply=%r", reply_to)
      return
    event = await self._read_handshake(msg.data.decode(errors="replace"), reply_to)
    if event is not None:
      await self._answer_handshake(event, reply_to, event.strategies)

  async def handle_worker_connected(self, msg) -> None:
    """Handle the handshake of a worker that has its own login.

    The server only lets a worker publish on its own ``WORKER_CONNECTED.<login>``,
    so the subject is who is asking. The strategies it lists are ignored: the key
    says what it may have.
    """
    login = msg.subject.split(".", 1)[1]
    reply_to = getattr(msg, "reply", "") or ""
    if reply_to.split(".")[0] != worker_inbox_prefix(login):
      log.warning("Handshake of %s dropped: reply=%r", login, reply_to)
      return
    event = await self._read_handshake(msg.data.decode(errors="replace"), reply_to)
    if event is None:
      return

    try:
      verdict = await self._workers.authorize(
        login,
        market=event.market,
        gateway=event.gateway,
        account_id=decompose_worker_id(event.account_id, event.market, event.gateway),
      )
      if verdict is not AuthorizationEnum.OK:
        await self._reply_error(reply_to, event.account_id, _REFUSALS[verdict])
        return
      await self._workers.touch(login)
      async with self._workers.unchanged():
        followed = await self._workers.followed_strategies(login)
        await self._answer_handshake(event, reply_to, followed, login)
    except Exception as exc:
      # No answer at all: the worker asks again at once, not in 30 seconds.
      log.error("Handshake of %s left unanswered, it will retry: %s", login, exc)

  async def _read_handshake(
    self, raw: str, reply_to: str
  ) -> SystemWorkerConnectedSignal | None:
    """Parse a WORKER_CONNECTED. ``None`` when it is none, or not a valid one,
    in which case the sender has been told."""
    try:
      data = json.loads(raw)
    except json.JSONDecodeError as exc:
      log.error("SYSTEM listener: malformed JSON: %s | raw=%s", exc, raw)
      await self._reply_error(reply_to, None, "malformed JSON")
      return None

    if not isinstance(data, dict):
      # Valid JSON but not an object (e.g. a bare array or scalar); guard the
      # .get() below so a stray payload can't crash the subscription callback.
      log.error(
        "SYSTEM listener: expected a JSON object, got %s | raw=%s",
        type(data).__name__,
        raw,
      )
      await self._reply_error(reply_to, None, "malformed JSON")
      return None

    if data.get("action") != SystemActionEnum.WORKER_CONNECTED.value:
      # Ignore our own outgoing messages (CRYPTO_LEVERAGE_INIT and the ACK/ERROR
      # replies) and unknown actions; the broker only reacts to worker connect
      # announcements. Peeking at the action first avoids logging validation
      # errors for those.
      return None

    try:
      event = SystemWorkerConnectedSignal(**data)
    except ValidationError as exc:
      log.error("SYSTEM listener: invalid WORKER_CONNECTED: %s | raw=%s", exc, raw)
      await self._reply_error(
        reply_to, data.get("account_id"), "invalid WORKER_CONNECTED payload"
      )
      return None

    log.info(
      "SYSTEM WORKER_CONNECTED account_id=%s market=%s gateway=%s strategies=%s",
      event.account_id,
      event.market,
      event.gateway,
      event.strategies,
    )
    return event

  async def _answer_handshake(
    self,
    event: SystemWorkerConnectedSignal,
    reply_to: str,
    strategies: list[str] | None,
    login: str | None = None,
  ) -> None:
    """Send the worker its whole initial configuration, or why it cannot be built.

    *strategies* scopes the magic map and the replay, ``None`` being all of
    them. *login* is set for a worker that has one: the key then says which of
    these signals may open a position, which is fewer for a worker still holding
    one on a strategy it has lost.
    """
    await self._remember_worker(event)

    # A reply inbox accepts exactly one message, so the whole answer is
    # assembled here and sent as a single ACK: the crypto leverage config
    # (crypto workers only), the magic map (mandatory for every market), and
    # the replay of recent signals so a reconnecting worker catches up on what
    # it missed while offline.
    #
    # The crypto block, the magic map and the account's settings are read strictly:
    # a worker keeps the ACK until it reconnects, so answering "not configured", an
    # empty map or "not blocked" because one read failed would leave it
    # misconfigured for good. A failed read answers WORKER_CONNECTED_ERROR
    # instead: the worker asks again in 30 seconds, opens nothing before its first
    # ACK, and trades on with what it has after that.
    crypto_leverage: Optional[CryptoLeverageConfig] = None
    try:
      if event.market == MarketEnum.CRYPTO.value:
        # Resolved first so a misconfigured crypto worker is rejected before we
        # spend a signals query on a handshake that cannot be answered.
        crypto_leverage = await self._build_crypto_leverage(event.account_id, reply_to)
        if crypto_leverage is None:
          # Settings are missing or invalid; _build_crypto_leverage already
          # replied with the reason. Never follow that with an ACK — a crypto
          # worker must not be told it is configured when it is not.
          return

      magic_map = await self._build_strategy_magic_map(strategies)
    except Exception as exc:
      await self._refuse_unreadable(reply_to, event.account_id, exc)
      return

    retry_signals = await self._build_retry_signals(event.account_id, strategies, login)

    # Read last and answered under the account's lock: a /prevent, /risk or /maxorders
    # given meanwhile has been pushed already, and an older block in the ACK would
    # undo it on the worker.
    async with account_settings_lock(
      decompose_worker_id(event.account_id, event.market, event.gateway),
      event.market,
      event.gateway,
    ):
      try:
        account_settings = await self._build_account_settings(event)
      except Exception as exc:
        await self._refuse_unreadable(reply_to, event.account_id, exc)
        return
      await self._reply_ack(
        reply_to,
        event.account_id,
        strategy_magic_map=magic_map,
        retry_signals=retry_signals,
        settings=account_settings,
        crypto_leverage_init=crypto_leverage,
        strategies=strategies if login is None else self._workers.strategies_of(login),
      )

  async def _refuse_unreadable(
    self, reply_to: str, account_id: str, exc: Exception
  ) -> None:
    """Answer that the database could not be read. The worker asks again later."""
    log.error(
      "SYSTEM handshake account_id=%s: broker settings unreadable, "
      "answering ERROR so the worker retries: %s",
      account_id,
      exc,
    )
    await self._reply_error(reply_to, account_id, "broker settings unavailable")

  async def _remember_worker(self, event: SystemWorkerConnectedSignal) -> None:
    """Store the market/gateway this worker announced on its ``accounts`` row.

    The handshake is the only message that always carries the gateway, and it
    arrives as soon as the worker connects. Recording it here is what lets the
    admin ``/admin/settings/crypto-*`` push address the worker as
    ``<market>-<gateway>-<account_id>``; relying on the TRADE event alone leaves
    a worker that has not traded yet with a NULL gateway and silently skipped.

    ``event.account_id`` is the full worker id, so strip the prefix back to the
    bare account_id the ``accounts`` table is keyed by. Best-effort — a
    bookkeeping failure must not stop the worker's reply.
    """
    account_id = decompose_worker_id(event.account_id, event.market, event.gateway)
    try:
      await self._accounts.upsert_gateway(
        account_id=account_id,
        market=MarketTypeEnum(event.market),
        gateway=event.gateway,
      )
    except Exception as exc:
      log.exception(
        "Failed to record gateway for account_id=%s: %s",
        account_id,
        exc,
      )

  async def _build_account_settings(
    self, event: SystemWorkerConnectedSignal
  ) -> AccountSettings:
    """Return what the account's owner set from the bot (``/prevent``,
    ``/maxorders``), with anything they left unset filled in from the
    broker-wide default.

    The per-account row is read straight from the DB on every handshake —
    deliberately *not* cached like the broker-wide settings: this one is per
    account, so a cache would only ever help a worker that reconnects twice in
    a row, and would be worth a stale block the moment a user runs a command
    mid-storm. The global ``max_open_orders`` it resolves against is uncached
    for the same reason — see :meth:`_get_global_max_open_orders`.

    Raises when either cannot be read, which :meth:`_answer_handshake` turns into
    a refusal. Defaults instead would lift a ``/prevent``, raise the account's own
    cap or drop its risk level until the worker connects again.
    """
    account_id = decompose_worker_id(event.account_id, event.market, event.gateway)
    raw = await self._accounts.get_settings(
      account_id=account_id,
      market=MarketTypeEnum(event.market),
      gateway=event.gateway,
    )
    return resolve_account_settings(
      parse_account_settings(raw, account_id),
      global_max_open_orders=await self._get_global_max_open_orders(),
    )

  async def _get_global_max_open_orders(self) -> int:
    """Read the broker-wide ``max_open_orders`` default — the cap an account
    that set none of its own inherits.

    Deliberately **not** cached, unlike the crypto settings and the magic map.
    The ACK is the *durable* path: whatever a worker is told here is what it
    runs on until it reconnects, so a cached read served inside its TTL does
    not cost an admin "up to the TTL" — it hands a reconnecting worker the old
    cap and leaves it there indefinitely, silently undoing the change for that
    one worker. That is the same argument that keeps the per-account
    ``settings`` read uncached, and it outweighs one ``SELECT`` per handshake:
    the cost is bounded by reconnects, not by signal traffic, and a reconnect
    storm already does one per-account read per worker anyway.
    """
    return parse_global_max_open_orders(
      await self._settings.get_strict(MAX_OPEN_ORDERS_KEY)
    )

  async def _build_strategy_magic_map(
    self, strategies: list[str] | None
  ) -> dict[str, int]:
    """Return the strategy → magic-number map filtered to *strategies*
    (``None`` for the whole map).

    Mandatory for every market, so an empty map is a valid result rather than a
    reason to omit the block — the worker announced no known strategy, or the
    setting is unset/invalid.
    """
    # No strategies → nothing could match anyway, so skip the DB read.
    if strategies == []:
      return {}
    magic_map = await self._get_strategy_magic_map()
    if strategies is None:
      return dict(magic_map)
    return {k: v for k, v in magic_map.items() if k in strategies}

  async def _build_crypto_leverage(
    self, account_id: str, reply_to: str = ""
  ) -> Optional[CryptoLeverageConfig]:
    """Load the crypto settings into a :class:`CryptoLeverageConfig`.

    Returns ``None`` when the settings are missing or invalid, having already
    sent the worker a ``WORKER_CONNECTED_ERROR`` carrying the reason (a no-op
    without a reply inbox) so a requesting worker is not left waiting.
    """
    symbols_raw, leverage_raw = await self._get_crypto_settings()

    if symbols_raw is None or leverage_raw is None:
      log.warning(
        "SYSTEM handshake rejected account_id=%s: "
        "missing crypto settings (%s=%r, %s=%r)",
        account_id,
        CRYPTO_ALLOWED_SYMBOL_KEY,
        symbols_raw,
        CRYPTO_MAX_LEVERAGE_KEY,
        leverage_raw,
      )
      await self._reply_error(reply_to, account_id, "crypto settings not configured")
      return None

    symbols = [s.strip() for s in symbols_raw.split(",") if s.strip()]
    try:
      default_leverage = int(leverage_raw)
    except ValueError:
      log.error(
        "SYSTEM handshake rejected account_id=%s: %s is not an int: %r",
        account_id,
        CRYPTO_MAX_LEVERAGE_KEY,
        leverage_raw,
      )
      await self._reply_error(
        reply_to, account_id, f"{CRYPTO_MAX_LEVERAGE_KEY} is not an integer"
      )
      return None

    if default_leverage <= 0:
      log.error(
        "SYSTEM handshake rejected account_id=%s: %s must be positive, got %r",
        account_id,
        CRYPTO_MAX_LEVERAGE_KEY,
        leverage_raw,
      )
      await self._reply_error(
        reply_to, account_id, f"{CRYPTO_MAX_LEVERAGE_KEY} must be a positive integer"
      )
      return None

    return CryptoLeverageConfig(symbols=symbols, default_leverage=default_leverage)

  async def _build_retry_signals(
    self,
    account_id: str,
    strategies: list[str] | None,
    login: str | None,
  ) -> list[TradingSignal]:
    """Return the replay of the last ``max_retry_timeout`` seconds of signals.

    Those of *strategies*, ``None`` being every strategy, and for a *login* only
    what it would have been sent live (:meth:`WorkerKeyService.may_receive`). Empty when the worker
    has no strategies, or when we have no ``SignalRepository`` wired in (the
    deployment opted out of the replay).
    Query hits are shaped through ``parse_signal`` so the payload matches the
    live SIGNAL messages exactly. Best-effort: a broken lookup or an invalid
    persisted row is logged and the handshake continues with what could be
    read — a missed replay must not cost the worker its whole configuration.
    """
    if self._signals is None or strategies == []:
      return []

    window_seconds = await self._get_max_retry_timeout_seconds()
    try:
      envelopes = await self._signals.list_recent_by_strategies(
        strategies=strategies, since_seconds=window_seconds
      )
    except Exception as exc:
      log.exception(
        "SYSTEM signal replay skipped account_id=%s: signals lookup failed: %s",
        account_id,
        exc,
      )
      return []

    signals: list[TradingSignal] = []
    for envelope in envelopes:
      raw_payload = envelope.get("payload")
      signal_id = envelope.get("signal_id")
      if not isinstance(raw_payload, dict) or not signal_id:
        continue
      try:
        payload = payload_from_stored(raw_payload)
        # Replaying with the persisted row id is what makes the replay
        # recognisable: the worker sees the same signal_id it saw live and
        # drops the duplicate. The cycle id rides along from the payload.
        signal = parse_signal(payload, signal_id)
        if login is not None and not self._workers.may_receive(
          login, signal.strategy, signal.action, signal.symbol
        ):
          continue
        signals.append(signal)
      except Exception as exc:
        # A single bad row must not derail the replay for the rest.
        log.warning(
          "SYSTEM signal replay skipping bad row signal_id=%s: %s", signal_id, exc
        )

    return signals

  async def _get_max_retry_timeout_seconds(self) -> int:
    """Read the ``max_retry_timeout`` broker setting, falling back to the
    default on missing/invalid values."""
    raw = await self._settings.get(MAX_RETRY_TIMEOUT_KEY)
    if raw is None:
      return DEFAULT_MAX_RETRY_TIMEOUT_SECONDS
    try:
      value = int(raw)
    except (TypeError, ValueError):
      log.warning(
        "%s is not an integer: %r — using default %d",
        MAX_RETRY_TIMEOUT_KEY,
        raw,
        DEFAULT_MAX_RETRY_TIMEOUT_SECONDS,
      )
      return DEFAULT_MAX_RETRY_TIMEOUT_SECONDS
    if value <= 0:
      log.warning(
        "%s must be positive, got %r — using default %d",
        MAX_RETRY_TIMEOUT_KEY,
        raw,
        DEFAULT_MAX_RETRY_TIMEOUT_SECONDS,
      )
      return DEFAULT_MAX_RETRY_TIMEOUT_SECONDS
    return value

  async def _get_crypto_settings(self) -> tuple[Optional[str], Optional[str]]:
    """Return (symbols_raw, leverage_raw), reusing a cached read for up to
    ``CRYPTO_SETTINGS_CACHE_TTL_SECONDS``.

    On a cache miss, both settings are fetched with a single ``get_many`` query
    instead of one round trip per key — this is also what makes the read
    atomic: both values reflect the same DB snapshot, so a concurrent
    ``/admin/settings/crypto-*`` write can never land between the two reads.
    Both hits and misses are cached; worst case an operator who just changed a
    setting via the admin API waits up to the TTL for it to reach the next
    handshake. A failed read is neither: it raises (``get_many_strict``) and
    leaves the cache as it was, so a database blip is never remembered as
    "crypto settings not configured".
    """
    now = time.monotonic()
    if (
      self._crypto_settings_cache is not None
      and now - self._crypto_settings_cached_at < CRYPTO_SETTINGS_CACHE_TTL_SECONDS
    ):
      return self._crypto_settings_cache

    values = await self._settings.get_many_strict(
      [CRYPTO_ALLOWED_SYMBOL_KEY, CRYPTO_MAX_LEVERAGE_KEY]
    )
    symbols_raw = values.get(CRYPTO_ALLOWED_SYMBOL_KEY)
    leverage_raw = values.get(CRYPTO_MAX_LEVERAGE_KEY)
    self._crypto_settings_cache = (symbols_raw, leverage_raw)
    self._crypto_settings_cached_at = now
    return self._crypto_settings_cache

  async def _get_strategy_magic_map(self) -> dict[str, int]:
    """Return the parsed strategy → magic-number map.

    Not cached: a change is pushed to the workers connected at that moment, so
    one that connects just after it has only this read to learn it from. A
    failed read raises (``get_strict``): an empty map handed to a worker stays
    with it until it reconnects, so "unreadable" must never pass for "unset".
    """
    return parse_strategy_magic_map(
      await self._settings.get_strict(STRATEGY_MAGIC_MAP_KEY)
    )

  async def _reply_ack(
    self,
    reply_to: str,
    account_id: str,
    *,
    strategy_magic_map: dict[str, int],
    retry_signals: list[TradingSignal],
    settings: AccountSettings,
    crypto_leverage_init: Optional[CryptoLeverageConfig] = None,
    strategies: list[str] | None = None,
  ) -> None:
    """Answer the handshake with the worker's complete initial configuration.

    Delivered on *reply_to* (the request's inbox) so only the worker that asked
    receives it; without a reply inbox it falls back to a broadcast on the
    shared SYSTEM subject that workers filter by ``account_id``.
    """
    try:
      await self._publisher.publish_system_ack(
        subject=reply_to or None,
        account_id=account_id,
        strategy_magic_map=strategy_magic_map,
        retry_signals=retry_signals,
        settings=settings,
        crypto_leverage_init=crypto_leverage_init,
        strategies=strategies,
      )
    except Exception as exc:
      log.warning(
        "Failed to reply WORKER_CONNECTED_ACK account_id=%s: %s", account_id, exc
      )

  async def _reply_error(
    self, reply_to: str, account_id: Optional[str], reason: str
  ) -> None:
    """Tell the worker its handshake could not be fulfilled. No-op when there is
    no reply inbox (fire-and-forget publish)."""
    if not reply_to:
      return
    try:
      await self._publisher.publish_system_error(
        subject=reply_to, account_id=account_id, reason=reason
      )
    except Exception as exc:
      log.warning(
        "Failed to reply WORKER_CONNECTED_ERROR account_id=%s: %s", account_id, exc
      )


# ── Outbound side of NATS ────────────────────────────────────────────────


class NatsPublisher:
  """Publishes trading signals and FLAT directives to subscribers."""

  def __init__(
    self,
    connection: NatsClient | None = None,
    workers: "WorkerKeyService | None" = None,
  ) -> None:
    """*workers* is given when workers have logins of their own; without it
    every message goes out on the subjects the shared token's workers use."""
    self._conn = connection or nats_client
    self._workers = workers

  def _private_subject(self, worker_id: str, kind: str) -> str | None:
    """The subject of the worker trading this account, if it has a login."""
    if self._workers is None:
      return None
    login = self._workers.login_of(worker_id)
    if login is None:
      log.warning("No worker key is tied to %s — no worker hears this", worker_id)
      return None
    return worker_subject(login, kind)

  async def _publish_signal(
    self,
    strategy: str,
    action: SignalActionEnum | str,
    symbol: str,
    payload: bytes,
  ) -> str:
    """Send one signal to whoever trades *strategy*; returns who, for the log.

    With the shared token that is a broadcast on the strategy's own subject. A
    worker with a login is not told which strategies exist: the broker sends it
    its signals one by one.

    A signal nobody is to receive is normal, not a failure: the broker also runs
    as a signal channel with no worker. It needs no connection either.
    """
    if self._workers is None:
      await self._send_confirmed([strategy], payload)
      return "broadcast"
    logins = await self._workers.signal_recipients(strategy, action, symbol)
    if not logins:
      log.info(
        "No worker is to receive %s %s on %s — signal sent to nobody",
        strategy,
        action,
        symbol,
      )
      return "nobody"
    await self._send_confirmed(
      [worker_subject(login, WORKER_SIGNAL_KIND) for login in logins], payload
    )
    return ",".join(logins)

  async def _send_confirmed(self, subjects: list[str], payload: bytes) -> None:
    """Publish *payload* on *subjects* and return once the server has it.

    Raises when that cannot be confirmed. Without this, a publish made while the
    client is reconnecting returns normally and waits in nats-py's memory, and
    the signal is recorded as ``PUBLISHED`` although nobody was sent it.

    It confirms the server, not the workers: core NATS never says who listened.

    The connection is compared before and after because ``flush`` alone is not
    proof. It returns normally, having sent nothing, when the connection is down,
    and after a reconnect it vouches for the new connection only.

    A failure does not mean that nothing arrived — the answer may be what was
    lost. Sending again is safe because the retry carries the same ``signal_id``,
    which a worker does not execute twice.
    """
    if not self._conn.is_connected:
      raise ConnectionError("NATS connection is not established")
    client = self._conn.nc
    reconnects = client.stats["reconnects"]
    for subject in subjects:
      await client.publish(subject, payload)
    await client.flush(timeout=SIGNAL_CONFIRM_TIMEOUT_SECONDS)
    if not client.is_connected or client.stats["reconnects"] != reconnects:
      raise ConnectionError("NATS connection was lost while the signal was sent")

  async def publish_webhook_event(
    self,
    *,
    signal_id: str,
    strategy: str,
    envelope: dict,
    timeout: float | None = None,
    msg_id: str | None = None,
  ) -> None:
    """Persist a raw webhook envelope to JetStream so it can be handled offline.

    The webhook HTTP path calls this to move the entire signal-handling pipeline
    (parse → publish to workers → notify → mark PUBLISHED) into a background
    consumer. TradingView therefore gets its 202 back as soon as the message is
    durably queued, closing the ``server closed the connection unexpectedly``
    failure mode that came from doing the whole pipeline inline.

    *timeout* bounds the wait for the PubAck (nats-py's own default is 5s —
    longer than TradingView waits for the whole request), and *msg_id* is sent
    as ``Nats-Msg-Id`` so JetStream drops a re-enqueue of an envelope whose
    first ack was merely slow instead of storing the alert twice.

    Raises ``ConnectionError`` when the client has no live connection: nats-py
    would otherwise buffer the write and let the caller wait out the full
    timeout for an ack that cannot arrive.
    """
    if not self._conn.is_connected:
      raise ConnectionError("NATS connection is not established")

    subject = _jetstream_subject(strategy)
    payload = json.dumps(envelope, default=str).encode()
    headers = {api.Header.MSG_ID.value: msg_id} if msg_id else None
    ack = await self._conn.js.publish(
      subject, payload, timeout=timeout, headers=headers
    )
    log.info(
      "Enqueued [%s] signal_id=%s msg_id=%s stream_seq=%s duplicate=%s",
      subject,
      signal_id,
      msg_id,
      getattr(ack, "seq", None),
      getattr(ack, "duplicate", False),
    )

  async def publish(self, signal: TradingSignal) -> None:
    """Serialise *signal* and send it to the workers of its strategy."""
    if signal is None:
      log.warning("NatsPublisher.publish called with None signal; skipping.")
      return
    subject = signal.strategy
    payload = signal.model_dump_json().encode()
    receivers = await self._publish_signal(
      subject, signal.action, signal.symbol, payload
    )
    log.info(
      "Published [%s] to=%s signal_id=%s action=%s symbol=%s",
      subject,
      receivers,
      signal.signal_id,
      signal.action,
      signal.symbol,
    )

  async def publish_flat(
    self,
    *,
    signal_id: str,
    symbol: str,
    timestamp: datetime,
    strategy: str,
    signal_uxid: str | None = None,
    exit_reason: str | None = None,
  ) -> None:
    """Send a FLAT (close-all) directive to the workers of *strategy*.

    Carries both ids the LONG/SHORT/TP payloads (a full ``TradingSignal``)
    carry, and for the same reasons: ``signal_id`` is unique per signal, so a
    worker seeing this directive live and then again inside a
    WORKER_CONNECTED_ACK's ``retry_signals`` de-duplicates by id instead of
    guessing on content; ``signal_uxid`` names the trade cycle being closed.
    """
    payload = json.dumps(
      {
        "signal_id": signal_id,
        "signal_uxid": signal_uxid,
        "exit_reason": exit_reason,
        "strategy": strategy,
        "timestamp": timestamp.isoformat(),
        "action": SignalActionEnum.FLAT.value,
        "symbol": symbol,
      }
    ).encode()
    receivers = await self._publish_signal(
      strategy, SignalActionEnum.FLAT, symbol, payload
    )
    log.info(
      "Published [%s] to=%s FLAT directive signal_id=%s signal_uxid=%s symbol=%s",
      strategy,
      receivers,
      signal_id,
      signal_uxid,
      symbol,
    )

  async def publish_admin_signal(self, **kwargs) -> None:
    """Publish an admin signal to workers.

    When the signal is account-scoped (``account_id`` set — ``market``/``gateway``
    are required alongside it) it goes to the per-account private subject
    ``ADMIN.<market>.<gateway>.<account_id>`` (``WORKER.<login>.ADMIN`` for a
    worker with its own login), so only that account's worker
    receives it and no other worker learns the ``account_id``. Otherwise it is
    broadcast on the shared ``ADMIN`` subject for every worker to filter itself.
    """
    signal = AdminSignal(**kwargs)
    if signal.account_id is not None:
      worker_id = compose_worker_id(signal.market, signal.gateway, signal.account_id)
      subject = self._private_subject(
        worker_id, WORKER_ADMIN_KIND
      ) or compose_admin_subject(signal.market, signal.gateway, signal.account_id)
    else:
      subject = PublishTopicEnum.ADMIN.value
    payload = signal.model_dump_json().encode()
    await self._conn.nc.publish(subject, payload)
    log.info(
      "Published [%s] action=%s strategy=%s symbol=%s account_id=%s market=%s "
      "gateway=%s ref_id=%s",
      subject,
      signal.action,
      signal.strategy,
      signal.symbol,
      signal.account_id,
      signal.market,
      signal.gateway,
      signal.ref_id,
    )

  def _system_subject(self, worker_id: str | None) -> str:
    """Where a SYSTEM message for one worker goes."""
    private = worker_id and self._private_subject(worker_id, WORKER_SYSTEM_KIND)
    return private or PublishTopicEnum.SYSTEM.value

  async def publish_system_strategies_update(self, *, login: str, **kwargs) -> None:
    """Tell a connected worker that the operator changed its strategies.

    It carries the magic numbers along: an MT5 worker cannot trade a strategy it
    has no magic for. One that is offline gets both in its next handshake.
    """
    signal = SystemWorkerStrategiesUpdateSignal(**kwargs)
    subject = worker_subject(login, WORKER_SYSTEM_KIND)
    await self._conn.nc.publish(subject, signal.model_dump_json().encode())
    log.info(
      "Published [SYSTEM→%s] action=%s strategies=%s",
      subject,
      signal.action,
      signal.strategies,
    )

  async def publish_system_signal(
    self, *, subject: str | None = None, **kwargs
  ) -> None:
    """Publish a standalone CRYPTO_LEVERAGE_INIT system signal.

    Used by the ``POST /admin/settings/crypto-*`` push to reach workers that are
    already connected; a worker's connect-time copy travels inside its
    WORKER_CONNECTED_ACK instead. When *subject* is given the signal is
    delivered to that one worker; otherwise it is broadcast on the shared SYSTEM
    subject.
    """
    signal = SystemCryptoLeverageInitSignal(**kwargs)
    target = subject or self._system_subject(signal.account_id)
    payload = signal.model_dump_json().encode()
    await self._conn.nc.publish(target, payload)
    log.info(
      "Published [SYSTEM→%s] action=%s account_id=%s symbols=%s default_leverage=%s",
      target,
      signal.action,
      signal.account_id,
      signal.symbols,
      signal.default_leverage,
    )

  async def publish_system_settings_update(
    self, *, subject: str | None = None, **kwargs
  ) -> None:
    """Push a WORKER_SETTINGS_UPDATE to a worker that is already connected.

    Used after an owner changes an account setting from the bot, or an admin
    changes the broker-wide default, so a running worker applies the new value
    straight away instead of at its next handshake. The connect-time copy of the
    same block travels inside WORKER_CONNECTED_ACK.

    When *subject* is given the signal is delivered to that one worker;
    otherwise it is broadcast on the shared SYSTEM subject, where a worker
    filters it by ``account_id``.
    """
    signal = SystemWorkerSettingsUpdateSignal(**kwargs)
    target = subject or self._system_subject(signal.account_id)
    body = signal.model_dump_json()
    await self._conn.nc.publish(target, body.encode())
    log.info(
      "Published [SYSTEM→%s] action=%s account_id=%s | payload=%s",
      target,
      signal.action,
      signal.account_id,
      body,
    )

  async def publish_system_ack(self, *, subject: str | None = None, **kwargs) -> None:
    """Answer a WORKER_CONNECTED handshake with the worker's whole initial
    configuration — magic map, signal replay, account settings and (crypto
    only) leverage config — in the one message a NATS reply inbox accepts.

    Delivered on *subject* (the request's reply inbox) when set, so only the
    worker that asked sees its own configuration; otherwise broadcast on the
    shared SYSTEM subject for a fire-and-forget worker to filter by
    ``account_id``.
    """
    signal = SystemWorkerConnectedAck(**kwargs)
    target = subject or PublishTopicEnum.SYSTEM.value
    body = signal.model_dump_json()
    await self._conn.nc.publish(target, body.encode())
    # The whole handshake answer now lives in this one message, so the payload
    # goes into the log with it: when a worker starts up wrong, this line is
    # the record of exactly what it was told. One per connect, so the volume is
    # bounded by reconnects rather than by traffic.
    log.info(
      "Published [SYSTEM→%s] action=%s account_id=%s strategies=%d retry_signals=%d "
      "crypto_leverage=%s | payload=%s",
      target,
      signal.action,
      signal.account_id,
      len(signal.strategy_magic_map),
      len(signal.retry_signals),
      signal.crypto_leverage_init is not None,
      body,
    )

  async def publish_system_error(self, *, subject: str, **kwargs) -> None:
    """Reply on a worker's request inbox signalling the broker could not build
    the initial configuration; carries a human-readable ``reason``."""
    signal = SystemWorkerConnectedError(**kwargs)
    payload = signal.model_dump_json().encode()
    await self._conn.nc.publish(subject, payload)
    log.warning(
      "Published [SYSTEM→%s] action=%s account_id=%s reason=%s",
      subject,
      signal.action,
      signal.account_id,
      signal.reason,
    )
