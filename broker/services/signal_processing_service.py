"""
broker/services/signal_processing_service.py — webhook pipeline, JetStream
handler pipeline, retry pipeline, and the JetStream consumer that feeds them,
all in one module.

There are three entry points, all built on the same fan-out helper:

* ``enqueue`` — called by the HTTP handler. Verifies the token and pushes the
  raw envelope onto JetStream. Nothing else — no DB write, no block check, no
  publish, no notification. TradingView therefore gets its ``202`` back as
  soon as JetStream ack-s the write, closing the ``server closed the
  connection unexpectedly`` failure mode from holding the request open.

  That ack is waited for under a hard deadline
  (``settings.webhook.ENQUEUE_TIMEOUT``, well inside TradingView's own
  patience), because nats-py otherwise waits 5s for it — long enough for one
  slow ack to fail the delivery as ``request took too long and timed out``.
  An enqueue that overruns the deadline is handed to ``DeferredEnqueuer``
  (below) and the alert still gets its ``202``: the signal keeps being retried
  in the background instead of being lost to a NATS hiccup TradingView will
  never re-deliver.

* ``handle_enqueued`` — called by ``SignalWorker``, the JetStream consumer
  defined below. Runs the block gate, persists the row (``status=QUEUED``,
  ``attempts=SIGNAL_MAX_ATTEMPTS``) and delegates to ``_fanout``. First
  attempt on a signal. The row is keyed by the JetStream message's identity
  (``delivery_key``), so a *redelivery* of a message whose ack was lost finds
  the row it already wrote instead of minting a second ``signal_id``.

* ``retry_signal`` — called by the retry job. Loads the row (already
  persisted), rebuilds the payload from ``row.raw`` and delegates to
  ``_fanout``. Second / third attempt on the same row. An entry passes the
  block, closed-cycle and age gates again first (``_retry_refusal``); an exit
  is always sent.

Whichever way an entry comes by, the exits its strategy is still owed go out
before it (``_send_owed_exits``).

``_fanout`` publishes on the strategy subject and hands the signal to the
broadcaster, which folds it into the one Telegram message that represents its
signal cycle (see ``broker/services/broadcast_service.py``). Its two halves are
recorded separately, because only one of them can be taken back: the row is
flipped to ``PUBLISHED`` as soon as the NATS server has the signal, and
``broadcast_at`` is stamped once the cycle write lands. A publish failure
decrements the row's ``attempts`` (and turns it into ``FAILED`` when it hits
zero) so the retry job knows whether to pick it up again; a cycle-write failure
spends no attempt and is resumed by a redelivery, which retries that write
alone. The halves do not wait for each other either: the subscribers' message is
written on the first attempt even when the publish failed, because the broker
also runs as a signal channel with no worker at all.

The service depends only on abstractions (``SignalRepository``,
``SettingRepository``, ``SignalPublisher``, ``Notifier``, ``SignalBroadcaster``)
so all three flows can be exercised with in-memory fakes. It raises
``SignalError`` for HTTP translation on the enqueue path only.

``SignalWorker`` (a ``JetStreamPullWorker``, see
``broker/services/jetstream_service.py``) pulls envelopes back off JetStream and
hands them to ``handle_enqueued`` — the webhook route only persists the signal and enqueues
it, so splitting the pipeline this way keeps the HTTP request short enough
that TradingView's connection is not held open across the fan-out. JetStream's
own redelivery handles crashes: an envelope is only ``ack``-ed after
``handle_enqueued`` succeeds, so a broker restart mid-processing replays the
message.

``DeferredEnqueuer`` is the safety net behind the webhook's deadline: a
background task that keeps re-publishing envelopes JetStream did not accept in
time. Every attempt reuses the envelope's ``Nats-Msg-Id``, so an ack that was
merely slow (the message *did* land) is de-duplicated by the stream rather
than replayed into a second position.
"""

from __future__ import annotations

import asyncio
import json
import secrets
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from pydantic import ValidationError

from broker.constants import SIGNAL_BLOCKED
from broker.helpers.message_formatter import (
  format_abandoned_entry_message,
  format_blocked_message,
  format_rejected_signal_message,
)
from broker.helpers.signal_helper import (
  is_entry_action,
  parse_signal,
  payload_from_stored,
  payload_idempotency_key,
  signal_age_seconds,
)
from broker.helpers.timezone_helper import to_utc
from broker.interfaces import (
  Notifier,
  SettingRepository,
  SignalBroadcaster,
  SignalPublisher,
  SignalRepository,
)
from broker.logger import get_logger
from broker.nats import (
  JETSTREAM_DUPLICATE_WINDOW_SECONDS,
  JETSTREAM_SIGNAL_STREAM,
  JETSTREAM_SIGNAL_SUBJECT_FILTER,
  NatsClient,
  is_reserved_subject,
)
from broker.schemas.core import SignalActionEnum, SignalStatusEnum
from broker.schemas.webhook_schema import WebhookPayload
from broker.security.redaction import redact_secrets
from broker.services.jetstream_service import JetStreamPullWorker, delivery_count
from broker.settings import settings

log = get_logger(__name__)


# Envelope key the broker's own ``enqueue`` stamps onto the message it writes,
# so ``SignalWorker`` can tell an alert delivered through
# ``POST /secret/webhook`` from one a producer published straight onto
# ``SIGNALS.<strategy>``. It sits beside ``payload``, never inside it: the
# payload schema stays one for every producer, and the idempotency digest is
# taken from the payload alone, so stamping this changes no alert's identity.
# An envelope without it is read as a direct publish — the stricter of the two
# treatments, which is the right way round for a key a producer may not know.
ENVELOPE_SOURCE_KEY = "source"
SOURCE_WEBHOOK = "WEBHOOK"


class SignalError(Exception):
  """Framework-agnostic error carrying an HTTP-ish status code and detail."""

  def __init__(self, status_code: int, detail: str) -> None:
    super().__init__(detail)
    self.status_code = status_code
    self.detail = detail


# Pauses before each in-place retry of an envelope whose handler raised, before
# it is NAK-ed. About seven seconds in all: enough to ride out a database
# failover or a dropped connection, short of JetStream's 30s ack wait.
INLINE_RETRY_DELAYS_SECONDS: tuple[float, ...] = (0.5, 1.0, 2.0, 4.0)


class SignalParseError(Exception):
  """The payload cannot become a ``TradingSignal`` — and never will.

  Raised by the fan-out instead of the parser's own exception so the caller
  can tell a deterministic failure (retrying is pointless) from a transient
  publish failure (retrying is the point).
  """


# Envelopes waiting on a JetStream that would not ack in time. Bounded so a
# prolonged outage cannot grow the process' memory without limit; at
# TradingView's alert cadence this is minutes' worth of backlog.
DEFERRED_QUEUE_MAXSIZE = 500

# How close to the stream's duplicate window a deferred envelope may get before
# its retries stop being de-duplicated by the stream. ``_attempt`` sleeps inside
# the single retry loop and puts a failure back at the *end* of the queue, so
# with a real backlog one envelope can wait far longer than the window: 60
# failing items at ``DEFERRED_ENQUEUE_INTERVAL`` already make one lap of the
# queue 120s. Past the window JetStream no longer recognises the retry's
# ``Nats-Msg-Id``, so a first publish that did land and was only slow to ack is
# stored a second time. The envelope is still published — the row's
# ``idempotency_key`` resolves both stored messages to one signal, so the second
# never reaches a worker, whereas dropping the envelope here would lose an alert
# that may never have been stored at all. Crossing the margin is logged so the
# operator knows the stream may hold a redundant copy.
DEFERRED_DEDUP_MARGIN_SECONDS = 10.0


def _monotonic() -> float:
  """Indirection over ``time.monotonic`` so a test can move this clock without
  also moving the event loop's — patching ``time.monotonic`` itself breaks
  every asyncio timer in the process."""
  return time.monotonic()


@dataclass
class _DeferredEnvelope:
  """One webhook envelope still owed to JetStream."""

  strategy: str
  envelope: dict
  msg_id: str
  attempts: int = field(default=0)
  #: Monotonic clock reading when the webhook handed this envelope over, used
  #: to tell how much of the stream's duplicate window is left for it.
  created_at: float = field(default_factory=_monotonic)

  def age_seconds(self) -> float:
    return _monotonic() - self.created_at


class DeferredEnqueuer:
  """Retries webhook envelopes JetStream did not accept inside the HTTP deadline.

  The webhook path may only spend ``settings.webhook.ENQUEUE_TIMEOUT`` on the
  PubAck before TradingView loses patience, but a NATS blip lasting a second is
  no reason to lose a trading signal that TradingView will never send again. So
  the route hands the envelope here and answers ``202`` immediately, and this
  task keeps trying — every ``interval`` seconds, up to ``max_attempts`` times —
  on the broker's own time.

  Retries carry the original ``msg_id`` as ``Nats-Msg-Id``. If the first
  publish did reach the stream and only its ack was slow, JetStream's
  duplicate window (``JETSTREAM_DUPLICATE_WINDOW_SECONDS``) drops the retry
  instead of handing workers the same alert twice.

  The backlog lives in memory: a broker killed while envelopes are pending
  loses them (they were never durably stored — that is precisely what failed),
  so giving up on one is logged at ``error`` to reach the operator.
  """

  def __init__(
    self,
    publisher: SignalPublisher,
    *,
    interval_seconds: float | None = None,
    max_attempts: int | None = None,
    maxsize: int = DEFERRED_QUEUE_MAXSIZE,
  ) -> None:
    self._publisher = publisher
    self._interval = (
      interval_seconds
      if interval_seconds is not None
      else settings.webhook.DEFERRED_ENQUEUE_INTERVAL
    )
    self._max_attempts = (
      max_attempts
      if max_attempts is not None
      else settings.webhook.DEFERRED_ENQUEUE_MAX_ATTEMPTS
    )
    self._queue: asyncio.Queue[_DeferredEnvelope] = asyncio.Queue(maxsize=maxsize)
    self._task: Optional[asyncio.Task] = None
    # The envelope the loop has taken off the queue and not yet settled. A
    # cancel can land while it waits out the retry interval — off the queue
    # and not yet back on it — so ``stop`` must know about it to not lose it.
    self._in_flight: Optional[_DeferredEnvelope] = None

  @property
  def pending(self) -> int:
    """Envelopes still owed to JetStream."""
    return self._queue.qsize() + (1 if self._in_flight is not None else 0)

  async def start(self) -> None:
    """Launch the retry loop; safe to call once per app lifetime."""
    if self._task is not None and not self._task.done():
      return
    self._task = asyncio.create_task(self._run(), name="webhook-deferred-enqueue")
    log.info(
      "Deferred webhook enqueue worker started (interval=%.1fs max_attempts=%d)",
      self._interval,
      self._max_attempts,
    )

  async def stop(self, drain_timeout: float = 5.0) -> None:
    """Cancel the retry loop, then try every envelope still owed once more.

    The backlog lives only in memory, so whatever is left at shutdown is lost
    with the process. One last publish per envelope, inside *drain_timeout*
    overall, rescues the ones a NATS that has since recovered will take; the
    rest are reported at ``error``.
    """
    if self._task is not None:
      self._task.cancel()
      try:
        await self._task
      except asyncio.CancelledError:
        pass
      self._task = None

    leftovers: list[_DeferredEnvelope] = []
    if self._in_flight is not None:
      leftovers.append(self._in_flight)
      self._in_flight = None
    while not self._queue.empty():
      leftovers.append(self._queue.get_nowait())
      self._queue.task_done()

    lost = await self._drain(leftovers, drain_timeout) if leftovers else 0
    if lost:
      log.error(
        "Deferred webhook enqueue stopped with %d envelope(s) never queued", lost
      )
    log.info("Deferred webhook enqueue worker stopped.")

  async def _drain(self, items: list[_DeferredEnvelope], timeout: float) -> int:
    """Publish *items* once each within *timeout*; return how many failed."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    lost = 0
    for item in items:
      remaining = deadline - loop.time()
      if remaining <= 0:
        lost += 1
        continue
      self._note_dedup_window_spent(item)
      try:
        await asyncio.wait_for(
          self._publisher.publish_webhook_event(
            signal_id="",
            strategy=item.strategy,
            envelope=item.envelope,
            msg_id=item.msg_id,
          ),
          timeout=remaining,
        )
        log.info(
          "Deferred enqueue flushed on shutdown strategy=%s msg_id=%s",
          item.strategy,
          item.msg_id,
        )
      except Exception as exc:
        lost += 1
        log.error(
          "Deferred enqueue lost on shutdown strategy=%s msg_id=%s: %s",
          item.strategy,
          item.msg_id,
          exc,
        )
    return lost

  def submit(self, *, strategy: str, envelope: dict, msg_id: str) -> bool:
    """Take ownership of *envelope*. Synchronous and non-blocking by design —
    it is called from the HTTP handler, which must not wait on anything.

    Returns False when the backlog is full, i.e. the signal is being dropped
    and the caller should say so rather than answer ``202``.
    """
    item = _DeferredEnvelope(strategy=strategy, envelope=envelope, msg_id=msg_id)
    try:
      self._queue.put_nowait(item)
    except asyncio.QueueFull:
      log.error(
        "Deferred webhook enqueue backlog full (%d) — dropping signal "
        "strategy=%s msg_id=%s",
        self._queue.maxsize,
        strategy,
        msg_id,
      )
      return False
    log.warning(
      "Webhook enqueue deferred strategy=%s msg_id=%s backlog=%d",
      strategy,
      msg_id,
      self.pending,
    )
    return True

  async def _run(self) -> None:
    while True:
      item = await self._queue.get()
      self._in_flight = item
      try:
        await self._attempt(item)
        self._in_flight = None
      except asyncio.CancelledError:
        # Leave ``_in_flight`` set: ``stop`` drains it.
        raise
      except Exception as exc:
        self._in_flight = None
        # A bad item must never kill the loop — the next signal still needs it.
        log.exception("Deferred enqueue attempt crashed: %s", exc)
      finally:
        self._queue.task_done()

  def _note_dedup_window_spent(self, item: _DeferredEnvelope) -> None:
    """Report that *item* is too old for JetStream to recognise its ``msg_id``.

    The envelope is still published. Past the window a first publish that did
    land, and was only slow to ack, is stored a second time — but the row's
    ``idempotency_key`` resolves both stored messages to the same signal, so
    the copy never reaches a worker, while dropping the envelope here would
    lose an alert that may never have been stored at all. The warning is what
    tells the operator the stream may now hold it twice.
    """
    budget = JETSTREAM_DUPLICATE_WINDOW_SECONDS - DEFERRED_DEDUP_MARGIN_SECONDS
    if item.age_seconds() < budget:
      return
    log.warning(
      "Deferred enqueue is %.0fs old — past the %.0fs duplicate window, so the "
      "stream may store this alert twice; the row's idempotency key is what "
      "keeps it from reaching a worker twice strategy=%s msg_id=%s attempts=%d",
      item.age_seconds(),
      JETSTREAM_DUPLICATE_WINDOW_SECONDS,
      item.strategy,
      item.msg_id,
      item.attempts,
    )

  async def _attempt(self, item: _DeferredEnvelope) -> None:
    """One publish attempt; re-queues the envelope when it fails again."""
    self._note_dedup_window_spent(item)
    item.attempts += 1
    try:
      await self._publisher.publish_webhook_event(
        signal_id="",
        strategy=item.strategy,
        envelope=item.envelope,
        msg_id=item.msg_id,
      )
    except Exception as exc:
      if item.attempts >= self._max_attempts:
        log.error(
          "Deferred enqueue gave up after %d attempts — signal lost "
          "strategy=%s msg_id=%s: %s",
          item.attempts,
          item.strategy,
          item.msg_id,
          exc,
        )
        return
      log.warning(
        "Deferred enqueue attempt %d/%d failed strategy=%s msg_id=%s: %s",
        item.attempts,
        self._max_attempts,
        item.strategy,
        item.msg_id,
        exc,
      )
      # Wait before re-queueing rather than after picking the item up, so the
      # loop can never spin on a backlog that is failing fast (NATS down
      # raises immediately).
      await asyncio.sleep(self._interval)
      try:
        self._queue.put_nowait(item)
      except asyncio.QueueFull:
        log.error(
          "Deferred enqueue backlog full on retry — signal lost strategy=%s msg_id=%s",
          item.strategy,
          item.msg_id,
        )
      return

    log.info(
      "Deferred enqueue succeeded on attempt %d strategy=%s msg_id=%s",
      item.attempts,
      item.strategy,
      item.msg_id,
    )


def _attempt_number_for_notification(
  attempts_before: int, max_attempts: int | None = None
) -> int | None:
  """Sequence number (1-based) of the current attempt for the Telegram line.

  Rendered as ``Attempt: N`` only for the 2nd and 3rd attempt on a signal —
  the first attempt is the default path and doesn't warrant a marker. Returns
  ``None`` when the line should be suppressed.
  """
  if attempts_before > 2:
    return None
  if max_attempts is None:
    max_attempts = settings.signal.MAX_ATTEMPTS
  return max_attempts - attempts_before + 1


# Why an entry is given up on once its cycle has seen an exit.
_CYCLE_MOVED_ON = (
  "an exit of its cycle has been handled since, so nothing would close it"
)


def _first_fanout_unconfirmed(row) -> bool:
  """A row whose first fan-out started but was never confirmed either way."""
  return row.status == SignalStatusEnum.QUEUED and row.last_attempt is None


def _broadcast_record_owed(row) -> bool:
  """A row the workers already have, whose cycle line was never written.

  The two halves of a fan-out settle separately — see ``_fanout`` — and this
  is the state in between: ``PUBLISHED`` says the publish is done and cannot
  be undone, ``broadcast_at IS NULL`` says the database write that the
  Telegram message is rebuilt from still has to happen. It is the one state a
  redelivery resumes *without* publishing to the workers again.
  """
  return row.status == SignalStatusEnum.PUBLISHED and row.broadcast_at is None


class SignalProcessingService:
  """Coordinates persistence, JetStream enqueue, publishing, and notification."""

  def __init__(
    self,
    *,
    signal_repository: SignalRepository,
    setting_repository: SettingRepository,
    publisher: SignalPublisher,
    notifier: Notifier,
    broadcaster: SignalBroadcaster | None = None,
    webhook_secret: str,
    deferred_enqueuer: Optional[DeferredEnqueuer] = None,
    enqueue_timeout: float | None = None,
    max_attempts: int | None = None,
    max_age_seconds: float | None = None,
    max_age_gates_webhook: bool | None = None,
  ) -> None:
    self._signals = signal_repository
    self._settings = setting_repository
    self._publisher = publisher
    # Operational channel (broker-log chats): the blocked-signal warning and
    # anything else an operator — not a signal subscriber — needs to see.
    self._notifier = notifier
    # Subscriber-facing channel: one edited-in-place message per signal cycle.
    # None disables signal broadcasts entirely (no chats configured, tests).
    self._broadcaster = broadcaster
    self._webhook_secret = webhook_secret
    self._deferred = deferred_enqueuer
    # Injected for tests and alternative wiring; production takes both from
    # the settings, like every other tunable of the pipeline.
    self._enqueue_timeout = (
      enqueue_timeout
      if enqueue_timeout is not None
      else settings.webhook.ENQUEUE_TIMEOUT
    )
    self._max_attempts = (
      max_attempts if max_attempts is not None else settings.signal.MAX_ATTEMPTS
    )
    self._max_age_seconds = (
      max_age_seconds
      if max_age_seconds is not None
      else settings.signal.MAX_AGE_SECONDS
    )
    self._max_age_gates_webhook = (
      max_age_gates_webhook
      if max_age_gates_webhook is not None
      else settings.signal.MAX_AGE_GATES_WEBHOOK
    )
    # The signal worker and the retry job run side by side. Held from reading or
    # storing a signal until it is sent, so an exit cannot slip in between the
    # check of an entry and the entry, nor be sent once more behind it.
    self._send_order = asyncio.Lock()

  # ── Enqueue path (called from the webhook route) ───────────────────

  async def enqueue(self, payload: WebhookPayload) -> Dict[str, Any]:
    """Verify the token and hand the raw envelope to JetStream. Fast path.

    No DB write, no block check, no worker fan-out — everything moved into
    ``handle_enqueued`` so TradingView is not held open across the pipeline.

    The wait for JetStream's ack is capped at
    ``settings.webhook.ENQUEUE_TIMEOUT``; past that the envelope goes to the
    ``DeferredEnqueuer`` and the caller is answered anyway, because a webhook
    delivery TradingView times out is never retried and the signal would
    otherwise be gone.
    """
    self._verify_token(payload)
    envelope = {
      "payload": payload.model_dump(mode="json"),
      ENVELOPE_SOURCE_KEY: SOURCE_WEBHOOK,
    }
    # Derived from the payload, not minted per request, so JetStream's
    # duplicate window de-duplicates *the alert*: a re-publish whose first ack
    # was merely slow, and equally a re-POST of the same alert, are dropped by
    # the stream instead of reaching workers twice. Past that window the row's
    # ``idempotency_key`` is what still catches it (see ``handle_enqueued``).
    msg_id = payload_idempotency_key(payload)
    deadline = self._enqueue_timeout

    try:
      # Belt and braces: the inner timeout is nats-py's own bound on the
      # PubAck, the outer one covers everything else the publish could block
      # on (a stalled socket write, a connection being torn down under it).
      await asyncio.wait_for(
        self._publisher.publish_webhook_event(
          signal_id="",
          strategy=payload.strategy,
          envelope=envelope,
          timeout=deadline,
          msg_id=msg_id,
        ),
        timeout=deadline,
      )
    except Exception as exc:
      return self._defer(payload=payload, envelope=envelope, msg_id=msg_id, exc=exc)

    return {
      "status": "queued",
      "timestamp": payload.timestamp.isoformat(),
    }

  def _defer(
    self,
    *,
    payload: WebhookPayload,
    envelope: dict,
    msg_id: str,
    exc: Exception,
  ) -> Dict[str, Any]:
    """Hand a failed/too-slow enqueue to the background retry queue.

    Raises ``SignalError`` only when the signal really is being dropped (no
    queue wired, or its backlog is full) — a fast ``503`` at least shows up in
    TradingView's alert log, where a timeout tells the operator nothing about
    which side gave up.
    """
    log.warning(
      "JetStream enqueue did not complete within %.2fs strategy=%s: %s",
      self._enqueue_timeout,
      payload.strategy,
      exc,
    )
    if self._deferred is None or not self._deferred.submit(
      strategy=payload.strategy, envelope=envelope, msg_id=msg_id
    ):
      log.error("Enqueue failed and could not be deferred: %s", exc)
      raise SignalError(503, f"Enqueue failed: {exc}")

    return {
      "status": "deferred",
      "timestamp": payload.timestamp.isoformat(),
    }

  # ── Handler path (called from the JetStream consumer) ──────────────

  async def handle_enqueued(
    self,
    payload: WebhookPayload,
    delivery_key: str | None = None,
    redelivered: bool = False,
    source: str | None = None,
  ) -> Dict[str, Any]:
    """First-time processing of a JetStream envelope.

    Checks the block gate (blocked signals get a notification and are dropped
    without persisting — matches the pre-JetStream 403 behaviour aside from
    the fact TradingView already got its 202), then the rejection gates (see
    ``_rejection_reason``, whose refusals *are* persisted, as ``REJECTED``),
    persists the row and delegates to the fan-out. Raises on persist failure so
    JetStream redelivers.

    *source* is the envelope's ``ENVELOPE_SOURCE_KEY``, which says which path
    the alert arrived on — the one thing the payload cannot say, since every
    producer sends the same schema.

    The row this alert may already own is looked up first, and whichever way
    it is found the row decides what happens next:

    * ``QUEUED`` with no recorded attempt: the first fan-out was interrupted
      and may or may not have reached the workers. Fan out again **with the
      same ``signal_id``**, which workers de-duplicate on, so the signal is
      delivered at least once and executed at most once.
    * ``PUBLISHED`` with no ``broadcast_at``: the workers have it and only the
      cycle write is missing. Retry that write alone — nothing is published a
      second time.
    * anything else (``PUBLISHED`` and recorded, ``FAILED``, ``REJECTED``, or a
      recorded failure the retry job now owns): already handled — ack and stop.
      A ``REJECTED`` row is how a refused signal stops costing a gate run and a
      Telegram notice on every one of its redeliveries.

    The lookup is by ``idempotency_key`` — the digest of the payload — and it
    runs on **every** delivery, not only on a redelivery. That costs one
    indexed ``SELECT`` per signal, and it is the only thing that recognises
    one alert arriving as two separate JetStream messages: a producer
    re-publishing to ``SIGNALS.<strategy>``, a replayed request. Without it
    each message minted its own ``signal_id``, which is exactly what workers
    de-duplicate on, so the alert was executed twice.

    *delivery_key* (the stored message's own identity) is still consulted as a
    fallback on a redelivery, because a row written before
    ``idempotency_key`` existed carries only that one — and missing it would
    turn its redelivery into a unique-constraint failure redelivered for ever.
    """
    existing = await self._signals.get_by_idempotency_key(
      payload_idempotency_key(payload)
    )
    if existing is None and delivery_key is not None and redelivered:
      existing = await self._signals.get_by_delivery_key(delivery_key)

    if await self._is_blocked(payload):
      if existing is not None and _first_fanout_unconfirmed(existing):
        # The interrupted first fan-out will not be resumed under a block, and
        # left QUEUED with no recorded attempt the row would sit there for good
        # — the retry job never picks such a row. Close it.
        log.warning(
          "Redelivered signal_id=%s dropped by the block gate — marked FAILED",
          existing.id,
        )
        if not await self._signals.mark_failed(str(existing.id)):
          raise RuntimeError("Failed to mark blocked redelivery as FAILED")
      return {"status": "blocked"}

    if existing is not None:
      return await self._handle_redelivery(existing, payload)

    reason = await self._rejection_reason(payload, source=source)
    if reason is not None:
      return await self._reject(payload, reason=reason, delivery_key=delivery_key)

    async with self._send_order:
      signal_id = await self._signals.log_signal(
        payload, delivery_key=delivery_key, attempts=self._max_attempts
      )
      if not signal_id:
        raise RuntimeError("Failed to persist signal into database")

      return await self._fanout(
        signal_id=signal_id,
        payload=payload,
        attempts_before=self._max_attempts,
      )

  def _freshness_limit_applies(self, source: str | None) -> bool:
    """Whether the freshness limit is enforced for an envelope from *source*.

    The limit exists for producers that stamp the moment a decision was made
    and publish it immediately, which is QTE on ``SIGNALS.<strategy>``. A
    TradingView alert template may interpolate the bar's *open* time instead,
    and holding those to the same limit would refuse every entry on an M5 chart
    the day it is switched on — so the webhook path is covered only when
    ``SIGNAL_MAX_AGE_GATES_WEBHOOK`` says the templates have been checked.
    """
    if self._max_age_seconds <= 0:
      return False
    if source == SOURCE_WEBHOOK:
      return self._max_age_gates_webhook
    return True

  async def _rejection_reason(
    self, payload: WebhookPayload, *, source: str | None
  ) -> str | None:
    """Why this signal must not be forwarded, or ``None`` to let it through.

    Three refusals. The first is about where the signal would go, the others
    about a signal that would command something the market or the broker's own
    records no longer support:

    * **A strategy named after a system subject.** The strategy is the subject
      the fan-out publishes on, with a login that may publish anywhere, so
      ``ADMIN`` or ``$JS.API...`` would put the producer's message where only
      the broker may write. Holds for every action and whatever path it came
      by: the QTE login is kept off those subjects (``config/nats/users.base.conf``)
      and must not reach them through the broker.
    * **A stale entry.** A ``LONG``/``SHORT`` whose ``timestamp`` is further
      than ``SIGNAL_MAX_AGE_SECONDS`` from the broker's clock, in either
      direction — a future stamp is a producer whose clock is wrong, not a
      signal worth acting on. The age is measured at first handling, so an
      envelope that waited out a broker restart or a database outage in the
      stream is refused too. A close is never refused for its age: it still has
      a position to close, and over NATS its producer is not told otherwise.
    * **A close belonging to a rejected cycle.** Its entry was refused, so
      nothing was opened for it to close, and forwarding it would hand a worker
      an orphan ``FLAT`` — which a worker tracking positions per
      ``(strategy, symbol)`` reads as "close everything on this strategy" and
      answers by flattening an unrelated live position. This one holds whatever
      path the close arrived on: the question is what the broker's own records
      say, not who is asking.

    Runs only for an alert that owns no row yet (``handle_enqueued`` checks
    that first), so a redelivery of an accepted entry keeps being finished —
    the gates decide whether to take a signal on, never to undo one.

    A failed cycle lookup raises rather than answering "not rejected": the
    message goes back to JetStream and is retried, because reading "could not
    look" as "the entry is fine" is how an orphan close reaches a worker.
    """
    if is_reserved_subject(payload.strategy):
      return "its strategy has the name of a system subject"

    action = payload.position.action
    if is_entry_action(action):
      if not self._freshness_limit_applies(source):
        return None
      age = signal_age_seconds(payload)
      if abs(age) <= self._max_age_seconds:
        return None
      direction = "old" if age >= 0 else "ahead of the broker clock"
      return (
        f"its timestamp is {abs(age):.1f}s {direction}, past the "
        f"{self._max_age_seconds:g}s limit"
      )

    if await self._signals.cycle_entry_was_rejected(
      strategy=payload.strategy, signal_uxid=payload.signal_uxid
    ):
      return (
        "the entry of its cycle was rejected, so no position was ever opened "
        "for it to close"
      )
    return None

  async def _reject(
    self,
    payload: WebhookPayload,
    *,
    reason: str,
    delivery_key: str | None,
  ) -> Dict[str, Any]:
    """Persist a refused signal as ``REJECTED`` and tell the operator.

    The row is the point. A refusal that left no trace but a log line was
    invisible to everything that reads the broker's state, and a producer
    publishing onto NATS is never told its signal was refused — so the table is
    the only place the decision can be read back from. ``attempts=0`` and the
    terminal status keep it away from the retry job, and
    ``list_recent_by_strategies`` replays only ``PUBLISHED`` and ``QUEUED``
    rows, so a rejection can never turn into a delivery later.

    It also carries the payload's ``idempotency_key``, which is what makes a
    JetStream redelivery of a refused signal find the decision and stop, rather
    than re-running the gate and re-notifying on every delivery for an hour.

    A persist failure raises, like the accepted path's: the envelope goes back
    to JetStream and the refusal is written on the next delivery. Nothing is
    published in the meantime, so retrying costs only the delay.
    """
    log.warning(
      "Signal REJECTED (%s) strategy=%s symbol=%s action=%s signal_uxid=%s "
      "timestamp=%s",
      reason,
      payload.strategy,
      payload.symbol,
      payload.position.action.value,
      payload.signal_uxid,
      payload.timestamp.isoformat(),
    )
    signal_id = await self._signals.log_signal(
      payload,
      delivery_key=delivery_key,
      attempts=0,
      status=SignalStatusEnum.REJECTED,
    )
    if not signal_id:
      raise RuntimeError("Failed to persist rejected signal into database")

    try:
      await self._notifier.send_message(
        format_rejected_signal_message(payload, reason=reason)
      )
    except Exception as exc:
      log.warning("Rejected-signal notification failed: %s", exc)

    return {"status": "rejected", "signal_id": signal_id}

  async def _handle_redelivery(self, row, payload: WebhookPayload) -> Dict[str, Any]:
    """An envelope arrived for an alert that already has a row.

    Either the same stored message came back, or a second message carrying the
    same alert did; the row is what matters either way.
    """
    signal_id = str(row.id)
    if _first_fanout_unconfirmed(row):
      async with self._send_order:
        if is_entry_action(payload.position.action) and await self._cycle_moved_on(
          row, payload
        ):
          return await self._abandon_entry(signal_id, payload, reason=_CYCLE_MOVED_ON)
        log.warning(
          "Signal_id=%s was never confirmed published — fanning out "
          "again under the same signal_id",
          signal_id,
        )
        return await self._fanout(
          signal_id=signal_id,
          payload=payload,
          attempts_before=row.attempts,
        )
    if _broadcast_record_owed(row):
      # The workers have this signal; only the cycle write is missing, and
      # that is all this delivery retries. Publishing again would be the one
      # thing that could turn a database problem into a second position — and
      # with no state to say the publish had already happened, that is exactly
      # what the previous ordering did on every redelivery, for as long as the
      # write kept failing.
      log.warning(
        "Signal_id=%s was published but its broadcast was never recorded — "
        "retrying the cycle write only",
        signal_id,
      )
      await self._broadcast(payload, attempts_before=row.attempts, signal_id=signal_id)
      return {"status": "recorded", "signal_id": signal_id}
    log.info(
      "Signal_id=%s already handled (status=%s) — not re-sent",
      signal_id,
      row.status,
    )
    return {"status": "duplicate", "signal_id": signal_id}

  # ── Retry path (called from the retry job) ─────────────────────────

  async def retry_signal(self, signal_id: str) -> Dict[str, Any]:
    """Second / third attempt on an already-persisted QUEUED signal.

    Loads the row, rebuilds the ``WebhookPayload`` from ``row.raw`` and calls
    the same fan-out helper the first attempt uses, with the ``attempts_before``
    value that drives the failure decrement.

    An **entry** has to pass the gates again first, because the time between two
    attempts is time in which the operator can block signals, the trade can end
    and the price can move. An **exit** is not gated: whatever happened since,
    the position it closes may still be open.
    """
    async with self._send_order:
      # Read under the lock: an entry may just have sent this exit ahead of it.
      return await self._retry(signal_id)

  async def _retry(self, signal_id: str) -> Dict[str, Any]:
    row = await self._signals.get_by_id(signal_id)
    if row is None:
      return {"status": "not_found"}
    if row.status != SignalStatusEnum.QUEUED or row.attempts <= 0:
      # Another worker or the retry job itself may have already handled it.
      return {"status": "skipped", "signal_id": signal_id}
    if not isinstance(row.raw, dict):
      log.error("retry_signal id=%s: row has no usable raw payload", signal_id)
      await self._signals.record_attempt_failure(signal_id)
      return {"status": "invalid", "signal_id": signal_id}

    try:
      payload = payload_from_stored(row.raw)
    except Exception as exc:
      log.exception(
        "retry_signal id=%s: cannot rebuild WebhookPayload: %s", signal_id, exc
      )
      await self._signals.record_attempt_failure(signal_id)
      return {"status": "invalid", "signal_id": signal_id}

    broadcast_owed = row.broadcast_at is None
    if not is_entry_action(payload.position.action):
      return await self._fanout(
        signal_id=signal_id,
        payload=payload,
        attempts_before=row.attempts,
        broadcast_owed=broadcast_owed,
      )

    if await self._is_blocked(payload):
      # ``_is_blocked`` has told the operator.
      return await self._abandon_entry(
        signal_id, payload, reason="signals are blocked", notify=False
      )
    reason = await self._retry_refusal(row, payload)
    if reason is not None:
      return await self._abandon_entry(signal_id, payload, reason=reason)
    return await self._fanout(
      signal_id=signal_id,
      payload=payload,
      attempts_before=row.attempts,
      broadcast_owed=broadcast_owed,
    )

  async def _cycle_moved_on(self, row, payload: WebhookPayload) -> bool:
    """Whether an exit of this entry's trade was taken on after the entry."""
    return await self._signals.cycle_exited_since(
      strategy=payload.strategy,
      signal_uxid=payload.signal_uxid,
      symbol=payload.symbol,
      since=row.createdAt,
    )

  async def _retry_refusal(self, row, payload: WebhookPayload) -> str | None:
    """Why a stored entry must not be sent again, or ``None`` to send it.

    The age runs from the producer's ``timestamp`` when that was current on
    arrival, and from the moment the broker stored the entry otherwise. The row
    does not say which path the signal came by, and a webhook template may stamp
    the bar's open time (see ``_freshness_limit_applies``): measured from that,
    no such entry could ever be retried.
    """
    if await self._cycle_moved_on(row, payload):
      return _CYCLE_MOVED_ON
    if self._max_age_seconds <= 0:
      return None
    received_at = to_utc(row.createdAt)
    age = (datetime.now(timezone.utc) - received_at).total_seconds()
    if abs(signal_age_seconds(payload, received_at)) <= self._max_age_seconds:
      age = max(age, signal_age_seconds(payload))
    if age <= self._max_age_seconds:
      return None
    return f"it is {age:.1f}s old, past the {self._max_age_seconds:g}s limit"

  async def _abandon_entry(
    self, signal_id: str, payload: WebhookPayload, *, reason: str, notify: bool = True
  ) -> Dict[str, Any]:
    """Give up on an entry whose earlier attempt was never confirmed.

    ``FAILED`` and not ``REJECTED``: a publish that timed out may have reached a
    worker all the same, and the exits of a cycle whose entry is ``REJECTED``
    are refused (``cycle_entry_was_rejected``) — which would leave that worker
    holding a position nobody closes.
    """
    log.warning("Entry signal_id=%s not sent again: %s", signal_id, reason)
    if not await self._signals.mark_failed(signal_id):
      raise RuntimeError(f"Failed to mark abandoned entry {signal_id} FAILED")
    if notify:
      try:
        await self._notifier.send_message(
          format_abandoned_entry_message(payload, reason=reason)
        )
      except Exception as exc:
        log.warning("Abandoned-entry notification failed: %s", exc)
    return {"status": "abandoned", "signal_id": signal_id}

  # ── Shared fan-out ─────────────────────────────────────────────────

  async def _fanout(
    self,
    *,
    signal_id: str,
    payload: WebhookPayload,
    attempts_before: int,
    broadcast_owed: bool = True,
  ) -> Dict[str, Any]:
    """Publish to workers and notify; record success or attempt failure.

    Called with ``_send_order`` held.

    *broadcast_owed* is ``False`` on a retry whose first attempt already wrote
    the signal onto its Telegram cycle.
    """
    try:
      if is_entry_action(payload.position.action):
        await self._send_owed_exits(payload.strategy)
      await self._publish(payload, signal_id)
    except SignalParseError as exc:
      # Deterministic: the same payload fails the same way on every attempt,
      # so give up now rather than spend the remaining retries on it.
      log.error("Signal %s cannot be parsed, marked FAILED: %s", signal_id, exc)
      if not await self._signals.mark_failed(signal_id):
        # Left QUEUED with no attempt recorded, nothing would ever revisit
        # the row; raising hands it back to JetStream redelivery instead.
        raise RuntimeError(f"Failed to mark unparseable signal {signal_id} FAILED")
      return {"status": "invalid", "signal_id": signal_id}
    except Exception as exc:
      log.exception(
        "Fan-out publish failed signal_id=%s attempts_before=%d: %s",
        signal_id,
        attempts_before,
        exc,
      )
      if await self._signals.record_attempt_failure(signal_id) is None:
        # The retry job only picks rows with a recorded attempt; one that could
        # not be recorded goes back to JetStream redelivery instead.
        raise RuntimeError(
          f"Fan-out failed and the attempt could not be recorded: {signal_id}"
        ) from exc
      if broadcast_owed:
        try:
          await self._broadcast(
            payload, attempts_before=attempts_before, signal_id=signal_id
          )
        except Exception as broadcast_exc:
          # Still owed, so the next attempt writes it.
          log.exception(
            "Broadcast of unpublished signal_id=%s failed: %s",
            signal_id,
            broadcast_exc,
          )
      return {
        "status": "retry_scheduled",
        "signal_id": signal_id,
        "attempts_before": attempts_before,
      }

    # The publish above cannot be undone, so it is recorded *first* and on its
    # own: that is the invariant. Only then is the cycle write attempted, and a
    # failure there leaves the row ``PUBLISHED`` with ``broadcast_at`` NULL —
    # the state ``_handle_redelivery`` resumes by retrying the write alone.
    # Without that split every redelivery re-ran the whole fan-out, publishing
    # to the workers again for as long as the database write kept failing.
    #
    # Only a redelivery resumes it: on the retry-job path the JetStream message
    # was acked long ago and ``list_retryable`` sees no ``QUEUED`` row, so a
    # cycle write that fails on a *retried* signal stays owed and its line is
    # missing from the message. That path only runs for a signal whose publish
    # had already failed once, and the alternative — leaving the row QUEUED so
    # the job re-picks it — is what made every retry publish again.
    #
    # Deliberately *not* routed through ``record_attempt_failure``: the workers
    # already have the signal, so spending attempts on a database problem would
    # mark FAILED a signal that was in fact delivered, and a FAILED row is also
    # dropped from the reconnect replay.
    #
    # Raising when the status cannot be written is the price of relying on it:
    # a row left QUEUED with no recorded attempt is one nothing ever revisits
    # (the retry job skips it), so it goes back to JetStream instead.
    if not await self._signals.mark_published(signal_id):
      raise RuntimeError(f"Signal {signal_id} was published but not recorded")
    if broadcast_owed:
      await self._broadcast(
        payload, attempts_before=attempts_before, signal_id=signal_id
      )

    return {
      "status": "accepted",
      "signal_id": signal_id,
      "timestamp": payload.timestamp.isoformat(),
    }

  async def _send_owed_exits(self, strategy: str) -> None:
    """Send the exits of *strategy* whose publish failed, before an entry goes.

    A worker that holds one position per symbol closes by strategy and symbol,
    not by trade cycle: an exit that arrives behind the next entry closes the
    position that entry has just opened.

    Raises when one cannot be sent, which holds the entry back. That costs the
    exit none of its attempts, or a burst of entries would use them up; the
    retry job keeps counting, and an exit it has given up on is not owed any
    more, so an entry is never held for good.
    """
    for row in await self._signals.list_owed_exits(strategy):
      signal_id = str(row.id)
      try:
        payload = payload_from_stored(row.raw)
        await self._publish(payload, signal_id)
      except (SignalParseError, ValidationError) as exc:
        # It can never be sent, so there is nothing to wait for. The retry job
        # comes to the same result and closes the row.
        log.warning("Owed exit signal_id=%s cannot be sent: %s", signal_id, exc)
        continue
      if not await self._signals.mark_published(signal_id):
        raise RuntimeError(f"Exit {signal_id} was published but not recorded")
      log.info("Owed exit signal_id=%s sent ahead of a new entry", signal_id)
      if row.broadcast_at is None:
        try:
          await self._broadcast(
            payload, attempts_before=row.attempts, signal_id=signal_id
          )
        except Exception as exc:
          # Its own line only; the entry does not wait for that.
          log.exception("Broadcast of owed exit %s failed: %s", signal_id, exc)

  # ── Steps ──────────────────────────────────────────────────────────

  def _verify_token(self, payload: WebhookPayload) -> None:
    if not self._webhook_secret:
      raise SignalError(500, "Webhook secret not configured")
    # Constant-time, so response timing cannot be used to guess the token
    # byte by byte.
    if not secrets.compare_digest(
      payload.token.encode(), self._webhook_secret.encode()
    ):
      log.warning("Invalid token received in webhook payload")
      raise SignalError(401, "Invalid token received in webhook payload")

  async def _is_blocked(self, payload: WebhookPayload) -> bool:
    # ``get_strict`` raises on a failed read instead of answering "not set":
    # the gate fails closed, the handler NAKs, and JetStream redelivers once
    # the database answers again — rather than a block an operator switched
    # on being skipped because one read timed out.
    if await self._settings.get_strict(SIGNAL_BLOCKED) != "1":
      return False
    log.warning("Signal blocked: %s is enabled", SIGNAL_BLOCKED)
    try:
      await self._notifier.send_message(format_blocked_message(payload))
    except Exception as exc:
      log.warning("Blocked-signal notification failed: %s", exc)
    return True

  async def _publish(self, payload: WebhookPayload, signal_id: str) -> None:
    if payload.position.action == SignalActionEnum.FLAT:
      await self._publish_flat(payload, signal_id)
    else:
      await self._publish_signal(payload, signal_id)

  async def _publish_flat(self, payload: WebhookPayload, signal_id: str) -> None:
    """Publish the FLAT directive with both ids, like a full TradingSignal:
    ``signal_id`` identifies this directive, ``signal_uxid`` the cycle."""
    flat_symbol = payload.symbol.split(":")[-1].upper().strip()
    await self._publisher.publish_flat(
      signal_id=signal_id,
      signal_uxid=payload.signal_uxid,
      symbol=flat_symbol,
      timestamp=payload.timestamp,
      strategy=payload.strategy,
    )

  async def _publish_signal(self, payload: WebhookPayload, signal_id: str) -> None:
    try:
      signal = parse_signal(payload, signal_id)
    except Exception as exc:
      log.exception("Signal parse error for %s: %s", payload.symbol, exc)
      # A parse failure is not transient — raise the sentinel so the caller
      # marks the row FAILED instead of retrying it.
      raise SignalParseError(str(exc)) from exc

    await self._publisher.publish(signal=signal)

  async def _broadcast(
    self,
    payload: WebhookPayload,
    *,
    attempts_before: int,
    signal_id: str | None = None,
  ) -> None:
    """Fold the signal into its cycle's Telegram message.

    The service no longer formats anything itself: the broadcaster owns the
    cycle (``strategy`` + ``signal_uxid``), the message ids per chat and the
    rendering, because a signal is a line inside a longer-lived message rather
    than a message of its own.

    Failures are **not** swallowed. No Telegram call happens here — the
    broadcaster only writes to the database, and that write is the record the
    message is rebuilt from, so losing it silently left the cycle wrong for
    good. Letting it raise hands the signal back to JetStream redelivery; see
    the ordering note in ``_fanout``.

    On success the row is stamped, which is what stops a later delivery from
    retrying this write. The stamp is taken even when no broadcaster is wired
    or Telegram is off: nothing is owed in either case. A failed stamp is only
    logged — the row then reads as still owed, and re-recording the event is a
    no-op because the cycle de-duplicates on ``signal_id``.
    """
    if self._broadcaster is not None:
      await self._broadcaster.broadcast(
        payload,
        attempt_number=_attempt_number_for_notification(
          attempts_before, self._max_attempts
        ),
        signal_id=signal_id,
      )
    if signal_id is not None and not await self._signals.mark_broadcast_recorded(
      signal_id
    ):
      log.warning(
        "Signal_id=%s broadcast recorded but broadcast_at not stamped — a "
        "redelivery will record it again, which the cycle de-duplicates",
        signal_id,
      )


def delivery_key_for(msg) -> str | None:
  """Identity of a stored JetStream message that survives its redelivery.

  The stream sequence names the stored message and does not change when it is
  redelivered; the time the stream stored it is paired with it so a stream
  that is recreated — and restarts its sequence at 1 — cannot collide with an
  older row. ``Nats-Msg-Id`` is deliberately not used: it is chosen by the
  producer and JetStream only de-duplicates it inside the stream's duplicate
  window, so a producer that reuses an id later would have its new signal
  mistaken for the old one for good.

  ``None`` when the message carries no metadata (a hand-built message in a
  test), which turns the redelivery check off for it.
  """
  try:
    metadata = msg.metadata
    return (
      f"seq:{metadata.stream}:{metadata.sequence.stream}"
      f"@{metadata.timestamp.isoformat()}"
    )
  except Exception:
    return None


# Deliveries one SIGNALS envelope gets before it is given up on. The handler
# NAKs with ``NAK_DELAY_SECONDS`` (5s) between deliveries, so this is about an
# hour of retrying — long enough to outlast a database restart or a failover.
# A handler still failing the same way after an hour is not waiting on
# anything transient, and the alert behind it is far too stale to send to a
# worker, so it is terminated with an ERROR to read in the log instead of
# being redelivered for ever. Mirrors ``TRADE_MAX_DELIVERIES``.
SIGNAL_MAX_DELIVERIES = 720


class SignalWorker(JetStreamPullWorker):
  """Pulls ``SIGNALS`` envelopes and hands them to ``SignalProcessingService``."""

  worker_name = "signal-worker"

  def __init__(
    self,
    service: SignalProcessingService,
    connection: NatsClient | None = None,
    *,
    inline_retry_delays: tuple[float, ...] = INLINE_RETRY_DELAYS_SECONDS,
  ) -> None:
    super().__init__(
      connection=connection,
      stream=JETSTREAM_SIGNAL_STREAM,
      subject=JETSTREAM_SIGNAL_SUBJECT_FILTER,
      durable=settings.jetstream.SIGNAL_CONSUMER,
    )
    self._service = service
    self._inline_retry_delays = inline_retry_delays

  async def _handle_one(self, msg) -> None:
    """Deserialize one envelope, run the pipeline, ack or NAK accordingly."""
    try:
      envelope = json.loads(msg.data.decode())
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
      log.error(
        "SIGNAL envelope: malformed JSON: %s | raw=%s",
        exc,
        redact_secrets(msg.data.decode(errors="replace")),
      )
      # A malformed envelope will never become valid — term instead of NAK so
      # JetStream stops redelivering it.
      await self._term(msg)
      return

    raw_payload = envelope.get("payload") if isinstance(envelope, dict) else None
    if not isinstance(raw_payload, dict):
      log.error("SIGNAL envelope: missing payload: %s", redact_secrets(envelope))
      await self._term(msg)
      return

    # Which path the alert arrived on. Only the broker's own webhook enqueue
    # stamps it, so anything else — a producer publishing straight onto
    # ``SIGNALS.<strategy>`` — reads as ``None``.
    source = envelope.get(ENVELOPE_SOURCE_KEY)

    try:
      payload = WebhookPayload(**raw_payload)
    except ValidationError as exc:
      # ``str(exc)`` echoes each offending input — the token among them.
      log.error(
        "SIGNAL envelope: invalid WebhookPayload: %s",
        exc.errors(include_url=False, include_input=False),
      )
      await self._term(msg)
      return

    delivery_key = delivery_key_for(msg)
    deliveries = delivery_count(msg)
    redelivered = deliveries > 1

    # ``handle_enqueued`` records per-attempt failures onto the persisted row
    # itself (attempts / last_attempt / FAILED), and the message is ack-ed on
    # those too — a NAK would only make JetStream redeliver, racing the
    # DB-tracked retry job. Only an exception that fell out of the service
    # (the block gate could not be read, the persist failed) is retried here.
    #
    # In place first, holding the stream's order: signals of one cycle must
    # reach the workers in sequence, and a NAK sends this envelope to the back
    # while the next one — perhaps its own FLAT — goes ahead. Only once the
    # in-place retries are spent is it NAK-ed for a delayed redelivery.
    delays = iter(self._inline_retry_delays)
    while True:
      try:
        await self._service.handle_enqueued(
          payload=payload,
          delivery_key=delivery_key,
          redelivered=redelivered,
          source=source,
        )
        break
      except Exception as exc:
        delay = next(delays, None)
        if delay is None:
          if deliveries >= SIGNAL_MAX_DELIVERIES:
            log.error(
              "SIGNAL envelope given up after %d deliveries strategy=%s symbol=%s: %s",
              deliveries,
              payload.strategy,
              payload.symbol,
              exc,
            )
            await self._term(msg)
            return
          log.exception(
            "SIGNAL handler failed: %s — leaving for JetStream redelivery", exc
          )
          await self._nak(msg)
          return
        log.warning("SIGNAL handler failed: %s — retrying in %.1fs", exc, delay)
        await self._in_progress(msg)
        await asyncio.sleep(delay)
        # The failed attempt may have written the row before it raised.
        redelivered = True

    await self._ack(msg)
