import asyncio
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Optional

import pytest

from broker.helpers.signal_helper import payload_idempotency_key
from broker.schemas.core import SignalActionEnum, SignalStatusEnum
from broker.schemas.publisher_schema import TradingSignal
from broker.schemas.webhook_schema import PositionSchema, WebhookPayload
from broker.services.signal_processing_service import (
  ENVELOPE_SOURCE_KEY,
  SOURCE_WEBHOOK,
  DeferredEnqueuer,
  SignalError,
  SignalProcessingService,
)
from broker.settings import settings


# ── In-memory fakes implementing the Protocols ──────────────────────


class FakeSignalRepository:
  def __init__(self, return_id: str | None = None, existing: dict | None = None):
    self.return_id = return_id or str(uuid.uuid4())
    self.logged: list[WebhookPayload] = []
    self.published_ids: list[str] = []
    self.failed_ids: list[str] = []
    self.marked_failed_ids: list[str] = []
    self.broadcast_recorded_ids: list[str] = []
    # Set to make the stamp fail, standing in for a row that stays owed.
    self.stamp_fails = False
    self.idempotency_lookups: list[str] = []
    self.delivery_lookups: list[str] = []
    # The status each log_signal call was asked to write, so a test can tell a
    # persisted rejection from a persisted queue entry.
    self.logged_statuses: list[SignalStatusEnum] = []
    # What cycle_entry_was_rejected answers, and what it was asked about.
    self.cycle_rejected = False
    self.cycle_lookup_raises = False
    self.cycle_lookups: list[tuple[str, str | None]] = []
    # Rows keyed by str(uuid). Each row is a SimpleNamespace with attributes
    # matching the ORM Signal model fields the service touches.
    self._rows: dict[str, SimpleNamespace] = {}
    if existing is not None:
      self._rows[existing["id"]] = SimpleNamespace(**existing)

  async def log_signal(
    self,
    payload,
    *,
    delivery_key=None,
    attempts=None,
    status=SignalStatusEnum.QUEUED,
  ):
    self.logged.append(payload)
    self.logged_statuses.append(status)
    if self.return_id == "__persist_fail__":
      return None
    row_id = self.return_id
    self._rows[row_id] = SimpleNamespace(
      id=uuid.UUID(row_id),
      status=status,
      attempts=attempts if attempts is not None else settings.signal.MAX_ATTEMPTS,
      last_attempt=None,
      broadcast_at=None,
      delivery_key=delivery_key,
      # Both keys are written by the real repository, so the redelivery and
      # the same-alert-twice paths are exercised on the same shape of row.
      idempotency_key=payload_idempotency_key(payload),
      # Stored like the real repository: without the webhook token, so the
      # retry path is exercised on exactly what it reads in production.
      raw=payload.model_dump(mode="json", exclude={"token"}),
    )
    return row_id

  async def cycle_entry_was_rejected(self, *, strategy, signal_uxid):
    self.cycle_lookups.append((strategy, signal_uxid))
    if self.cycle_lookup_raises:
      raise RuntimeError("database unavailable")
    return self.cycle_rejected

  async def get_by_delivery_key(self, delivery_key):
    self.delivery_lookups.append(delivery_key)
    for row in self._rows.values():
      if getattr(row, "delivery_key", None) == delivery_key:
        return row
    return None

  async def get_by_idempotency_key(self, idempotency_key):
    self.idempotency_lookups.append(idempotency_key)
    for row in self._rows.values():
      if getattr(row, "idempotency_key", None) == idempotency_key:
        return row
    return None

  async def mark_failed(self, signal_id):
    self.marked_failed_ids.append(signal_id)
    row = self._rows.get(signal_id)
    if row is None:
      return False
    row.status = SignalStatusEnum.FAILED
    row.attempts = 0
    return True

  async def mark_published(self, signal_id: str) -> bool:
    self.published_ids.append(signal_id)
    row = self._rows.get(signal_id)
    if row is not None:
      row.status = SignalStatusEnum.PUBLISHED
    return True

  async def mark_broadcast_recorded(self, signal_id: str) -> bool:
    self.broadcast_recorded_ids.append(signal_id)
    if self.stamp_fails:
      return False
    row = self._rows.get(signal_id)
    if row is None:
      return False
    row.broadcast_at = datetime.now(timezone.utc)
    return True

  async def get_by_id(self, signal_id: str) -> Optional[SimpleNamespace]:
    return self._rows.get(signal_id)

  async def record_attempt_failure(self, signal_id: str) -> Optional[SimpleNamespace]:
    self.failed_ids.append(signal_id)
    row = self._rows.get(signal_id)
    if row is None:
      return None
    row.last_attempt = datetime.now(timezone.utc)
    if row.attempts <= 1:
      row.attempts = 0
      row.status = SignalStatusEnum.FAILED
    else:
      row.attempts -= 1
    return row

  async def list_retryable(self, retry_interval_seconds: int):
    return []

  async def list_recent_by_strategies(self, strategies, since_seconds):
    return []


class FakeSettingRepository:
  def __init__(self, blocked: bool = False):
    self.values = {"signal_blocked": "1" if blocked else "0"}
    self.read_fails = False

  async def get(self, key):
    return self.values.get(key)

  async def get_strict(self, key):
    if self.read_fails:
      raise RuntimeError("database unavailable")
    return self.values.get(key)

  async def get_many(self, keys):
    return {k: v for k, v in self.values.items() if k in keys and v is not None}

  async def set(self, key, value):
    self.values[key] = value
    return True


class FakePublisher:
  def __init__(self, publish_fails: bool = False):
    self.enqueued: list[dict] = []
    self.published: list[TradingSignal] = []
    self.flats: list[tuple] = []
    self._publish_fails = publish_fails
    # Set to make the next N enqueues fail, standing in for a NATS blip.
    self.enqueue_failures = 0
    self.enqueue_hangs = False

  async def publish_webhook_event(
    self, *, signal_id, strategy, envelope, timeout=None, msg_id=None
  ):
    if self.enqueue_hangs:
      await asyncio.sleep(3600)
    if self.enqueue_failures > 0:
      self.enqueue_failures -= 1
      raise RuntimeError("jetstream unavailable")
    self.enqueued.append(
      {
        "signal_id": signal_id,
        "strategy": strategy,
        "envelope": envelope,
        "timeout": timeout,
        "msg_id": msg_id,
      }
    )

  async def publish(self, signal):
    if self._publish_fails:
      raise RuntimeError("worker publish failed")
    self.published.append(signal)

  async def publish_flat(
    self, *, signal_id, signal_uxid=None, symbol, timestamp, strategy
  ):
    if self._publish_fails:
      raise RuntimeError("worker publish failed")
    self.flats.append((signal_id, signal_uxid, symbol, timestamp, strategy))

  async def publish_admin_signal(self, **kwargs):
    return None

  async def publish_system_signal(self, **kwargs):
    return None

  async def publish_system_ack(self, **kwargs):
    return None

  async def publish_system_error(self, **kwargs):
    return None


class FakeNotifier:
  def __init__(self):
    self.messages: list[str] = []

  async def send_message(self, message_text):
    self.messages.append(message_text)


class FakeBroadcaster:
  """Records what the service handed to the broadcaster.

  The service no longer formats the signal itself — that is the dispatcher's
  job — so a test that used to inspect the rendered message body now checks
  what payload / attempt number the broadcaster was fed instead.
  """

  def __init__(self):
    self.calls: list[tuple[WebhookPayload, int | None]] = []
    self.signal_ids: list[str | None] = []

  async def broadcast(self, payload, *, attempt_number=None, signal_id=None):
    self.calls.append((payload, attempt_number))
    self.signal_ids.append(signal_id)


async def _wait_until(predicate, timeout: float = 2.0) -> None:
  """Poll *predicate* until it holds, so tests never sleep on a fixed guess."""
  loop = asyncio.get_running_loop()
  deadline = loop.time() + timeout
  while loop.time() < deadline:
    if predicate():
      return
    await asyncio.sleep(0.01)
  raise AssertionError("condition not reached within timeout")


def _payload(action=SignalActionEnum.LONG, token="secret", **overrides):
  base = dict(
    strategy="strat",
    symbol="OANDA:XAUUSD",
    timeframe="60",
    timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc),
    position=PositionSchema(action=action, price=100.0, quantity=1.0),
    token=token,
  )
  base.update(overrides)
  return WebhookPayload(**base)


def _make_service(
  *,
  blocked=False,
  signal_id=None,
  secret="secret",
  publish_fails=False,
  deferred_enqueuer=None,
  broadcaster=None,
  # The shared fixtures carry a fixed 2026-01-01 timestamp, so the freshness
  # gate is off unless a test turns it on.
  max_age_seconds=0,
  # Most tests drive handle_enqueued with no source, which is the direct-NATS
  # path the limit was written for; the webhook knob only matters where a test
  # passes source=SOURCE_WEBHOOK.
  max_age_gates_webhook=False,
):
  publisher = FakePublisher(publish_fails=publish_fails)
  notifier = FakeNotifier()
  broadcaster = broadcaster if broadcaster is not None else FakeBroadcaster()
  signal_repo = FakeSignalRepository(return_id=signal_id)
  service = SignalProcessingService(
    signal_repository=signal_repo,
    setting_repository=FakeSettingRepository(blocked=blocked),
    publisher=publisher,
    notifier=notifier,
    broadcaster=broadcaster,
    webhook_secret=secret,
    deferred_enqueuer=deferred_enqueuer,
    max_age_seconds=max_age_seconds,
    max_age_gates_webhook=max_age_gates_webhook,
  )
  return service, publisher, notifier, broadcaster, signal_repo


# ── Enqueue path (webhook route) ─────────────────────────────────────


async def test_enqueue_only_pushes_to_jetstream_no_side_effects():
  service, publisher, notifier, broadcaster, signal_repo = _make_service()
  result = await service.enqueue(_payload())

  assert result["status"] == "queued"
  # The webhook route is a fast path: no DB write, no notify, no worker publish.
  assert signal_repo.logged == []
  assert publisher.published == []
  assert publisher.flats == []
  assert notifier.messages == []
  # Only the JetStream enqueue happens.
  assert len(publisher.enqueued) == 1
  enq = publisher.enqueued[0]
  assert enq["strategy"] == "strat"
  assert enq["envelope"]["payload"]["symbol"] == "OANDA:XAUUSD"
  # No signal_id yet — DB row is created in the handler.
  assert enq["signal_id"] == ""


async def test_enqueue_of_flat_signal_also_uses_jetstream():
  service, publisher, _, _, _ = _make_service()
  result = await service.enqueue(_payload(action=SignalActionEnum.FLAT))
  assert result["status"] == "queued"
  assert publisher.flats == []
  assert len(publisher.enqueued) == 1


async def test_invalid_token_raises_401():
  service, _, _, _, _ = _make_service()
  with pytest.raises(SignalError) as exc:
    await service.enqueue(_payload(token="wrong"))
  assert exc.value.status_code == 401


async def test_missing_secret_raises_500():
  service, _, _, _, _ = _make_service(secret="")
  with pytest.raises(SignalError) as exc:
    await service.enqueue(_payload())
  assert exc.value.status_code == 500


async def test_enqueue_does_not_check_block_gate():
  # Block gate lives in the handler now — the webhook must return fast.
  service, publisher, notifier, _, _ = _make_service(blocked=True)
  result = await service.enqueue(_payload())
  assert result["status"] == "queued"
  assert notifier.messages == []
  assert len(publisher.enqueued) == 1


async def test_enqueue_failure_without_a_deferred_queue_raises_503():
  service, publisher, _, _, _ = _make_service()

  async def boom(**_kwargs):
    raise RuntimeError("jetstream down")

  publisher.publish_webhook_event = boom  # type: ignore[assignment]
  with pytest.raises(SignalError) as exc:
    await service.enqueue(_payload())
  # 503, not a hung request: TradingView reports a refusal it can show the
  # operator instead of "request took too long and timed out".
  assert exc.value.status_code == 503


async def test_enqueue_carries_the_deadline_and_a_dedup_id():
  service, publisher, _, _, _ = _make_service()
  await service.enqueue(_payload())

  enq = publisher.enqueued[0]
  assert enq["timeout"] == settings.webhook.ENQUEUE_TIMEOUT
  assert enq["msg_id"]


async def test_slow_enqueue_is_deferred_and_still_answers(monkeypatch):
  monkeypatch.setattr(settings.webhook, "ENQUEUE_TIMEOUT", 0.05)
  deferred = DeferredEnqueuer(FakePublisher(), interval_seconds=0.01)
  service, publisher, _, _, _ = _make_service(deferred_enqueuer=deferred)
  publisher.enqueue_hangs = True

  started = asyncio.get_running_loop().time()
  result = await service.enqueue(_payload())
  elapsed = asyncio.get_running_loop().time() - started

  # The alert is answered inside the deadline instead of waiting out nats-py's
  # 5s PubAck timeout, and the envelope is kept for the background retry.
  assert result["status"] == "deferred"
  assert elapsed < 1.0
  assert deferred.pending == 1


async def test_deferred_enqueue_retries_until_jetstream_accepts():
  publisher = FakePublisher()
  publisher.enqueue_failures = 2
  deferred = DeferredEnqueuer(publisher, interval_seconds=0.01)
  await deferred.start()
  try:
    deferred.submit(strategy="strat", envelope={"payload": {}}, msg_id="mid-1")
    await _wait_until(lambda: publisher.enqueued)
  finally:
    await deferred.stop()

  assert len(publisher.enqueued) == 1
  # Same id on every attempt, so an enqueue whose first ack was merely slow is
  # dropped by JetStream rather than replayed into a second position.
  assert publisher.enqueued[0]["msg_id"] == "mid-1"


async def test_deferred_enqueue_gives_up_after_max_attempts():
  publisher = FakePublisher()
  publisher.enqueue_failures = 99
  deferred = DeferredEnqueuer(publisher, interval_seconds=0.01, max_attempts=3)
  await deferred.start()
  try:
    deferred.submit(strategy="strat", envelope={"payload": {}}, msg_id="mid-2")
    await _wait_until(lambda: deferred.pending == 0 and publisher.enqueue_failures < 99)
    await asyncio.sleep(0.05)
  finally:
    await deferred.stop()

  # 99 - 3 attempts spent; the envelope is dropped rather than retried forever.
  assert publisher.enqueue_failures == 96
  assert publisher.enqueued == []


async def test_deferred_enqueue_keeps_publishing_past_the_dedup_window(monkeypatch):
  """Past the stream's duplicate window JetStream no longer recognises the
  envelope's ``Nats-Msg-Id``, so a first attempt that did land may be stored a
  second time. The envelope is published anyway and the window is only
  reported: the row's ``idempotency_key`` resolves both stored messages to one
  signal, while dropping the envelope here would lose an alert that may never
  have been stored at all."""
  import broker.services.signal_processing_service as module

  publisher = FakePublisher()
  publisher.enqueue_failures = 1
  deferred = DeferredEnqueuer(publisher, interval_seconds=0.01, max_attempts=99)
  # Only the enqueuer's clock is moved; the event loop keeps its own. Driving
  # ``_attempt`` directly keeps this deterministic — the retry loop would race
  # the clock jump.
  clock = {"now": 1_000.0}
  monkeypatch.setattr(module, "_monotonic", lambda: clock["now"])
  item = module._DeferredEnvelope(
    strategy="strat",
    envelope={"payload": {}},
    msg_id="mid-old",
    created_at=clock["now"],
  )

  # Inside the window, a failure is retried as before.
  await deferred._attempt(item)
  assert item.attempts == 1
  assert publisher.enqueue_failures == 0
  assert publisher.enqueued == []

  # Past it, the publish still happens — and this one succeeds.
  clock["now"] += module.JETSTREAM_DUPLICATE_WINDOW_SECONDS
  await deferred._attempt(item)
  assert item.attempts == 2
  assert [entry["msg_id"] for entry in publisher.enqueued] == ["mid-old"]

  # Same on the shutdown flush: the leftover is published, not written off.
  assert await deferred._drain([item], 1.0) == 0
  assert [entry["msg_id"] for entry in publisher.enqueued] == ["mid-old", "mid-old"]


async def test_deferred_enqueue_warns_once_the_dedup_window_is_spent(caplog):
  """The operator has to learn that the stream may hold a redundant copy."""
  import logging

  import broker.services.signal_processing_service as module

  deferred = DeferredEnqueuer(FakePublisher(), interval_seconds=0.01)
  item = module._DeferredEnvelope(
    strategy="strat", envelope={"payload": {}}, msg_id="mid-old", created_at=0.0
  )

  with caplog.at_level(logging.WARNING):
    deferred._note_dedup_window_spent(item)

  assert "duplicate window" in caplog.text


async def test_enqueue_reports_503_when_the_backlog_is_full():
  deferred = DeferredEnqueuer(FakePublisher(), interval_seconds=0.01, maxsize=1)
  service, publisher, _, _, _ = _make_service(deferred_enqueuer=deferred)
  publisher.enqueue_failures = 2

  first = await service.enqueue(_payload())
  assert first["status"] == "deferred"

  with pytest.raises(SignalError) as exc:
    await service.enqueue(_payload())
  assert exc.value.status_code == 503


# ── Handler path (JetStream consumer) ────────────────────────────────


async def test_handle_enqueued_persists_publishes_notifies_and_marks_published():
  service, publisher, notifier, broadcaster, signal_repo = _make_service()
  result = await service.handle_enqueued(payload=_payload())

  assert result["status"] == "accepted"
  assert len(signal_repo.logged) == 1
  assert len(publisher.published) == 1
  assert publisher.published[0].symbol == "XAUUSD"
  # The signal itself is handed to the broadcaster, not to the notifier —
  # a signal is one line in a longer-lived cycle message.
  assert len(broadcaster.calls) == 1
  assert notifier.messages == []
  assert signal_repo.published_ids == [result["signal_id"]]


async def test_handle_enqueued_flat_uses_publish_flat():
  service, publisher, notifier, broadcaster, signal_repo = _make_service()
  payload = _payload(action=SignalActionEnum.FLAT)
  result = await service.handle_enqueued(payload=payload)

  assert result["status"] == "accepted"
  # signal_id identifies this directive; signal_uxid ties it back to the cycle.
  assert publisher.flats == [
    (
      result["signal_id"],
      payload.signal_uxid,
      "XAUUSD",
      datetime(2026, 1, 1, tzinfo=timezone.utc),
      "strat",
    )
  ]
  assert publisher.published == []
  assert signal_repo.published_ids == [result["signal_id"]]


async def test_handle_enqueued_blocked_signal_notifies_and_drops():
  service, publisher, notifier, broadcaster, signal_repo = _make_service(blocked=True)
  result = await service.handle_enqueued(payload=_payload())
  assert result["status"] == "blocked"
  # A blocked signal is not persisted and is not fanned out.
  assert signal_repo.logged == []
  assert publisher.published == []
  assert publisher.flats == []
  # But the operator is still notified — a *block* is an operational event, not
  # a signal, so it stays on the notifier and never reaches the broadcaster.
  assert len(notifier.messages) == 1
  assert broadcaster.calls == []


async def test_handle_enqueued_persist_failure_raises_for_jetstream_redelivery():
  service, _, _, _, _ = _make_service(signal_id="__persist_fail__")
  with pytest.raises(RuntimeError):
    await service.handle_enqueued(payload=_payload())


async def test_handle_enqueued_publish_failure_records_attempt_and_returns():
  service, publisher, notifier, broadcaster, signal_repo = _make_service(
    publish_fails=True
  )
  result = await service.handle_enqueued(payload=_payload())
  assert result["status"] == "retry_scheduled"
  assert len(signal_repo.failed_ids) == 1
  # No broadcast / mark_published on a failed fan-out — the signal never
  # reached workers, so it must not appear in the cycle message either.
  assert notifier.messages == []
  assert broadcaster.calls == []
  assert signal_repo.published_ids == []
  # Row is still QUEUED with one attempt consumed.
  row = signal_repo._rows[result["signal_id"]]
  assert row.status == SignalStatusEnum.QUEUED
  assert row.attempts == settings.signal.MAX_ATTEMPTS - 1


# ── Retry path (retry job) ───────────────────────────────────────────


async def test_retry_signal_replays_fanout_and_marks_published_on_success():
  publisher = FakePublisher()
  notifier = FakeNotifier()
  broadcaster = FakeBroadcaster()
  signal_id = str(uuid.uuid4())
  signal_repo = FakeSignalRepository(
    existing={
      "id": signal_id,
      "status": SignalStatusEnum.QUEUED,
      "attempts": 2,
      "last_attempt": datetime(2026, 1, 1, tzinfo=timezone.utc),
      "raw": _payload().model_dump(mode="json"),
    }
  )
  service = SignalProcessingService(
    signal_repository=signal_repo,
    setting_repository=FakeSettingRepository(),
    publisher=publisher,
    notifier=notifier,
    broadcaster=broadcaster,
    webhook_secret="secret",
  )

  result = await service.retry_signal(signal_id)
  assert result["status"] == "accepted"
  assert len(publisher.published) == 1
  assert signal_repo.published_ids == [signal_id]
  # Second attempt overall: attempts=2 on entry → attempt number 2.
  assert broadcaster.calls[0][1] == 2


async def test_retry_signal_rebuilds_a_row_stored_without_the_token():
  """``signals.raw`` no longer holds the webhook token; the retry path must
  still rebuild and fan the signal out from it."""
  publisher = FakePublisher()
  signal_id = str(uuid.uuid4())
  raw = _payload().model_dump(mode="json", exclude={"token"})
  assert "token" not in raw
  signal_repo = FakeSignalRepository(
    existing={
      "id": signal_id,
      "status": SignalStatusEnum.QUEUED,
      "attempts": 2,
      "last_attempt": datetime(2026, 1, 1, tzinfo=timezone.utc),
      "raw": raw,
    }
  )
  service = SignalProcessingService(
    signal_repository=signal_repo,
    setting_repository=FakeSettingRepository(),
    publisher=publisher,
    notifier=FakeNotifier(),
    broadcaster=FakeBroadcaster(),
    webhook_secret="secret",
  )

  result = await service.retry_signal(signal_id)

  assert result["status"] == "accepted"
  assert len(publisher.published) == 1
  assert publisher.published[0].signal_uxid == raw["signal_uxid"]
  assert signal_repo.published_ids == [signal_id]


async def test_retry_signal_missing_row_returns_not_found():
  service, _, _, _, _ = _make_service()
  result = await service.retry_signal(str(uuid.uuid4()))
  assert result["status"] == "not_found"


async def test_retry_signal_skips_when_already_published():
  publisher = FakePublisher()
  signal_id = str(uuid.uuid4())
  signal_repo = FakeSignalRepository(
    existing={
      "id": signal_id,
      "status": SignalStatusEnum.PUBLISHED,
      "attempts": 0,
      "last_attempt": None,
      "raw": _payload().model_dump(mode="json"),
    }
  )
  service = SignalProcessingService(
    signal_repository=signal_repo,
    setting_repository=FakeSettingRepository(),
    publisher=publisher,
    notifier=FakeNotifier(),
    webhook_secret="secret",
  )
  result = await service.retry_signal(signal_id)
  assert result["status"] == "skipped"
  assert publisher.published == []


async def test_retry_signal_publish_failure_records_attempt_failure():
  publisher = FakePublisher(publish_fails=True)
  signal_id = str(uuid.uuid4())
  signal_repo = FakeSignalRepository(
    existing={
      "id": signal_id,
      "status": SignalStatusEnum.QUEUED,
      "attempts": 2,
      "last_attempt": None,
      "raw": _payload().model_dump(mode="json"),
    }
  )
  service = SignalProcessingService(
    signal_repository=signal_repo,
    setting_repository=FakeSettingRepository(),
    publisher=publisher,
    notifier=FakeNotifier(),
    webhook_secret="secret",
  )
  result = await service.retry_signal(signal_id)
  assert result["status"] == "retry_scheduled"
  assert signal_repo.failed_ids == [signal_id]


# ── Broadcaster wiring (handler + retry path) ────────────────────────


async def test_handle_enqueued_hands_payload_to_broadcaster():
  """A fanned-out signal is fed to the broadcaster with the entry payload."""
  service, _, _, broadcaster, _ = _make_service()
  payload = _payload()
  await service.handle_enqueued(payload=payload)
  assert len(broadcaster.calls) == 1
  fed_payload, attempt = broadcaster.calls[0]
  assert fed_payload.signal_uxid == payload.signal_uxid
  # First attempt has no marker — it is the default path.
  assert attempt is None


async def test_broadcaster_receives_flat_the_same_way():
  service, _, _, broadcaster, _ = _make_service()
  await service.handle_enqueued(payload=_payload(action=SignalActionEnum.FLAT))
  assert len(broadcaster.calls) == 1
  assert broadcaster.calls[0][0].position.action == SignalActionEnum.FLAT


async def test_a_failed_broadcast_record_is_handed_back_to_jetstream():
  """The broadcast write is the durable record the message is rebuilt from.

  Swallowing a failed write left the cycle missing that line for good: the row
  went PUBLISHED, so neither the retry job nor a redelivery revisited it. It
  now raises, and the row says exactly how far the fan-out got — PUBLISHED,
  with no ``broadcast_at`` — which is the state a redelivery resumes from.
  """

  class ExplodingBroadcaster:
    async def broadcast(self, payload, *, attempt_number=None, signal_id=None):
      raise RuntimeError("broadcast table unreachable")

  service, _, _, _, signal_repo = _make_service(broadcaster=ExplodingBroadcaster())

  with pytest.raises(RuntimeError, match="broadcast table unreachable"):
    await service.handle_enqueued(payload=_payload())

  # No attempt was spent: the workers already have the signal, so burning
  # attempts would mark FAILED something that was in fact sent.
  assert signal_repo.failed_ids == []
  row = signal_repo._rows[signal_repo.return_id]
  assert row.status == SignalStatusEnum.PUBLISHED
  assert row.broadcast_at is None
  assert row.last_attempt is None


async def test_a_redelivery_retries_the_cycle_write_without_republishing():
  """The fix for the unbounded re-publication: once the workers have the
  signal, a failing cycle write must be the only thing a redelivery retries.
  Re-running the publish on each of them is what could turn a database
  problem into a second position."""
  broadcaster = FakeBroadcaster()
  service, publisher, _, _, signal_repo = _make_service(broadcaster=broadcaster)
  signal_id = await signal_repo.log_signal(_payload(), delivery_key="seq:abc")
  row = signal_repo._rows[signal_id]
  row.status = SignalStatusEnum.PUBLISHED
  row.broadcast_at = None

  result = await service.handle_enqueued(
    payload=_payload(), delivery_key="seq:abc", redelivered=True
  )

  assert result == {"status": "recorded", "signal_id": signal_id}
  # The cycle write ran again — and nothing was published a second time.
  assert broadcaster.signal_ids == [signal_id]
  assert publisher.published == []
  assert publisher.flats == []
  assert row.broadcast_at is not None


async def test_a_recorded_broadcast_is_not_retried_by_a_later_delivery():
  """``broadcast_at`` is what closes the resume path, so an ordinary duplicate
  stays a no-op instead of re-recording the event on every delivery."""
  broadcaster = FakeBroadcaster()
  service, publisher, _, _, signal_repo = _make_service(broadcaster=broadcaster)

  first = await service.handle_enqueued(payload=_payload(), delivery_key="seq:abc")
  second = await service.handle_enqueued(
    payload=_payload(), delivery_key="seq:abc", redelivered=True
  )

  signal_id = first["signal_id"]
  assert second == {"status": "duplicate", "signal_id": signal_id}
  assert broadcaster.signal_ids == [signal_id]
  assert signal_repo._rows[signal_id].broadcast_at is not None


async def test_a_signal_published_but_not_recorded_goes_back_to_jetstream():
  """``mark_published`` is what the resume path reads, so a status that could
  not be written is handed back rather than acked: the row would otherwise sit
  QUEUED with no recorded attempt, which nothing ever revisits."""
  service, publisher, _, broadcaster, signal_repo = _make_service()

  async def refuse(signal_id: str) -> bool:
    signal_repo.published_ids.append(signal_id)
    return False

  signal_repo.mark_published = refuse

  with pytest.raises(RuntimeError, match="published but not recorded"):
    await service.handle_enqueued(payload=_payload())

  assert len(publisher.published) == 1
  # The cycle write is never attempted on a row whose state is unknown.
  assert broadcaster.calls == []


async def test_a_failed_stamp_leaves_the_row_owed_without_failing_the_signal():
  """The stamp is audit metadata: losing it must not fail a delivery the
  workers and the cycle both completed. The row then reads as still owed, and
  re-recording the event is a no-op the cycle de-duplicates."""
  service, _, _, broadcaster, signal_repo = _make_service()
  signal_repo.stamp_fails = True

  result = await service.handle_enqueued(payload=_payload())

  assert result["status"] == "accepted"
  assert len(broadcaster.calls) == 1
  assert signal_repo._rows[result["signal_id"]].broadcast_at is None


async def test_the_broadcaster_is_told_which_signal_the_event_belongs_to():
  """``signal_id`` on the event is what lets a replay be recognised wherever
  it lands in the cycle's event list."""
  service, _, _, broadcaster, _ = _make_service()

  result = await service.handle_enqueued(payload=_payload())

  assert broadcaster.signal_ids == [result["signal_id"]]


async def test_second_and_third_attempts_carry_the_attempt_number():
  publisher = FakePublisher()
  broadcaster = FakeBroadcaster()
  # Two rows so we can retry each once with attempts=2 and attempts=1.
  raw = _payload().model_dump(mode="json")
  signal_repo = FakeSignalRepository()
  signal_repo._rows["11111111-1111-1111-1111-111111111111"] = SimpleNamespace(
    id=uuid.UUID("11111111-1111-1111-1111-111111111111"),
    status=SignalStatusEnum.QUEUED,
    attempts=2,
    last_attempt=None,
    raw=raw,
  )
  signal_repo._rows["22222222-2222-2222-2222-222222222222"] = SimpleNamespace(
    id=uuid.UUID("22222222-2222-2222-2222-222222222222"),
    status=SignalStatusEnum.QUEUED,
    attempts=1,
    last_attempt=None,
    raw=raw,
  )
  service = SignalProcessingService(
    signal_repository=signal_repo,
    setting_repository=FakeSettingRepository(),
    publisher=publisher,
    notifier=FakeNotifier(),
    broadcaster=broadcaster,
    webhook_secret="secret",
  )

  await service.retry_signal("11111111-1111-1111-1111-111111111111")
  await service.retry_signal("22222222-2222-2222-2222-222222222222")

  # attempts=2 → 2nd attempt overall, attempts=1 → 3rd attempt overall.
  assert [n for _, n in broadcaster.calls] == [2, 3]


async def test_broadcaster_is_optional():
  """Wiring the service without a broadcaster silently disables broadcasts."""
  publisher = FakePublisher()
  signal_repo = FakeSignalRepository()
  service = SignalProcessingService(
    signal_repository=signal_repo,
    setting_repository=FakeSettingRepository(),
    publisher=publisher,
    notifier=FakeNotifier(),
    webhook_secret="secret",
    max_age_seconds=0,
  )
  result = await service.handle_enqueued(payload=_payload())
  # The signal still gets fanned out and marked published; the broadcast just
  # never happens, which is what "no broadcaster" is supposed to mean.
  assert result["status"] == "accepted"
  assert signal_repo.published_ids == [result["signal_id"]]


# ── Redelivery, fail-closed gate, permanent parse failures ───────────


async def test_redelivery_of_a_published_signal_is_not_fanned_out_again():
  service, publisher, notifier, broadcaster, signal_repo = _make_service()
  first = await service.handle_enqueued(payload=_payload(), delivery_key="seq:abc")
  assert first["status"] == "accepted"

  # JetStream hands the same message back (its ack was lost).
  again = await service.handle_enqueued(
    payload=_payload(), delivery_key="seq:abc", redelivered=True
  )

  assert again == {"status": "duplicate", "signal_id": first["signal_id"]}
  assert len(signal_repo.logged) == 1
  assert len(publisher.published) == 1


async def test_redelivery_of_an_interrupted_first_fanout_reuses_the_signal_id():
  service, publisher, notifier, broadcaster, signal_repo = _make_service()
  signal_id = signal_repo.return_id
  # The first delivery persisted the row, then the broker died before the
  # fan-out was confirmed: QUEUED, no attempt recorded.
  await signal_repo.log_signal(_payload(), delivery_key="seq:abc")

  result = await service.handle_enqueued(
    payload=_payload(), delivery_key="seq:abc", redelivered=True
  )

  assert result["status"] == "accepted"
  assert result["signal_id"] == signal_id
  # No second row, and the workers see the id they de-duplicate on.
  assert len(signal_repo.logged) == 1
  assert [signal.signal_id for signal in publisher.published] == [signal_id]


async def test_redelivery_with_a_recorded_failure_is_left_to_the_retry_job():
  service, publisher, notifier, broadcaster, signal_repo = _make_service()
  signal_id = await signal_repo.log_signal(_payload(), delivery_key="seq:abc")
  await signal_repo.record_attempt_failure(signal_id)

  result = await service.handle_enqueued(
    payload=_payload(), delivery_key="seq:abc", redelivered=True
  )

  assert result["status"] == "duplicate"
  assert publisher.published == []


async def test_signals_without_a_delivery_key_are_persisted_each_time():
  """Two *different* alerts still get a row each.

  ``_payload()`` mints a fresh ``signal_uxid`` per call, so these two differ
  and therefore key differently — the idempotency key merges identical alerts,
  not merely similar ones.
  """
  service, publisher, notifier, broadcaster, signal_repo = _make_service()
  await service.handle_enqueued(payload=_payload())
  await service.handle_enqueued(payload=_payload())
  assert len(signal_repo.logged) == 2


async def test_block_gate_fails_closed_when_the_setting_cannot_be_read():
  service, publisher, notifier, broadcaster, signal_repo = _make_service()
  service._settings.read_fails = True

  with pytest.raises(RuntimeError):
    await service.handle_enqueued(payload=_payload(), delivery_key="seq:abc")

  # Nothing persisted, nothing sent: the worker NAKs and JetStream redelivers.
  assert signal_repo.logged == []
  assert publisher.published == []


async def test_parse_failure_marks_the_signal_failed_without_retrying(monkeypatch):
  import broker.services.signal_processing_service as module

  def broken_parse(payload, signal_id):
    raise ValueError("unknown timeframe")

  monkeypatch.setattr(module, "parse_signal", broken_parse)
  service, publisher, notifier, broadcaster, signal_repo = _make_service()

  result = await service.handle_enqueued(payload=_payload())

  assert result["status"] == "invalid"
  assert signal_repo.marked_failed_ids == [result["signal_id"]]
  assert signal_repo.failed_ids == []
  assert signal_repo._rows[result["signal_id"]].status == SignalStatusEnum.FAILED
  assert broadcaster.calls == []


async def test_max_attempts_and_enqueue_timeout_can_be_injected():
  publisher = FakePublisher()
  signal_repo = FakeSignalRepository()
  service = SignalProcessingService(
    signal_repository=signal_repo,
    setting_repository=FakeSettingRepository(),
    publisher=publisher,
    notifier=FakeNotifier(),
    webhook_secret="secret",
    enqueue_timeout=0.25,
    max_attempts=7,
    max_age_seconds=0,
  )
  await service.enqueue(_payload())
  assert publisher.enqueued[0]["timeout"] == 0.25

  result = await service.handle_enqueued(payload=_payload(), delivery_key=None)
  assert result["status"] == "accepted"
  # The row's budget is the injected one, not the settings default.
  assert signal_repo._rows[result["signal_id"]].attempts == 7


# ── DeferredEnqueuer shutdown drain ─────────────────────────────────


async def test_stop_flushes_envelopes_still_queued():
  publisher = FakePublisher()
  # Never started: the envelope sits in the queue, as it would behind a
  # NATS outage, until shutdown.
  deferred = DeferredEnqueuer(publisher, interval_seconds=10)
  deferred.submit(strategy="strat", envelope={"payload": {}}, msg_id="mid-1")

  await deferred.stop()

  assert [item["msg_id"] for item in publisher.enqueued] == ["mid-1"]
  assert deferred.pending == 0


async def test_stop_drains_the_envelope_waiting_out_its_retry_interval(caplog):
  publisher = FakePublisher()
  publisher.enqueue_failures = 1
  deferred = DeferredEnqueuer(publisher, interval_seconds=10, max_attempts=5)
  await deferred.start()
  deferred.submit(strategy="strat", envelope={"payload": {}}, msg_id="mid-1")
  # The first attempt fails; the loop now sleeps with the envelope off the
  # queue. Cancelling it there used to lose the envelope silently.
  await _wait_until(lambda: publisher.enqueue_failures == 0)
  assert deferred.pending == 1

  await deferred.stop()

  assert [item["msg_id"] for item in publisher.enqueued] == ["mid-1"]


async def test_stop_reports_envelopes_it_could_not_flush(caplog):
  import logging

  publisher = FakePublisher()
  publisher.enqueue_failures = 10
  deferred = DeferredEnqueuer(publisher, interval_seconds=10)
  deferred.submit(strategy="strat", envelope={"payload": {}}, msg_id="mid-1")

  with caplog.at_level(logging.ERROR):
    await deferred.stop()

  assert publisher.enqueued == []
  assert "1 envelope(s) never queued" in caplog.text


async def test_every_delivery_looks_the_alert_up_by_its_content():
  """One indexed SELECT per signal, by idempotency key — including the first
  delivery, which is the only way a second *message* carrying the same alert
  can be recognised. The delivery key is not consulted on a first delivery."""
  service, publisher, notifier, broadcaster, signal_repo = _make_service()
  payload = _payload()

  await service.handle_enqueued(payload=payload, delivery_key="seq:abc")

  assert signal_repo.idempotency_lookups == [payload_idempotency_key(payload)]
  assert signal_repo.delivery_lookups == []


async def test_the_same_alert_in_two_messages_opens_one_position():
  """The gap this key exists for: a producer re-publishing straight to
  ``SIGNALS.<strategy>`` produced a second stored message, and with only the
  per-message ``delivery_key`` to go on the broker minted a second
  ``signal_id`` — which is exactly what a worker de-duplicates on, so the
  alert was executed twice."""
  service, publisher, _, broadcaster, signal_repo = _make_service()
  payload = _payload(signal_uxid="9F2C4B7E18A3D605")

  first = await service.handle_enqueued(payload=payload, delivery_key="seq:1")
  second = await service.handle_enqueued(payload=payload, delivery_key="seq:2")

  assert first["status"] == "accepted"
  assert second == {"status": "duplicate", "signal_id": first["signal_id"]}
  # One row, one publish to the workers, one line on the cycle.
  assert len(signal_repo.logged) == 1
  assert len(publisher.published) == 1
  assert len(broadcaster.calls) == 1


async def test_a_redelivered_legacy_row_is_still_found_by_its_delivery_key():
  """A row written before ``idempotency_key`` existed carries only the
  delivery key. Missing it would make its redelivery a unique-constraint
  failure, redelivered for ever."""
  service, publisher, _, _, signal_repo = _make_service()
  signal_id = await signal_repo.log_signal(_payload(), delivery_key="seq:legacy")
  legacy = signal_repo._rows[signal_id]
  legacy.idempotency_key = None
  legacy.status = SignalStatusEnum.PUBLISHED
  # The migration backfills ``broadcast_at`` for rows that were already
  # PUBLISHED, so none of them reads as still owing its cycle write — their
  # stored events predate the ``signal_id`` the cycle de-duplicates on, and
  # re-recording one would append a second line to the message.
  legacy.broadcast_at = datetime.now(timezone.utc)

  result = await service.handle_enqueued(
    payload=_payload(), delivery_key="seq:legacy", redelivered=True
  )

  assert result == {"status": "duplicate", "signal_id": signal_id}
  assert signal_repo.delivery_lookups == ["seq:legacy"]
  assert publisher.published == []


async def test_a_blocked_redelivery_closes_its_interrupted_row():
  service, publisher, notifier, broadcaster, signal_repo = _make_service(blocked=True)
  signal_id = await signal_repo.log_signal(_payload(), delivery_key="seq:abc")

  result = await service.handle_enqueued(
    payload=_payload(), delivery_key="seq:abc", redelivered=True
  )

  assert result == {"status": "blocked"}
  # Not left QUEUED with no attempt, where nothing would ever revisit it.
  assert signal_repo._rows[signal_id].status == SignalStatusEnum.FAILED
  assert publisher.published == []


async def test_an_unrecorded_publish_failure_is_handed_back_to_jetstream():
  service, publisher, notifier, broadcaster, signal_repo = _make_service(
    publish_fails=True
  )

  async def cannot_record(signal_id):
    return None

  signal_repo.record_attempt_failure = cannot_record
  with pytest.raises(RuntimeError, match="could not be recorded"):
    await service.handle_enqueued(payload=_payload(), delivery_key="seq:abc")


async def test_an_unrecorded_parse_failure_is_handed_back_to_jetstream(monkeypatch):
  import broker.services.signal_processing_service as module

  def broken_parse(payload, signal_id):
    raise ValueError("unknown timeframe")

  monkeypatch.setattr(module, "parse_signal", broken_parse)
  service, publisher, notifier, broadcaster, signal_repo = _make_service()

  async def cannot_mark(signal_id):
    return False

  signal_repo.mark_failed = cannot_mark
  with pytest.raises(RuntimeError, match="FAILED"):
    await service.handle_enqueued(payload=_payload())


# ── Rejection gates: freshness, and the closes of a rejected cycle ───


def _seconds_ago(seconds: float) -> datetime:
  return datetime.now(timezone.utc) - timedelta(seconds=seconds)


@pytest.mark.parametrize("source", [None, SOURCE_WEBHOOK])
@pytest.mark.parametrize("action", [SignalActionEnum.LONG, SignalActionEnum.FLAT])
@pytest.mark.parametrize(
  "strategy",
  [
    "ADMIN",
    "ADMIN.FOREX.MT5.12345678",
    "SYSTEM",
    "TRADE",
    "SIGNALS",
    "SIGNALS.other",
    "SIGNALS_DEMO.other",
    "CHARTS.other",
    "CHART_REDRAW",
    "$JS.API.STREAM.PURGE.TRADES",
    "_INBOX.abc.1",
    "_INBOX_worker.abc.1",
  ],
)
async def test_a_strategy_named_after_a_system_subject_is_rejected(
  strategy, action, source
):
  service, publisher, notifier, broadcaster, signal_repo = _make_service()
  payload = _payload(action=action, strategy=strategy)

  first = await service.handle_enqueued(payload=payload, source=source)
  again = await service.handle_enqueued(payload=payload, source=source)

  assert (first["status"], again["status"]) == ("rejected", "duplicate")
  assert signal_repo.logged_statuses == [SignalStatusEnum.REJECTED]
  assert publisher.published == []
  assert publisher.flats == []
  assert broadcaster.calls == []
  assert len(notifier.messages) == 1


@pytest.mark.parametrize(
  "strategy", ["ADMIN_HEDGE_V1", "TRADE_V2", "SIGNAL", "admin", "my.strategy"]
)
async def test_a_strategy_that_only_resembles_a_system_subject_is_sent(strategy):
  service, publisher, _, _, _ = _make_service()

  result = await service.handle_enqueued(payload=_payload(strategy=strategy))

  assert result["status"] == "accepted"
  assert [signal.strategy for signal in publisher.published] == [strategy]


@pytest.mark.parametrize("action", [SignalActionEnum.LONG, SignalActionEnum.SHORT])
async def test_a_stale_entry_is_rejected_and_persisted(action):
  """A refusal is a row, not a dropped message: the operator channel is a
  notice, the table is the record a NATS producer can be shown."""
  service, publisher, notifier, broadcaster, signal_repo = _make_service(
    max_age_seconds=60
  )
  result = await service.handle_enqueued(
    payload=_payload(action=action, timestamp=_seconds_ago(66))
  )

  assert result["status"] == "rejected"
  assert signal_repo.logged_statuses == [SignalStatusEnum.REJECTED]
  # Nothing reaches a worker and nothing joins a broadcast cycle.
  assert publisher.published == []
  assert publisher.flats == []
  assert broadcaster.calls == []
  assert signal_repo.published_ids == []
  # The operator is told, because over NATS the producer never hears back.
  assert len(notifier.messages) == 1
  assert "Broker signal rejected" in notifier.messages[0]


async def test_a_rejected_row_keeps_no_attempts_so_nothing_retries_it():
  """attempts=0 is what keeps the retry job's ``attempts > 0`` filter and the
  reconnect replay away from a signal the broker decided not to send."""
  service, _, _, _, signal_repo = _make_service(max_age_seconds=60)
  result = await service.handle_enqueued(payload=_payload(timestamp=_seconds_ago(90)))

  row = signal_repo._rows[result["signal_id"]]
  assert row.status == SignalStatusEnum.REJECTED
  assert row.attempts == 0


async def test_an_entry_inside_the_limit_is_accepted():
  service, publisher, notifier, _, signal_repo = _make_service(max_age_seconds=60)
  result = await service.handle_enqueued(payload=_payload(timestamp=_seconds_ago(30)))

  assert result["status"] == "accepted"
  assert signal_repo.logged_statuses == [SignalStatusEnum.QUEUED]
  assert len(publisher.published) == 1
  assert notifier.messages == []


async def test_an_entry_stamped_in_the_future_is_rejected_too():
  """A timestamp ahead of the broker clock is a producer whose clock is wrong,
  not a signal worth acting on."""
  service, publisher, _, _, signal_repo = _make_service(max_age_seconds=60)
  result = await service.handle_enqueued(payload=_payload(timestamp=_seconds_ago(-300)))

  assert result["status"] == "rejected"
  assert signal_repo.logged_statuses == [SignalStatusEnum.REJECTED]
  assert publisher.published == []


async def test_a_naive_timestamp_is_read_as_utc():
  service, _, _, _, signal_repo = _make_service(max_age_seconds=60)
  fresh_naive = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(seconds=5)

  result = await service.handle_enqueued(payload=_payload(timestamp=fresh_naive))

  assert result["status"] == "accepted"
  assert signal_repo.logged_statuses == [SignalStatusEnum.QUEUED]


@pytest.mark.parametrize(
  "action",
  [
    SignalActionEnum.TP1,
    SignalActionEnum.TP2,
    SignalActionEnum.TP,
    SignalActionEnum.SL,
    SignalActionEnum.R_SL,
    SignalActionEnum.FLAT,
  ],
)
async def test_a_stale_close_still_reaches_the_workers(action):
  """Refusing a late exit would leave a worker holding a trade the producer
  believes is over, and NATS never tells the producer."""
  service, publisher, _, _, signal_repo = _make_service(max_age_seconds=60)
  result = await service.handle_enqueued(
    payload=_payload(action=action, timestamp=_seconds_ago(3600))
  )

  assert result["status"] == "accepted"
  assert signal_repo.logged_statuses == [SignalStatusEnum.QUEUED]
  assert len(publisher.published) + len(publisher.flats) == 1


async def test_a_zero_limit_turns_the_freshness_gate_off():
  service, _, _, _, signal_repo = _make_service(max_age_seconds=0)
  result = await service.handle_enqueued(payload=_payload(timestamp=_seconds_ago(9999)))

  assert result["status"] == "accepted"
  assert signal_repo.logged_statuses == [SignalStatusEnum.QUEUED]


async def test_the_limit_defaults_to_the_signal_setting(monkeypatch):
  monkeypatch.setattr(settings.signal, "MAX_AGE_SECONDS", 60.0)
  signal_repo = FakeSignalRepository()
  service = SignalProcessingService(
    signal_repository=signal_repo,
    setting_repository=FakeSettingRepository(),
    publisher=FakePublisher(),
    notifier=FakeNotifier(),
    webhook_secret="secret",
  )

  result = await service.handle_enqueued(payload=_payload(timestamp=_seconds_ago(120)))

  assert result["status"] == "rejected"
  assert signal_repo.logged_statuses == [SignalStatusEnum.REJECTED]


async def test_a_redelivery_of_an_accepted_entry_is_not_rejected_for_age():
  """The gates decide whether to take a signal on. An entry whose row exists
  was taken on while fresh; its redelivery must still be finished."""
  service, publisher, _, _, signal_repo = _make_service(max_age_seconds=60)
  payload = _payload(timestamp=_seconds_ago(10))
  first = await service.handle_enqueued(payload=payload)
  assert first["status"] == "accepted"

  # The same alert comes back once the entry would no longer pass the gate.
  service._max_age_seconds = 1
  again = await service.handle_enqueued(payload=payload, redelivered=True)

  assert again["status"] == "duplicate"
  assert len(signal_repo.logged) == 1
  assert len(publisher.published) == 1


async def test_a_redelivery_of_a_rejected_entry_finds_the_decision():
  """The row's idempotency key is what stops a redelivery from re-running the
  gate and re-notifying on every delivery for an hour."""
  service, publisher, notifier, _, signal_repo = _make_service(max_age_seconds=60)
  payload = _payload(timestamp=_seconds_ago(300))
  first = await service.handle_enqueued(payload=payload)
  assert first["status"] == "rejected"

  again = await service.handle_enqueued(payload=payload, redelivered=True)

  assert again["status"] == "duplicate"
  assert again["signal_id"] == first["signal_id"]
  # One row, one notice, and still nothing published.
  assert len(signal_repo.logged) == 1
  assert len(notifier.messages) == 1
  assert publisher.published == []


async def test_a_failed_rejection_notification_still_persists_the_row():
  service, _, notifier, _, signal_repo = _make_service(max_age_seconds=60)

  async def broken_send(message):
    raise RuntimeError("telegram down")

  notifier.send_message = broken_send
  result = await service.handle_enqueued(payload=_payload(timestamp=_seconds_ago(500)))

  assert result["status"] == "rejected"
  assert signal_repo.logged_statuses == [SignalStatusEnum.REJECTED]


async def test_a_rejection_that_cannot_be_persisted_goes_back_to_jetstream():
  """Nothing is published either way, so a redelivery costs only the delay —
  and the refusal is still owed to the table."""
  service, _, _, _, _ = _make_service(max_age_seconds=60, signal_id="__persist_fail__")

  with pytest.raises(RuntimeError, match="rejected signal"):
    await service.handle_enqueued(payload=_payload(timestamp=_seconds_ago(500)))


# ── Which path the limit covers ─────────────────────────────────────


async def test_enqueue_stamps_the_envelope_with_its_source():
  service, publisher, _, _, _ = _make_service()
  await service.enqueue(_payload())

  envelope = publisher.enqueued[0]["envelope"]
  assert envelope[ENVELOPE_SOURCE_KEY] == SOURCE_WEBHOOK
  # Beside the payload, never inside it: the payload schema is one per
  # producer, and the idempotency digest is taken from the payload alone.
  assert ENVELOPE_SOURCE_KEY not in envelope["payload"]


async def test_a_webhook_alert_is_not_gated_by_default():
  """A TradingView template may interpolate the bar's open time, which would
  put every entry on an M5 chart past the limit."""
  service, publisher, notifier, _, signal_repo = _make_service(max_age_seconds=60)

  result = await service.handle_enqueued(
    payload=_payload(timestamp=_seconds_ago(900)), source=SOURCE_WEBHOOK
  )

  assert result["status"] == "accepted"
  assert signal_repo.logged_statuses == [SignalStatusEnum.QUEUED]
  assert len(publisher.published) == 1
  assert notifier.messages == []


async def test_a_webhook_alert_is_gated_once_the_switch_is_on():
  service, publisher, _, _, signal_repo = _make_service(
    max_age_seconds=60, max_age_gates_webhook=True
  )

  result = await service.handle_enqueued(
    payload=_payload(timestamp=_seconds_ago(900)), source=SOURCE_WEBHOOK
  )

  assert result["status"] == "rejected"
  assert signal_repo.logged_statuses == [SignalStatusEnum.REJECTED]
  assert publisher.published == []


async def test_an_envelope_with_no_source_is_read_as_a_direct_publish():
  """The stricter treatment is the default, which is the right way round for a
  key a producer may not know to send."""
  service, publisher, _, _, _ = _make_service(max_age_seconds=60)

  result = await service.handle_enqueued(
    payload=_payload(timestamp=_seconds_ago(900)), source=None
  )

  assert result["status"] == "rejected"
  assert publisher.published == []


# ── The closes of a rejected cycle ──────────────────────────────────


@pytest.mark.parametrize(
  "action",
  [
    SignalActionEnum.TP1,
    SignalActionEnum.TP2,
    SignalActionEnum.TP,
    SignalActionEnum.SL,
    SignalActionEnum.R_SL,
    SignalActionEnum.FLAT,
  ],
)
async def test_a_close_of_a_rejected_cycle_is_rejected_too(action):
  """An orphan FLAT reads as "close everything on this strategy" to a worker
  that tracks positions per symbol, and would flatten an unrelated trade."""
  service, publisher, notifier, broadcaster, signal_repo = _make_service(
    max_age_seconds=60
  )
  signal_repo.cycle_rejected = True

  result = await service.handle_enqueued(
    payload=_payload(action=action, timestamp=_seconds_ago(5))
  )

  assert result["status"] == "rejected"
  assert signal_repo.logged_statuses == [SignalStatusEnum.REJECTED]
  assert publisher.published == []
  assert publisher.flats == []
  assert broadcaster.calls == []
  assert "cycle was rejected" in notifier.messages[0]


async def test_a_close_of_a_live_cycle_is_forwarded():
  service, publisher, _, _, signal_repo = _make_service(max_age_seconds=60)
  signal_repo.cycle_rejected = False

  result = await service.handle_enqueued(
    payload=_payload(action=SignalActionEnum.TP1, timestamp=_seconds_ago(5))
  )

  assert result["status"] == "accepted"
  assert len(publisher.published) == 1


async def test_the_cycle_is_checked_whatever_path_the_close_arrived_on():
  """The question is what the broker's own records say, not who is asking, so
  this gate is not scoped by source the way the freshness limit is."""
  service, publisher, _, _, signal_repo = _make_service(
    max_age_seconds=60, max_age_gates_webhook=False
  )
  signal_repo.cycle_rejected = True

  result = await service.handle_enqueued(
    payload=_payload(action=SignalActionEnum.FLAT), source=SOURCE_WEBHOOK
  )

  assert result["status"] == "rejected"
  assert publisher.flats == []


async def test_the_cycle_lookup_is_keyed_on_strategy_and_cycle_id():
  service, _, _, _, signal_repo = _make_service(max_age_seconds=60)
  payload = _payload(action=SignalActionEnum.SL)

  await service.handle_enqueued(payload=payload)

  # Not on symbol: the column holds it exactly as the producer spelled it.
  assert signal_repo.cycle_lookups == [("strat", payload.signal_uxid)]


async def test_an_entry_never_asks_about_the_cycle():
  """An entry opens the cycle; there is nothing to ask about yet, and the
  lookup is a database round trip per signal."""
  service, _, _, _, signal_repo = _make_service(max_age_seconds=60)

  await service.handle_enqueued(payload=_payload(timestamp=_seconds_ago(5)))

  assert signal_repo.cycle_lookups == []


async def test_a_failed_cycle_lookup_goes_back_to_jetstream():
  """Reading "could not look" as "the entry is fine" is how an orphan close
  reaches a worker, so the close waits for a redelivery instead."""
  service, publisher, _, _, signal_repo = _make_service(max_age_seconds=60)
  signal_repo.cycle_lookup_raises = True

  with pytest.raises(RuntimeError, match="database unavailable"):
    await service.handle_enqueued(payload=_payload(action=SignalActionEnum.FLAT))

  assert publisher.flats == []
  assert signal_repo.logged == []
