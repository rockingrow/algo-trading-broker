"""The app lifespan: services stop in reverse start order, and a service that
fails to start unwinds everything started before it.

Every collaborator is replaced with a recorder, so this exercises only the
wiring in ``broker.app.lifespan`` — no NATS, no Postgres, no Telegram.
"""

from __future__ import annotations

import asyncio

import pytest
from fastapi import FastAPI

import broker.app as app_module


class Recorder:
  def __init__(self):
    self.events: list[str] = []
    self.fail_on_start: set[str] = set()


def _service_class(recorder: Recorder, name: str):
  class FakeService:
    def __init__(self, *args, **kwargs):
      pass

    async def start(self):
      if name in recorder.fail_on_start:
        raise RuntimeError(f"{name} failed to start")
      recorder.events.append(f"start:{name}")

    async def stop(self, *args, **kwargs):
      recorder.events.append(f"stop:{name}")

    def wake(self):
      pass

  FakeService.__name__ = name
  return FakeService


class FakeNatsClient:
  def __init__(self, recorder: Recorder):
    self._recorder = recorder

  def set_notifier(self, notifier):
    pass

  async def connect(self):
    self._recorder.events.append("start:nats")

  async def close(self):
    self._recorder.events.append("stop:nats")

  def subjects_line(self):
    return ""

  def listen_subjects_line(self):
    return ""


class FakeTelegram:
  def __init__(self, *args, **kwargs):
    pass

  async def send_message(self, text):
    return None


@pytest.fixture
def recorder(monkeypatch) -> Recorder:
  recorder = Recorder()

  async def init_db():
    recorder.events.append("start:db")

  async def close_db():
    recorder.events.append("stop:db")

  monkeypatch.setattr(app_module, "init_db", init_db)
  monkeypatch.setattr(app_module, "close_db", close_db)
  monkeypatch.setattr(app_module, "nats_client", FakeNatsClient(recorder))
  monkeypatch.setattr(app_module, "TelegramNotification", FakeTelegram)
  monkeypatch.setattr(app_module.settings.telegram, "LOG_ERRORS_ENABLED", False)

  queued_names = iter(
    ["nats_notifier", "key_notifier", "signals_notifier", "demo_notifier"]
  )

  def queued_notifier(inner):
    return _service_class(recorder, next(queued_names))()

  monkeypatch.setattr(app_module, "QueuedNotifier", queued_notifier)
  monkeypatch.setattr(app_module, "make_signals_notifier", lambda repo: None)
  monkeypatch.setattr(app_module, "make_signal_broadcaster", lambda: None)
  monkeypatch.setattr(
    app_module,
    "make_broadcast_dispatcher",
    lambda repo, **_: _service_class(recorder, "broadcast_dispatcher")(),
  )
  for name in (
    "TradeCardService",
    "DeferredEnqueuer",
    "TradeEventConsumer",
    "SystemEventConsumer",
    "DemoSignalConsumer",
    "PositionChartConsumer",
    "SignalWorker",
    "SignalRetryJob",
    "BroadcastExpiryJob",
    "BroadcastNoticeExpiryJob",
    "WorkerKeyService",
    "WorkerTradeEventConsumer",
  ):
    monkeypatch.setattr(app_module, name, _service_class(recorder, name))
  app_module.WorkerKeyService.enabled = False
  return recorder


async def test_services_stop_in_reverse_start_order(recorder):
  async with app_module.lifespan(FastAPI()):
    pass

  starts = [event[6:] for event in recorder.events if event.startswith("start:")]
  stops = [event[5:] for event in recorder.events if event.startswith("stop:")]
  assert stops == list(reversed(starts))
  # The contract the order encodes.
  assert starts.index("PositionChartConsumer") < starts.index("broadcast_dispatcher")
  assert stops.index("SignalWorker") < stops.index("broadcast_dispatcher")
  assert stops.index("BroadcastExpiryJob") < stops.index("broadcast_dispatcher")
  assert stops.index("BroadcastNoticeExpiryJob") < stops.index("broadcast_dispatcher")
  assert stops.index("TradeEventConsumer") < stops.index("TradeCardService")
  assert stops.index("DeferredEnqueuer") < stops.index("nats")
  assert stops[-1] == "db"


@pytest.mark.parametrize("logins", [False, True])
async def test_workers_with_logins_are_only_served_when_there_are_any(
  recorder, monkeypatch, logins
):
  app_module.WorkerKeyService.enabled = logins
  given = {}
  for name in ("NatsPublisher", "SystemEventConsumer"):
    fake = _service_class(recorder, name)

    def build(*args, name=name, fake=fake, **kwargs):
      given[name] = kwargs["workers"]
      return fake()

    monkeypatch.setattr(app_module, name, build)

  app = FastAPI()
  async with app_module.lifespan(app):
    pass

  starts = [event[6:] for event in recorder.events if event.startswith("start:")]
  assert ("WorkerTradeEventConsumer" in starts) is logins
  assert "TradeEventConsumer" in starts
  # Signals are routed by it, so it is ready before the first one can arrive.
  assert starts.index("WorkerKeyService") < starts.index("SignalWorker")
  expected = app.state.worker_keys if logins else None
  assert given == {"NatsPublisher": expected, "SystemEventConsumer": expected}


async def test_a_failed_start_unwinds_what_already_started(recorder):
  recorder.fail_on_start.add("SignalWorker")

  with pytest.raises(RuntimeError, match="SignalWorker failed to start"):
    async with app_module.lifespan(FastAPI()):
      pass

  started = [event[6:] for event in recorder.events if event.startswith("start:")]
  stopped = [event[5:] for event in recorder.events if event.startswith("stop:")]
  assert "SignalWorker" not in started
  assert stopped == list(reversed(started))
  assert "nats" in stopped and "db" in stopped


class HangingTelegram:
  """Telegram on a throttled network: the connection is accepted and no
  answer ever comes back."""

  def __init__(self, *args, **kwargs):
    pass

  async def send_message(self, text):
    await asyncio.sleep(3600)


async def test_a_hanging_telegram_holds_up_neither_startup_nor_shutdown(
  recorder, monkeypatch
):
  """The start/stop notices are bounded: at startup the webhook is not served
  until the lifespan finishes, and at shutdown every second spent waiting on
  Telegram is taken from the container's stop grace period."""
  monkeypatch.setattr(app_module, "TelegramNotification", HangingTelegram)
  monkeypatch.setattr(app_module, "LIFECYCLE_NOTICE_TIMEOUT_SECONDS", 0.05)

  loop = asyncio.get_running_loop()
  started_at = loop.time()
  async with app_module.lifespan(FastAPI()):
    assert loop.time() - started_at < 1.0
    entered_at = loop.time()
  assert loop.time() - entered_at < 1.0

  # Every service still started and stopped.
  stops = [event[5:] for event in recorder.events if event.startswith("stop:")]
  assert "DeferredEnqueuer" in stops and stops[-1] == "db"


async def test_a_failing_telegram_does_not_break_startup(recorder, monkeypatch):
  class FailingTelegram(FakeTelegram):
    async def send_message(self, text):
      raise RuntimeError("telegram down")

  monkeypatch.setattr(app_module, "TelegramNotification", FailingTelegram)

  async with app_module.lifespan(FastAPI()):
    pass

  assert "stop:db" in recorder.events
