"""A client the server closed for good is replaced, with everything on it.

These run nats-py itself against ``FakeNatsServer`` on localhost: the fault is in
what nats-py does after an ``-ERR``, which a fake client would only restate.
"""

from __future__ import annotations

import asyncio

import pytest
from nats.errors import ConnectionClosedError, FlushTimeoutError

import broker.nats as nats_module
import broker.services.nats_service as nats_service
from broker.nats import NatsClient
from broker.nats_recovery import ConnectionRecovery
from broker.services.demo_signal_service import DemoSignalConsumer
from broker.services.jetstream_service import JetStreamPullWorker
from broker.services.nats_service import NatsPublisher
from tests.fake_nats_server import FakeNatsServer
from tests.test_nats_publisher import _signal

REFUSED = "Authorization Violation"


class Notifier:
  def __init__(self):
    self.titles: list[str] = []
    self.texts: list[str] = []

  async def send_message(self, text):
    self.texts.append(text)
    self.titles.append(text.split("<b>")[1].split("</b>")[0])


async def until(condition, timeout: float = 5.0) -> None:
  async with asyncio.timeout(timeout):
    while not condition():
      await asyncio.sleep(0.01)


@pytest.fixture
async def server():
  server = FakeNatsServer()
  await server.start()
  yield server
  await server.stop()


@pytest.fixture
async def client(server, monkeypatch):
  monkeypatch.setattr(nats_module.settings.nats, "HOST", "127.0.0.1")
  monkeypatch.setattr(nats_module.settings.nats, "PORT", server.port)
  monkeypatch.setattr(nats_module.settings.nats, "TOKEN", "")
  monkeypatch.setattr(nats_module.settings.nats, "USER", "")
  # One attempt is given up on quickly, or a refusing server costs 10s each.
  monkeypatch.setattr(nats_module, "REBUILD_CONNECT_TIMEOUT_SECONDS", 0.2)
  client = NatsClient(notifier=Notifier())
  client._recovery._backoff = (0.02,)
  client._recovery._hold_seconds = 0.05
  await client.connect()
  # nats-py's own pause before it reconnects after a drop.
  client.nc.options["reconnect_time_wait"] = 0.05
  yield client
  await client.close()


class Worker(JetStreamPullWorker):
  worker_name = "test-worker"

  def __init__(self, connection):
    super().__init__(connection=connection, stream="S", subject="S.>", durable="d")
    self.handled: list[bytes] = []

  async def _handle_one(self, msg):
    self.handled.append(msg.data)
    await self._ack(msg)


# ── the client is replaced ──────────────────────────────────────────


@pytest.mark.parametrize(
  "error",
  [REFUSED, "Maximum Connections Exceeded", "Maximum Payload Violation"],
)
async def test_a_client_closed_for_good_is_replaced(server, client, error):
  closed = client.nc
  server.send_error(error)
  await until(lambda: client.nc is not closed and client.is_connected)

  assert closed.is_closed
  await until(lambda: len(client._notifier.titles) == 2)
  assert client._notifier.titles == ["NATS Disconnected", "NATS Reconnected"]


async def test_subscribers_and_consumers_work_on_the_new_client(server, client):
  drill = DemoSignalConsumer(connection=client)
  drills = []

  async def handle(msg):
    drills.append(msg.data)

  drill.handle_demo_signal = handle
  worker = Worker(client)
  await drill.start()
  await worker.start()
  await until(lambda: server.has_pull_request)
  server._pull_requests.clear()

  server.send_error(REFUSED)
  await until(lambda: server.connects == 2 and "SIGNALS_DEMO.>" in server.subjects())
  server.deliver("SIGNALS_DEMO.x", b"drill")
  await until(lambda: server.has_pull_request)
  server.answer_pull(b"signal")
  await until(lambda: drills and worker.handled)

  assert drills == [b"drill"]
  assert worker.handled == [b"signal"]
  # The JetStream context is the new client's too, so the ack gets through.
  await until(lambda: any(s.startswith("$JS.ACK.") for s, _ in server.published))
  await drill.stop()
  await worker.stop()


async def test_a_stopped_subscriber_is_not_brought_back(server, client):
  drill = DemoSignalConsumer(connection=client)
  await drill.start()
  await drill.stop()

  server.send_error(REFUSED)
  await until(lambda: server.connects == 2 and client.is_connected)
  await until(lambda: not client._recovery.recovering)

  assert server.subjects() == set()


async def test_a_permission_error_does_not_replace_the_client(server, client):
  before = client.nc
  server.send_error('Permissions Violation for Publish to "x"')
  await client.nc.flush(timeout=1)

  assert client.nc is before and client.is_connected
  assert server.connects == 1


@pytest.mark.parametrize("refused", [False, True])
async def test_a_dropped_connection_is_left_to_nats_py(server, client, refused):
  before, received = client.nc, []

  async def handle(msg):
    received.append(msg.data)

  await client.nc.subscribe("SYSTEM", cb=handle)
  # The login is refused for a while too: during the handshake that is an error
  # nats-py tries again after, not one it closes the client for.
  if refused:
    server.refuse_with = REFUSED
  server.drop()
  await until(lambda: server.connects >= (4 if refused else 2))
  server.refuse_with = None
  await until(lambda: client.is_connected and "SYSTEM" in server.subjects())
  server.deliver("SYSTEM", b"hello")
  await until(lambda: received)

  assert client.nc is before
  assert client._recovery.recovering is False


async def test_each_error_of_an_outage_is_logged_as_an_error_once(
  server, client, caplog
):
  """ERROR records are forwarded to Telegram, and nats-py reports every attempt.

  The refusal counts apart from the drop before it: without it the operator only
  learns that the connection is gone, not that waiting will not bring it back.
  """

  def errors(level):
    return [r for r in caplog.records if r.levelname == level and "error" in r.message]

  with caplog.at_level("INFO", logger="broker.nats"):
    for outage in (1, 2):
      warnings = len(errors("WARNING"))
      # A refused login fails faster than a port nobody listens on.
      server.refuse_with = REFUSED
      server.drop()
      await until(lambda: len(errors("WARNING")) >= warnings + 2)
      server.refuse_with = None
      await until(lambda: client._notifier.titles.count("NATS Reconnected") == outage)
      assert len(errors("ERROR")) == 2 * outage
      assert "uthorization" in errors("ERROR")[-1].message

    # A problem on a working connection is no outage, however often it occurs.
    for _ in range(2):
      server.send_error('Permissions Violation for Publish to "x"')
    await client.nc.flush(timeout=1)
  assert len(errors("ERROR")) == 6


async def test_a_server_that_accepts_and_closes_again_is_one_outage(server, client):
  """Without a pause it would be dialled in a tight loop, and every round would
  send the operator two messages."""
  client._recovery._backoff = (0.05,)
  client._recovery._alarm_after = 0.2
  client._recovery._hold_seconds = 5.0
  refusing = True

  async def close_soon():
    if refusing:
      asyncio.get_running_loop().call_later(0.01, server.send_error, REFUSED)

  client.on_new_client(close_soon)
  server.send_error(REFUSED)
  await until(lambda: "NATS Still Down" in client._notifier.titles)
  rounds = server.connects
  await until(lambda: server.connects >= rounds + 3)

  assert client._notifier.titles == ["NATS Disconnected", "NATS Still Down"]
  # The reason is the server's refusal, not that a new connection was short.
  assert "uthorization" in client._notifier.texts[-1]
  # About one round per pause, not as many as fit.
  assert rounds <= 6

  refusing = False
  client._recovery._hold_seconds = 0.05
  await until(lambda: client._notifier.titles[-1] == "NATS Reconnected")
  assert len(client._notifier.titles) == 3


async def test_a_drop_while_a_new_connection_settles_is_not_called_reconnected(
  server, client
):
  client._recovery._hold_seconds = 0.3
  rebuilt = asyncio.Event()

  async def last_step():
    rebuilt.set()

  client.on_new_client(last_step)
  server.send_error(REFUSED)
  # Not as soon as it is connected: a drop during the rebuild repeats that.
  await rebuilt.wait()
  await server.stop()
  await until(lambda: not client._recovery.recovering)
  await asyncio.sleep(0.05)

  assert client.is_connected is False
  assert client._notifier.titles == ["NATS Disconnected"]

  # nats-py finds its own way back, and that is when the operator is told.
  await server.start()
  await until(lambda: client._notifier.titles[-1] == "NATS Reconnected")
  assert client.is_connected and len(client._notifier.titles) == 2


async def test_a_subscriber_that_fails_repeats_the_whole_rebuild(server, client):
  """Connected but deaf on one subject would look healthy and stay that way."""
  attempts = []

  async def subscribe():
    attempts.append(client.nc)
    if len(attempts) < 3:
      raise RuntimeError("no")

  client.on_new_client(subscribe)
  server.send_error(REFUSED)
  await until(lambda: len(attempts) == 3 and not client._recovery.recovering)

  assert client.nc is attempts[-1] and client.is_connected
  assert all(abandoned.is_closed for abandoned in attempts[:-1])
  # The clients given up on are not announced one by one.
  await until(lambda: "NATS Reconnected" in client._notifier.titles)
  assert client._notifier.titles == ["NATS Disconnected", "NATS Reconnected"]


async def test_a_stream_that_cannot_be_ensured_repeats_the_rebuild(server, client):
  server.broken_api = "STREAM."
  server.send_error(REFUSED)
  await until(lambda: server.connects >= 3)
  assert client._recovery.recovering

  server.broken_api = None
  await until(lambda: client.is_connected and not client._recovery.recovering)


async def test_the_operator_is_told_once_with_the_reason(server, client):
  client._recovery._alarm_after = 0.1
  server.refuse_with = REFUSED
  server.send_error(REFUSED)
  await until(lambda: "NATS Still Down" in client._notifier.titles)
  tried = server.connects
  await until(lambda: server.connects >= tried + 2)

  assert client._notifier.titles.count("NATS Still Down") == 1
  assert REFUSED in client._notifier.texts[-1]
  assert client.is_connected is False

  server.refuse_with = None
  await until(lambda: "NATS Reconnected" in client._notifier.titles)


# ── a deliberate shutdown ───────────────────────────────────────────


async def test_closing_does_not_bring_the_client_back(server, client):
  client._recovery._check_seconds = 0.01
  await client.close()
  await asyncio.sleep(0.1)

  assert server.connects == 1
  assert client.is_connected is False
  assert client._notifier.titles == []


async def test_closing_during_a_recovery_ends_it(server, client):
  server.refuse_with = REFUSED
  server.send_error(REFUSED)
  await until(lambda: client._recovery.recovering and server.connects >= 2)

  async with asyncio.timeout(3):
    await client.close()
  tried = server.connects
  await asyncio.sleep(0.3)

  assert server.connects == tried


async def test_closing_while_nats_py_is_reconnecting_does_not_raise(server, client):
  await server.stop()
  await until(lambda: not client.is_connected)

  async with asyncio.timeout(8):
    await client.close()

  assert client.nc.is_closed


# ── the watcher on its own ──────────────────────────────────────────


async def _nothing(*_):
  return None


async def test_a_loss_nobody_announced_is_noticed():
  """nats-py runs no callback when the error arrives while it is connecting."""
  lost = [True]

  async def rebuild():
    lost[0] = False

  recovery = ConnectionRecovery(
    loss=lambda: RuntimeError("closed") if lost[0] else None,
    rebuild=rebuild,
    on_recovered=_nothing,
    on_overdue=_nothing,
    check_seconds=0.01,
    hold_seconds=0.0,
  )
  recovery.start()
  await until(lambda: not lost[0])
  await recovery.stop()


async def test_the_pauses_grow_and_failing_notices_do_not_end_the_recovery(monkeypatch):
  pauses, attempts = [], []
  sleep = asyncio.sleep

  async def record(seconds):
    pauses.append(seconds)
    await sleep(0)

  async def rebuild():
    attempts.append(1)
    if len(attempts) < 5:
      raise RuntimeError("no")

  async def broken(*_):
    raise RuntimeError("telegram down")

  recovery = ConnectionRecovery(
    loss=lambda: RuntimeError("closed") if len(attempts) < 5 else None,
    rebuild=rebuild,
    on_recovered=broken,
    on_overdue=broken,
    backoff_seconds=(1.0, 2.0, 4.0),
    alarm_after_seconds=0.0,
    hold_seconds=0.0,
  )
  monkeypatch.setattr("broker.nats_recovery.asyncio.sleep", record)
  recovery.wake()
  recovery.start()
  await until(lambda: len(attempts) == 5 and not recovery.recovering)
  monkeypatch.undo()
  await recovery.stop()

  assert [pause for pause in pauses if pause >= 1.0] == [1.0, 2.0, 4.0, 4.0]


# ── a signal is only sent when the server has it ────────────────────


async def test_a_signal_the_server_has_is_sent(server, client):
  await NatsPublisher(connection=client).publish(_signal())

  assert [subject for subject, _ in server.published] == ["my-strat"]


async def test_nothing_is_sent_or_kept_while_the_connection_is_down(server, client):
  await server.stop()
  await until(lambda: not client.is_connected)

  with pytest.raises(ConnectionError):
    await NatsPublisher(connection=client).publish(_signal())

  assert client.nc.pending_data_size == 0


async def test_a_server_that_stops_answering_fails_the_signal(
  server, client, monkeypatch
):
  monkeypatch.setattr(nats_service, "SIGNAL_CONFIRM_TIMEOUT_SECONDS", 0.1)
  server.silent = True

  with pytest.raises(FlushTimeoutError):
    await NatsPublisher(connection=client).publish(_signal())

  # A late answer to the first signal is not taken for one to the next.
  server.resume()
  await NatsPublisher(connection=client).publish(_signal())
  assert len(server.published) == 2


async def test_a_connection_lost_before_the_confirmation_fails_the_signal(
  server, client, monkeypatch
):
  """``flush`` returns normally while nats-py reconnects."""
  publish = client.nc.publish

  async def publish_then_drop(*args):
    await publish(*args)
    server.drop()
    await until(lambda: not client.is_connected)

  monkeypatch.setattr(client.nc, "publish", publish_then_drop)

  with pytest.raises(ConnectionError, match="was lost"):
    await NatsPublisher(connection=client).publish(_signal())


async def test_a_closed_client_fails_the_signal(server, client):
  await client.close()

  with pytest.raises((ConnectionError, ConnectionClosedError)):
    await NatsPublisher(connection=client).publish(_signal())
