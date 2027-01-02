"""``NatsClient.connect``: the broker's own connection and its streams."""

from __future__ import annotations

import pytest

import broker.nats as nats_module
from broker.nats import BROKER_CLIENT_NAME, NatsClient


class FakeConnection:
  def __init__(self):
    self.is_closed = False
    self.is_connected = False
    self.calls: list[dict] = []
    self.streams: list[tuple[str, list[str]]] = []

  async def connect(self, **options):
    self.calls.append(options)
    self.is_connected = True

  def jetstream(self):
    return self

  async def add_stream(self, *, config):
    self.streams.append((config.name, config.subjects))

  async def drain(self):
    pass

  async def close(self):
    self.is_connected = False
    self.is_closed = True


@pytest.fixture
def fake_connect(monkeypatch):
  connection = FakeConnection()
  monkeypatch.setattr(nats_module, "NATSClient", lambda: connection)
  return connection


@pytest.mark.parametrize(
  ("user", "token", "extra_streams"),
  [
    ("", "", []),
    ("", "shared", []),
    ("broker", "own-password", [("WORKER_TRADES", ["TRADE.*"])]),
  ],
)
async def test_connect_names_the_connection_and_ensures_the_configured_streams(
  fake_connect, monkeypatch, user, token, extra_streams
):
  monkeypatch.setattr(nats_module.settings.nats, "USER", user)
  monkeypatch.setattr(nats_module.settings.nats, "TOKEN", token)
  client = NatsClient()
  await client.connect()
  await client.close()

  assert fake_connect.calls[0]["name"] == BROKER_CLIENT_NAME
  assert fake_connect.streams == [
    ("SIGNALS", ["SIGNALS.>"]),
    ("TRADES", ["TRADE"]),
    *extra_streams,
  ]


async def test_a_failed_stream_setup_closes_the_connection(fake_connect, monkeypatch):
  client = NatsClient()

  async def jetstream_disabled(*, config):
    raise RuntimeError("JetStream not enabled")

  monkeypatch.setattr(fake_connect, "add_stream", jetstream_disabled)
  with pytest.raises(RuntimeError, match="JetStream not enabled"):
    await client.connect()

  # Not left behind reconnecting forever after a failed startup.
  assert fake_connect.is_closed is True
  assert client.is_connected is False


@pytest.mark.parametrize(
  ("user", "token", "expected"),
  [
    ("", "shared", {"token": "shared"}),
    ("broker", "own-password", {"user": "broker", "password": "own-password"}),
    ("", "", {}),
  ],
)
async def test_the_login_reaches_the_client_as_options(
  fake_connect, monkeypatch, user, token, expected
):
  client = NatsClient()
  monkeypatch.setattr(nats_module.settings.nats, "USER", user)
  monkeypatch.setattr(nats_module.settings.nats, "TOKEN", token)
  await client.connect()
  await client.close()

  (options,) = fake_connect.calls
  sent = {key: options[key] for key in ("user", "password", "token") if key in options}
  assert sent == expected
  # The URL is logged, so it never carries the credentials.
  assert "@" not in options["servers"][0]
