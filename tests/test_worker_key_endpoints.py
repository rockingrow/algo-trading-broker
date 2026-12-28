"""``/admin/worker-keys``: the HTTP side of worker keys."""

from __future__ import annotations

import json

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from broker.api import worker_keys as api
from broker.providers import (
  get_admin_notifier,
  get_publisher,
  get_setting_repository,
  get_trade_repository,
  get_worker_key_service,
)
from broker.router import get_core_router
from broker.security.ensure_api_key import ensure_api_key
from broker.services.nats_service import NatsPublisher
from tests.test_nats_publisher import FakeConn
from tests.test_nats_system_consumer import FakeSettingRepo
from tests.worker_key_fakes import World

ROOT = "/admin/worker-keys"


@pytest.fixture
def world() -> World:
  return World()


@pytest.fixture
def conn() -> FakeConn:
  return FakeConn()


@pytest.fixture
def client(world, conn) -> TestClient:
  app = FastAPI()
  app.include_router(get_core_router())
  magic = json.dumps({"gold": 1, "btc": 2, "eth": 3})
  settings = FakeSettingRepo({"strategy_magic_map": magic})
  overrides = {
    ensure_api_key: lambda: None,
    get_worker_key_service: lambda: world.service,
    get_trade_repository: lambda: world.trades,
    get_admin_notifier: lambda: world.notifier,
    get_publisher: lambda: NatsPublisher(connection=conn, workers=world.service),
    get_setting_repository: lambda: settings,
  }
  app.dependency_overrides.update(overrides)
  return TestClient(app)


def test_every_route_wants_the_api_key():
  app = FastAPI()
  app.include_router(get_core_router())
  bare = TestClient(app)

  for method, path in (
    ("GET", ROOT),
    ("POST", ROOT),
    ("POST", f"{ROOT}/match"),
    ("POST", f"{ROOT}/revoke"),
    ("PUT", f"{ROOT}/tung/strategies"),
  ):
    assert bare.request(method, path, json={}).status_code in (401, 403), path


def test_a_key_is_in_the_answer_to_the_issue_and_nowhere_else(
  client, world, monkeypatch
):
  monkeypatch.setattr(api.settings.nats, "WORKER_URL", "tls://broker.example:8443")
  issued = client.post(ROOT, json={"name": "tung", "strategies": ["gold"]})

  assert issued.status_code == 201
  body = issued.json()
  assert body["nats_url"] == "tls://broker.example:8443" and body["in_force"] is True
  key = body["key"]
  assert key not in client.get(ROOT).text
  assert key not in client.post(f"{ROOT}/match", json={"selector": key}).text
  assert key not in "".join(world.notifier.messages)
  assert client.get(ROOT).json()["workers"][0]["key_last4"] == key[-4:]


def test_all_strategies_has_to_be_said(client):
  assert client.post(ROOT, json={"name": "tung"}).status_code == 422
  assert client.post(ROOT, json={"name": "tung", "strategies": None}).status_code == 201


def test_refusals_carry_a_reason_the_admin_can_read(client, world):
  client.post(ROOT, json={"name": "tung", "strategies": None})
  taken = client.post(ROOT, json={"name": "tung", "strategies": None})
  assert taken.status_code == 409 and "Revoke it first" in taken.json()["detail"]

  bad = client.post(ROOT, json={"name": "bob", "strategies": ["ADMIN"]})
  assert bad.status_code == 422 and "system subject" in bad.json()["detail"]

  world.directory.fail = True
  down = client.post(ROOT, json={"name": "bob", "strategies": None})
  assert down.status_code == 503 and "RELOAD" in down.json()["detail"]


async def test_changing_strategies_tells_the_worker_with_its_magics(
  client, world, conn
):
  await world.add("tung", ["gold"], account="1")
  world.trades.held = {"FOREX-MT5-1": ["gold"]}
  answer = client.put(f"{ROOT}/tung/strategies", json={"strategies": ["btc"]})

  assert answer.status_code == 200
  assert answer.json()["strategies"] == ["btc"]
  assert answer.json()["open_strategies"] == ["gold"]
  ((subject, body),) = conn.nc.published
  assert subject == "WORKER.tung.SYSTEM"
  assert body["action"] == "WORKER_STRATEGIES_UPDATE"
  assert body["account_id"] == "FOREX-MT5-1"
  assert body["strategies"] == ["btc"]
  # gold's magic number stays, or its open position could not be closed.
  assert body["strategy_magic_map"] == {"gold": 1, "btc": 2}


async def test_a_new_magic_number_reaches_the_workers_already_connected(
  client, world, conn
):
  """An MT5 worker refuses every signal of a strategy it has no number for."""
  await world.add("tung", ["gold"], account="1")
  await world.add("bob", None, account="2")
  await world.add("unused", None)
  world.trades.held = {"FOREX-MT5-1": ["btc"]}
  magic = {"gold": 10, "btc": 20, "eth": 30}
  answer = client.post("/admin/settings/strategy-magic-map", json={"magic_map": magic})

  assert answer.status_code == 200
  sent = dict(conn.nc.published)
  # tung still has a position open on btc.
  assert {
    subject: (update["strategies"], update["strategy_magic_map"])
    for subject, update in sent.items()
  } == {
    "WORKER.tung.SYSTEM": (["gold"], {"gold": 10, "btc": 20}),
    "WORKER.bob.SYSTEM": (None, magic),
  }


async def test_the_operator_hears_which_worker_missed_the_new_magic_numbers(
  client, world, conn, monkeypatch
):
  await world.add("tung", ["gold"], account="1")

  async def publish(*_):
    raise ConnectionError("NATS is reconnecting")

  monkeypatch.setattr(conn.nc, "publish", publish)
  answer = client.post(
    "/admin/settings/strategy-magic-map", json={"magic_map": {"gold": 10}}
  )

  assert answer.status_code == 200
  assert "Not sent to: <code>tung</code>" in world.notifier.messages[-1]


async def test_a_worker_that_never_connected_is_changed_without_a_message(
  client, world, conn
):
  await world.add("tung", ["gold"])
  answer = client.put(f"{ROOT}/tung/strategies", json={"strategies": []})

  assert answer.json()["strategies"] == []
  assert conn.nc.published == []
  missing = client.put(f"{ROOT}/bob/strategies", json={"strategies": []})
  assert missing.status_code == 422


def test_a_revoke_reports_whether_the_worker_is_really_gone(client, world):
  for name in ("tung", "bob"):
    client.post(ROOT, json={"name": name, "strategies": None})
  ids = {row.name: str(row.id) for row in world.repo.rows}

  gone = client.post(f"{ROOT}/revoke", json={"ids": [ids["tung"]]}).json()
  assert gone == {"names": ["tung"], "disconnected": True, "problem": None}
  again = client.post(f"{ROOT}/revoke", json={"ids": [ids["tung"]]}).json()
  assert again["names"] == []

  world.directory.fail = True
  stuck = client.post(f"{ROOT}/revoke", json={"ids": [ids["bob"]]}).json()
  assert stuck["names"] == ["bob"] and stuck["disconnected"] is False
  assert "NOT disconnected" in world.notifier.messages[-1]
