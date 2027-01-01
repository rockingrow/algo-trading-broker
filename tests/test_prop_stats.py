"""Prop statistics: what is asked of the worker, and what each answer becomes.

The service runs against the real key service and a fake NATS connection, and the
endpoints on top of both, so that a code is followed from the wire to the HTTP
answer the bot reads.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from nats.errors import ConnectionClosedError, NoRespondersError
from nats.errors import TimeoutError as NatsTimeoutError

from broker.api.telegram.prop import _STATUS
from broker.db.models import Account
from broker.providers import get_account_repository, get_prop_stats_service
from broker.router import get_core_router
from broker.schemas.account_schema import MarketTypeEnum
from broker.schemas.prop_schema import PropErrorEnum
from broker.security.ensure_api_key import ensure_api_key
from broker.services.prop_stats_service import PropStatsError, PropStatsService
from tests.worker_key_fakes import World

SAMPLES = Path(__file__).resolve().parents[1] / "examples" / "nats"
OWNER, STRANGER, OTHER_OWNER = 4242, 1, 777


def _sample(name: str) -> dict:
  return json.loads((SAMPLES / f"{name}.json").read_text(encoding="utf-8"))


REPORT = _sample("reply.prop_report")
RESET = _sample("reply.prop_stats_reset")


class Worker:
  """A broker connection with the worker at its other end: *answer* is what comes
  back on a request, or is raised."""

  def __init__(self, answer):
    self.answer = answer
    self.is_connected = True
    self.nc = self
    self.requests: list[tuple[str, dict, float]] = []

  async def request(self, subject, payload, timeout):
    self.requests.append((subject, json.loads(payload), timeout))
    if isinstance(self.answer, Exception):
      raise self.answer
    data = self.answer
    return SimpleNamespace(
      data=data if isinstance(data, bytes) else json.dumps(data).encode()
    )


def _account(account_id="123456", gateway="MT5") -> Account:
  return Account(
    id=uuid.uuid4(),
    account_id=account_id,
    market=MarketTypeEnum.FOREX,
    gateway=gateway,
  )


async def _service(worker: Worker) -> PropStatsService:
  world = World()
  await world.add("tung", account="123456")
  await world.add("bob", account="999")
  return PropStatsService(world.service, connection=worker)


# ── the request ─────────────────────────────────────────────────────


@pytest.mark.parametrize(
  "call, answer, sample",
  [
    ("report", REPORT, "admin.prop_report"),
    ("reset", RESET, "admin.prop_stats_reset"),
  ],
)
async def test_one_worker_is_asked_on_its_own_subject(call, answer, sample):
  worker = Worker(answer)
  await getattr(await _service(worker), call)(_account())

  ((subject, request, timeout),) = worker.requests
  assert subject == "WORKER.tung.ADMIN"
  assert timeout == 8
  sent_at = datetime.fromisoformat(request.pop("timestamp"))
  assert abs(datetime.now(timezone.utc) - sent_at) < timedelta(minutes=1)
  expected = _sample(sample)
  del expected["timestamp"]
  assert request == expected


@pytest.mark.parametrize(
  "account",
  [_account("555"), _account(gateway=None), _account(gateway="CTRADER")],
  ids=["no-key", "no-gateway", "key-on-another-gateway"],
)
async def test_an_account_without_a_worker_asks_nobody(account):
  worker = Worker(REPORT)
  service = await _service(worker)
  with pytest.raises(PropStatsError) as failure:
    await service.report(account)
  assert failure.value.code is PropErrorEnum.NO_WORKER
  assert worker.requests == []


async def test_nothing_is_sent_while_the_broker_is_disconnected():
  """nats-py would keep the reset and send it after the user was told it failed."""
  worker = Worker(RESET)
  worker.is_connected = False
  with pytest.raises(PropStatsError) as failure:
    await (await _service(worker)).reset(_account())
  assert failure.value.code is PropErrorEnum.BROKER_DISCONNECTED
  assert worker.requests == []


# ── the answer ──────────────────────────────────────────────────────


async def test_limits_may_be_missing_or_passed_and_extra_fields_are_ignored():
  answer = json.loads(json.dumps(REPORT))
  answer["total"] |= {"real_balance": None, "remaining_max_loss": None, "new": 1}
  # Not a fixed amount either, when the worker sizes its entries from live equity.
  answer["total"]["balance"] = None
  answer["daily"] |= {"remaining_daily_loss": -20.0, "remaining_daily_equity": None}
  answer["added_later"] = {"x": 1}

  report = await (await _service(Worker(answer))).report(_account())
  assert report.total.balance is None and report.total.real_balance is None
  assert report.total.remaining_max_loss is None
  assert report.daily.remaining_daily_loss == -20  # exceeded by that much
  assert report.daily.remaining_daily_equity is None
  assert report.total.capital == 10000 and report.daily.balance == -120


FAILURES = [
  (NoRespondersError(), "WORKER_OFFLINE", 503),
  (NatsTimeoutError(), "WORKER_TIMEOUT", 504),
  (TimeoutError(), "WORKER_TIMEOUT", 504),
  (ConnectionClosedError(), "BROKER_DISCONNECTED", 503),
  ({"ok": False, "error": "PROP_DISABLED", "message": "off"}, "PROP_DISABLED", 409),
  ({"ok": False, "error": "WRONG_ACCOUNT", "message": "no"}, "WRONG_ACCOUNT", 409),
  ({"ok": False, "error": "INVALID_REQUEST"}, "INVALID_REQUEST", 502),
  ({"ok": False, "error": "UNAVAILABLE", "message": None}, "UNAVAILABLE", 503),
  # A code of a newer worker is still a refusal, and the broker's own codes are not
  # the worker's to use.
  ({"ok": False, "error": "SOMETHING_NEW", "message": "?"}, "UNAVAILABLE", 503),
  ({"ok": False, "error": "WORKER_TIMEOUT", "message": "?"}, "UNAVAILABLE", 503),
  (b"", "INVALID_REPLY", 502),
  (b"\xff\xfe", "INVALID_REPLY", 502),
  (b"[]", "INVALID_REPLY", 502),
  ({"ok": True}, "INVALID_REPLY", 502),
  ({"ok": False}, "INVALID_REPLY", 502),
  ({**REPORT, **RESET, "account_id": "999"}, "INVALID_REPLY", 502),
]


def _name(failure) -> str:
  return f"{failure!r}"[:40]


# ── over HTTP ───────────────────────────────────────────────────────


@pytest.fixture
async def api():
  worker = Worker(REPORT)
  service = await _service(worker)
  mine, second, theirs = _account(), _account("777"), _account("999")
  active = {OWNER: mine, OTHER_OWNER: theirs}

  class Accounts:
    async def get_active_account(self, telegram_user_id, platform=None):
      return active.get(telegram_user_id)

  app = FastAPI()
  app.include_router(get_core_router())
  app.dependency_overrides[get_account_repository] = Accounts
  app.dependency_overrides[get_prop_stats_service] = lambda: service
  app.dependency_overrides[ensure_api_key] = lambda: None
  client = TestClient(app)

  def reset(user_id=OWNER, account=mine):
    return client.post(
      f"/v1/telegram/{user_id}/prop-stats/reset", json={"account_id": str(account.id)}
    )

  return SimpleNamespace(
    app=app,
    client=client,
    worker=worker,
    active=active,
    mine=mine,
    second=second,
    theirs=theirs,
    report=lambda user_id=OWNER: client.get(f"/v1/telegram/{user_id}/prop-stats"),
    reset=reset,
  )


async def test_the_report_is_passed_on_with_the_account_it_is_about(api):
  response = api.report()
  assert response.status_code == 200
  expected = {
    key: value for key, value in REPORT.items() if key not in ("ok", "action")
  }
  assert response.json() == {**expected, "market": "FOREX", "gateway": "MT5"}


async def test_a_reset_says_how_many_rows_went(api):
  api.worker.answer = RESET
  response = api.reset()
  assert response.status_code == 200
  assert response.json() == {
    "account_id": "123456",
    "market": "FOREX",
    "gateway": "MT5",
    "deleted_rows": RESET["deleted_rows"],
  }


@pytest.mark.parametrize("call", ["report", "reset"])
@pytest.mark.parametrize("answer, code, status", FAILURES, ids=_name)
async def test_every_failure_keeps_its_code(api, call, answer, code, status):
  api.worker.answer = answer
  response = getattr(api, call)()
  assert response.status_code == status
  assert response.json()["detail"]["code"] == code
  assert response.json()["detail"]["message"]
  assert len(api.worker.requests) == 1


def test_every_code_has_a_status():
  assert set(_STATUS) == set(PropErrorEnum)


async def test_each_user_reaches_their_own_worker_only(api):
  api.worker.answer = {**REPORT, "account_id": "999"}
  assert api.report(OTHER_OWNER).json()["account_id"] == "999"
  assert [subject for subject, *_ in api.worker.requests] == ["WORKER.bob.ADMIN"]


@pytest.mark.parametrize("call", ["report", "reset"])
async def test_an_unlinked_user_reaches_no_worker(api, call):
  assert getattr(api, call)(STRANGER).status_code == 404
  assert api.worker.requests == []


@pytest.mark.parametrize("target", ["second", "theirs"])
async def test_a_reset_confirmed_for_another_account_deletes_nothing(api, target):
  """Whether the user switched since, or names somebody else's account."""
  response = api.reset(account=getattr(api, target))
  assert response.status_code == 409
  assert response.json()["detail"]["code"] == "ACCOUNT_SWITCHED"
  assert api.worker.requests == []


@pytest.mark.parametrize("body", [None, {}, {"account_id": None}, {"account_id": "x"}])
async def test_a_reset_has_to_name_its_account(api, body):
  response = api.client.post(f"/v1/telegram/{OWNER}/prop-stats/reset", json=body)
  assert response.status_code == 422
  assert api.worker.requests == []


async def test_the_endpoints_need_the_api_key(api):
  del api.app.dependency_overrides[ensure_api_key]
  assert api.report().status_code == 401
  assert api.reset().status_code == 401
  assert api.worker.requests == []
