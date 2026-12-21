"""The endpoint the bot hands a reader's question to.

Its whole job is two gates and a publish. What these pin is that it does
nothing else — above all, that the broadcast a question is answered about comes
from the operator's allow-list and never from the request.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from fastapi import FastAPI
from fastapi.testclient import TestClient

from broker.domain.broadcast_reply import ReplyQuota
from broker.providers import (
  get_broadcast_reply_policy,
  get_broadcast_reply_repository,
)
from broker.router import get_core_router
from broker.security.ensure_api_key import ensure_api_key
from broker.services.broadcast_reply_policy import ReplyScope

PATH = "/v1/telegram/broadcast/queries"


class FakePolicy:
  def __init__(self, scope: ReplyScope | None, *, raises: bool = False):
    self.scope = scope
    self.raises = raises

  async def resolve(self, reply_chat_id: str):
    if self.raises:
      raise RuntimeError("database down")
    return self.scope


class FakeReplyRepo:
  def __init__(self, quota: ReplyQuota | None = None, *, raises: bool = False):
    self.quota = quota or ReplyQuota(allowed=True)
    self.raises = raises
    self.calls: list[dict] = []

  async def consume(self, *, broadcast_chat_id, telegram_user_id, now=None):
    if self.raises:
      raise RuntimeError("database down")
    self.calls.append(
      {"broadcast_chat_id": broadcast_chat_id, "telegram_user_id": telegram_user_id}
    )
    return self.quota


class FakePublisher:
  def __init__(self, ok: bool = True):
    self.ok = ok
    self.published: list = []

  async def publish(self, query):
    self.published.append(query)
    return self.ok


def _client(
  *,
  scope=ReplyScope("-1002222", "-1001111"),
  quota=None,
  publisher=None,
  policy=None,
  reply_repo=None,
):
  app = FastAPI()
  app.include_router(get_core_router())
  app.dependency_overrides[ensure_api_key] = lambda: None
  app.dependency_overrides[get_broadcast_reply_policy] = lambda: (
    policy or FakePolicy(scope)
  )
  repo = reply_repo or FakeReplyRepo(quota)
  app.dependency_overrides[get_broadcast_reply_repository] = lambda: repo
  app.state.broadcast_query_publisher = publisher or FakePublisher()
  client = TestClient(app)
  client.repo = repo
  return client


def _body(**extra):
  payload = {
    "kind": "signals",
    "telegram_user_id": 42,
    "reply_chat_id": "-1002222",
    "reply_to_message_id": 55,
  }
  payload.update(extra)
  return payload


def test_a_permitted_question_is_queued():
  publisher = FakePublisher()
  client = _client(publisher=publisher)
  response = client.post(PATH, json=_body())
  assert response.status_code == 200
  assert response.json() == {
    "queued": True,
    "allowed": True,
    "level": 0,
    "muted_until": None,
    "notify": False,
  }
  assert len(publisher.published) == 1


def test_the_broadcast_asked_about_comes_from_the_allow_list():
  # The bot sends the chat the mention arrived in; which broadcast that chat
  # may read is the broker's to decide.
  publisher = FakePublisher()
  client = _client(publisher=publisher)
  client.post(PATH, json=_body())
  queued = publisher.published[0]
  assert queued.broadcast_chat_id == "-1001111"
  assert queued.reply_chat_id == "-1002222"


def test_a_chat_outside_the_allow_list_is_refused():
  client = _client(scope=None)
  assert client.post(PATH, json=_body()).status_code == 403


def test_an_unreadable_allow_list_answers_unavailable_not_forbidden():
  # A gate that cannot be read must not read as "no".
  client = _client(policy=FakePolicy(None, raises=True))
  assert client.post(PATH, json=_body()).status_code == 503


def test_the_allowance_is_counted_against_the_broadcast_chat():
  client = _client()
  client.post(PATH, json=_body())
  assert client.repo.calls == [
    {"broadcast_chat_id": "-1001111", "telegram_user_id": 42}
  ]


def test_a_muted_asker_is_refused_without_queueing_anything():
  until = datetime.now(timezone.utc) + timedelta(hours=1)
  publisher = FakePublisher()
  client = _client(
    quota=ReplyQuota(allowed=False, level=2, muted_until=until, notify=True),
    publisher=publisher,
  )
  response = client.post(PATH, json=_body())
  # 200, not 429: the bot must tell a muted reader apart from a broker that is
  # itself rate-limiting it.
  assert response.status_code == 200
  body = response.json()
  assert body["allowed"] is False
  assert body["level"] == 2
  assert body["notify"] is True
  assert publisher.published == []


def test_an_unreadable_allowance_answers_unavailable():
  client = _client(reply_repo=FakeReplyRepo(raises=True))
  assert client.post(PATH, json=_body()).status_code == 503


def test_a_queue_that_will_not_take_it_answers_unavailable():
  client = _client(publisher=FakePublisher(ok=False))
  assert client.post(PATH, json=_body()).status_code == 503


def test_the_page_size_is_the_brokers_to_set():
  # The bot does not get to ask for a hundred rows.
  publisher = FakePublisher()
  client = _client(publisher=publisher)
  client.post(PATH, json=_body(offset=8))
  assert publisher.published[0].limit == 8
  assert publisher.published[0].offset == 8


def test_a_signal_id_is_upper_cased_on_the_way_in():
  publisher = FakePublisher()
  client = _client(publisher=publisher)
  client.post(PATH, json=_body(kind="signal", signal_uxid="4330216f2e02a8b9"))
  assert publisher.published[0].signal_uxid == "4330216F2E02A8B9"


def test_an_unknown_kind_is_rejected():
  client = _client()
  assert client.post(PATH, json=_body(kind="everything")).status_code == 422


# ── The contract refuses what it cannot answer ──────────────────────


def test_a_signal_question_with_no_trade_named_is_refused():
  # Accepted, it would answer 200, spend the asker's allowance, publish, and
  # then be dropped by a consumer with nothing to reply about.
  client = _client()
  response = client.post(PATH, json=_body(kind="signal"))
  assert response.status_code == 422
  assert client.repo.calls == []


def test_a_blank_uxid_is_refused_the_same_way():
  client = _client()
  assert (
    client.post(PATH, json=_body(kind="signal", signal_uxid="   ")).status_code == 422
  )


def test_a_list_question_needs_no_trade():
  client = _client()
  assert client.post(PATH, json=_body(kind="signals")).status_code == 200
