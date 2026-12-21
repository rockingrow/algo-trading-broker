"""The operator's way back out of a mute.

The escalation tops out at a day, so a reader who was muted wrongly — by a
burst that was not theirs, or by pasting a list of ids — cannot undo it from
their side. These pin that the route exists, that it reaches the repository,
and that lifting forgives the strikes rather than only the clock.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from fastapi import FastAPI
from fastapi.testclient import TestClient

from broker.db.models import BroadcastReplyMute
from broker.providers import (
  get_admin_notifier,
  get_broadcast_reply_repository,
)
from broker.router import get_core_router
from broker.security.ensure_api_key import ensure_api_key

LIST_PATH = "/admin/settings/broadcast-reply-mutes"
LIFT_PATH = "/admin/settings/broadcast-reply-mutes/lift"

NOW = datetime(2026, 12, 18, 10, 0, 0, tzinfo=timezone.utc)


def _mute(**kwargs) -> BroadcastReplyMute:
  row = BroadcastReplyMute(
    broadcast_chat_id="-1001111",
    telegram_user_id=42,
    request_count=0,
    strikes=3,
    warned=True,
    muted_until=NOW + timedelta(days=1),
  )
  for key, value in kwargs.items():
    setattr(row, key, value)
  return row


class FakeReplyRepo:
  def __init__(self, rows=None, *, lifted: bool = True):
    self.rows = list(rows or [])
    self.lifted = lifted
    self.list_calls: list[dict] = []
    self.unmute_calls: list[dict] = []

  async def list_muted(self, *, broadcast_chat_id=None, now=None):
    self.list_calls.append({"broadcast_chat_id": broadcast_chat_id})
    if broadcast_chat_id:
      return [r for r in self.rows if r.broadcast_chat_id == broadcast_chat_id]
    return list(self.rows)

  async def unmute(self, *, broadcast_chat_id, telegram_user_id):
    self.unmute_calls.append(
      {"broadcast_chat_id": broadcast_chat_id, "telegram_user_id": telegram_user_id}
    )
    if self.lifted:
      self.rows = [
        r
        for r in self.rows
        if not (
          r.broadcast_chat_id == broadcast_chat_id
          and r.telegram_user_id == telegram_user_id
        )
      ]
    return self.lifted


class FakeNotifier:
  def __init__(self):
    self.messages: list[str] = []

  async def send_message(self, text, chat_id=None):
    self.messages.append(text)
    return True


def _client(repo=None, notifier=None):
  app = FastAPI()
  app.include_router(get_core_router())
  app.dependency_overrides[ensure_api_key] = lambda: None
  repository = repo or FakeReplyRepo([_mute()])
  app.dependency_overrides[get_broadcast_reply_repository] = lambda: repository
  note = notifier or FakeNotifier()
  app.dependency_overrides[get_admin_notifier] = lambda: note
  client = TestClient(app)
  client.repo = repository
  client.notifier = note
  return client


# ── Listing ─────────────────────────────────────────────────────────


def test_the_listing_reports_who_is_muted():
  client = _client()
  body = client.get(LIST_PATH).json()
  assert len(body["mutes"]) == 1
  assert body["mutes"][0]["telegram_user_id"] == 42
  assert body["mutes"][0]["level"] == 3


def test_the_listing_can_be_narrowed_to_one_broadcast():
  repo = FakeReplyRepo([_mute(), _mute(broadcast_chat_id="-1003333")])
  client = _client(repo)
  body = client.get(f"{LIST_PATH}?broadcast_chat_id=-1003333").json()
  assert [m["broadcast_chat_id"] for m in body["mutes"]] == ["-1003333"]
  assert repo.list_calls[0]["broadcast_chat_id"] == "-1003333"


def test_a_row_whose_clock_has_run_out_is_not_listed():
  # The repository filters by time, but the endpoint must not resurrect one
  # that slipped through with muted_until cleared.
  client = _client(FakeReplyRepo([_mute(muted_until=None)]))
  assert client.get(LIST_PATH).json()["mutes"] == []


def test_the_level_never_exceeds_the_ladder():
  client = _client(FakeReplyRepo([_mute(strikes=9)]))
  assert client.get(LIST_PATH).json()["mutes"][0]["level"] == 3


# ── Lifting ─────────────────────────────────────────────────────────


def test_lifting_reaches_the_repository():
  client = _client()
  response = client.post(
    LIFT_PATH, json={"broadcast_chat_id": "-1001111", "telegram_user_id": 42}
  )
  assert response.status_code == 200
  assert client.repo.unmute_calls == [
    {"broadcast_chat_id": "-1001111", "telegram_user_id": 42}
  ]


def test_lifting_answers_with_what_is_left():
  client = _client()
  body = client.post(
    LIFT_PATH, json={"broadcast_chat_id": "-1001111", "telegram_user_id": 42}
  ).json()
  # The operator sees the list they were reading update, rather than having to
  # ask again to find out whether it worked.
  assert body["mutes"] == []


def test_lifting_an_unknown_reader_is_a_404():
  client = _client(FakeReplyRepo([], lifted=False))
  response = client.post(
    LIFT_PATH, json={"broadcast_chat_id": "-1001111", "telegram_user_id": 99}
  )
  assert response.status_code == 404


def test_lifting_is_announced_to_the_admin_channel():
  client = _client()
  client.post(LIFT_PATH, json={"broadcast_chat_id": "-1001111", "telegram_user_id": 42})
  assert client.notifier.messages
  assert "42" in client.notifier.messages[0]


def test_a_failed_lift_announces_nothing():
  client = _client(FakeReplyRepo([], lifted=False))
  client.post(LIFT_PATH, json={"broadcast_chat_id": "-1001111", "telegram_user_id": 99})
  assert client.notifier.messages == []


def test_the_reader_must_be_named():
  client = _client()
  assert (
    client.post(LIFT_PATH, json={"broadcast_chat_id": "-1001111"}).status_code == 422
  )
