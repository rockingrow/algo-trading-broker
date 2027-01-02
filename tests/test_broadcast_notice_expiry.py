"""Deleting public reply notices a day after they were posted."""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy.dialects import postgresql

from broker.constants import PUBLIC_REPLY_TTL_KEY
from broker.db.models import BroadcastNotice
from broker.db.repository import SqlAlchemyBroadcastMessageRepository
from broker.domain.broadcast_expiry import resolve_notice_ttl_seconds
from broker.interfaces.db_protocol import DueNotice
from broker.schemas.core import BroadcastAudienceEnum
from broker.services import broadcast_notice_expiry_job as job_module
from broker.services.broadcast_notice_expiry_job import BroadcastNoticeExpiryJob
from broker.services.notification_service import (
  BroadcastNotifier,
  ChatTarget,
  DeleteOutcome,
)
from tests.test_broadcast_expiry import _chat_row, _patch_session, _upsert

NOW = datetime(2027, 1, 2, 12, tzinfo=timezone.utc)
PUBLIC = BroadcastAudienceEnum.PUBLIC


@pytest.fixture(autouse=True)
def telegram_on(monkeypatch):
  monkeypatch.setattr(job_module.settings.telegram, "ENABLED", True)


class _Settings:
  def __init__(self, value=None, error=None):
    self.value = value
    self.error = error

  async def get_strict(self, key):
    assert key == PUBLIC_REPLY_TTL_KEY
    if self.error:
      raise self.error
    return self.value


class _Repository:
  def __init__(self, *notices, lapsed=0):
    self.notices = list(notices)
    self.lapsed = lapsed
    self.listed: list[datetime] = []
    self.dropped: list[datetime] = []

  async def drop_lapsed_notices(self, *, posted_before):
    self.dropped.append(posted_before)
    return self.lapsed

  async def list_due_notices(self, *, posted_before):
    self.listed.append(posted_before)
    return list(self.notices)

  async def forget_notice(self, notice_id):
    self.notices = [notice for notice in self.notices if notice.id != notice_id]


class _Telegram:
  def __init__(self, outcomes=None, cooling=()):
    self.outcomes = outcomes or {}
    self.cooling = cooling
    self.asked: list[tuple[str, str]] = []

  def cooldown_remaining(self, target):
    return 30.0 if str(target.chat_id) in self.cooling else 0.0

  async def delete_message(self, target, message_id):
    self.asked.append((str(target.chat_id), message_id))
    return self.outcomes.get(message_id, DeleteOutcome.OK)


def _notice(message_id="11", chat_id="-100"):
  return DueNotice(uuid.uuid4(), chat_id, message_id)


def _job(repository, telegram=None, settings=None, live=None, **options):
  return BroadcastNoticeExpiryJob(
    repository=repository,
    setting_repository=settings or _Settings(),
    notifier=telegram or _Telegram(),
    live_notifier=live or _Telegram(),
    clock=lambda: NOW,
    pause_seconds=0.0,
    **options,
  )


# ── The setting ─────────────────────────────────────────────────────


@pytest.mark.parametrize(
  ("raw", "seconds"),
  [
    (None, 86400),
    ("nonsense", 86400),
    ("0", 0),
    ("3599", 86400),
    ("3600", 3600),
    ("165600", 165600),
    ("165601", 86400),
    ("-1", 86400),
  ],
)
def test_the_lifetime_read_from_the_setting(raw, seconds):
  assert resolve_notice_ttl_seconds(raw) == seconds


# ── The queue ───────────────────────────────────────────────────────


async def test_a_public_reply_is_queued_for_deletion(monkeypatch):
  row = _chat_row(audience=PUBLIC)
  session = _patch_session(monkeypatch, [[row]])

  assert await _upsert(row, message_id=None, notice_message_ids=["12", "13"])

  assert [type(added) for added in session.added] == [BroadcastNotice] * 2
  assert [added.message_id for added in session.added] == ["12", "13"]
  assert {added.chat_id for added in session.added} == {"-100"}
  assert all(added.posted_at.tzinfo for added in session.added)


async def test_a_private_reply_is_not_queued(monkeypatch):
  row = _chat_row()
  session = _patch_session(monkeypatch, [[row]])

  assert await _upsert(row, message_id=None, notice_message_ids=["12"])

  assert session.added == []


async def test_due_means_old_enough_or_cleaned(monkeypatch):
  session = _patch_session(monkeypatch, [[]])

  await SqlAlchemyBroadcastMessageRepository().list_due_notices(posted_before=NOW)

  sql = str(session.statements[0].compile(dialect=postgresql.dialect()))
  assert "broadcast_notices.posted_at <= " in sql
  assert "OR broadcast_messages.cleaned_at IS NOT NULL" in sql


# ── A sweep ─────────────────────────────────────────────────────────


async def test_due_replies_are_deleted_and_forgotten():
  repository = _Repository(_notice("11"), _notice("12", "-200_7"))
  telegram = _Telegram()

  assert await _job(repository, telegram).run_once()

  assert telegram.asked == [("-100", "11"), ("-200", "12")]
  assert repository.notices == []
  assert repository.listed == [NOW - timedelta(days=1)]
  assert repository.dropped == [NOW - timedelta(hours=48)]


async def test_a_refused_delete_stays_queued_for_the_next_hour():
  repository = _Repository(_notice("11"), _notice("12"))
  telegram = _Telegram({"11": DeleteOutcome.REFUSED})

  assert await _job(repository, telegram).run_once()

  assert [notice.message_id for notice in repository.notices] == ["11"]


async def test_an_unanswered_delete_is_retried_soon():
  repository = _Repository(_notice("11"))
  telegram = _Telegram({"11": DeleteOutcome.FAILED})

  assert not await _job(repository, telegram).run_once()

  assert len(repository.notices) == 1


async def test_a_rate_limited_chat_is_left_alone_and_the_others_go_on():
  repository = _Repository(_notice("11"), _notice("12", "-200"))
  telegram = _Telegram(cooling=("-100",))

  assert not await _job(repository, telegram).run_once()

  assert telegram.asked == [("-200", "12")]


async def test_a_chat_the_live_broadcast_waits_on_is_left_alone():
  telegram = _Telegram()
  job = _job(_Repository(_notice()), telegram, live=_Telegram(cooling=("-100",)))

  assert not await job.run_once()

  assert telegram.asked == []


@pytest.mark.parametrize("value", ["0", "165600"])
async def test_a_setting_changed_during_a_sweep_stops_it(value):
  settings = _Settings()

  class _Changing(_Telegram):
    async def delete_message(self, target, message_id):
      settings.value = value
      return await super().delete_message(target, message_id)

  telegram = _Changing()
  repository = _Repository(_notice("11"), _notice("12"))

  assert not await _job(repository, telegram, settings).run_once()

  assert telegram.asked == [("-100", "11")]
  assert [notice.message_id for notice in repository.notices] == ["12"]


async def test_nothing_is_deleted_while_switched_off():
  repository = _Repository(_notice())
  telegram = _Telegram()

  assert await _job(repository, telegram, _Settings("0")).run_once()

  assert telegram.asked == []
  # The queue is still trimmed, or it would grow for as long as this is off.
  assert len(repository.dropped) == 1


async def test_an_unreadable_setting_deletes_nothing():
  telegram = _Telegram()
  job = _job(_Repository(_notice()), telegram, _Settings(error=RuntimeError("db")))

  with pytest.raises(RuntimeError):
    await job.run_once()

  assert telegram.asked == []


# ── The loop ────────────────────────────────────────────────────────


async def _until(condition):
  async with asyncio.timeout(2):
    while not condition():
      await asyncio.sleep(0)


async def test_a_wake_sweeps_without_waiting_for_the_hour():
  repository = _Repository()
  job = _job(repository)
  await job.start()
  await _until(lambda: len(repository.listed) == 1)

  job.wake()
  await _until(lambda: len(repository.listed) == 2)
  await job.stop()


async def test_a_failed_sweep_does_not_end_the_job():
  settings = _Settings(error=RuntimeError("db"))
  repository = _Repository()
  job = _job(repository, settings=settings, retry_seconds=0.0)
  await job.start()
  await asyncio.sleep(0)
  settings.error = None
  await _until(lambda: repository.listed)
  await job.stop()


# ── Telegram ────────────────────────────────────────────────────────


@pytest.mark.parametrize(
  ("status", "description", "outcome"),
  [
    (200, "", DeleteOutcome.OK),
    (400, "Bad Request: message to delete not found", DeleteOutcome.OK),
    (400, "Bad Request: message can't be deleted", DeleteOutcome.REFUSED),
    (403, "Forbidden: bot was kicked", DeleteOutcome.REFUSED),
    (429, "Too Many Requests", DeleteOutcome.FAILED),
    (502, "Bad Gateway", DeleteOutcome.FAILED),
    (None, "", DeleteOutcome.FAILED),
  ],
)
async def test_what_a_delete_answers(monkeypatch, status, description, outcome):
  requests = []

  def handler(request: httpx.Request) -> httpx.Response:
    requests.append(request)
    if status is None:
      raise httpx.ReadTimeout("slow")
    return httpx.Response(
      status, json={"description": description, "parameters": {"retry_after": 9}}
    )

  real_client = httpx.AsyncClient
  monkeypatch.setattr(
    httpx,
    "AsyncClient",
    lambda **_: real_client(transport=httpx.MockTransport(handler)),
  )
  notifier = BroadcastNotifier(bot_token="token")
  target = ChatTarget("-100")

  assert await notifier.delete_message(target, "11") is outcome

  assert requests[0].url.path.endswith("/deleteMessage")
  assert (notifier.cooldown_remaining(target) > 0) is (status == 429)
