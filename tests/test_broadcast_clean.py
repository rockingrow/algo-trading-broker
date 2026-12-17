"""Deleting signal messages on an operator's request.

Three layers: the chat row's ``telegram_state`` as the repository writes it, what
the dispatcher deletes and stops posting, and the background run that walks the
trades (``broker/services/broadcast_clean_service.py``).
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid

import pytest
from sqlalchemy.dialects import postgresql

from broker.constants import SILENT_SIGNAL
from broker.db import repository as repositories
from broker.db.repository import SqlAlchemyBroadcastMessageRepository
from broker.domain.broadcast_clean import (
  is_cleaned,
  is_cleaned_chat,
  is_in_scope,
  statuses_in,
)
from broker.interfaces.db_protocol import TelegramMessageCount
from broker.schemas.core import (
  BroadcastCleanRunStateEnum,
  BroadcastCleanScopeEnum,
  BroadcastLogStatusEnum,
  BroadcastStatusEnum,
  BroadcastTelegramStateEnum,
  SignalActionEnum,
)
from broker.services import broadcast_clean_service as clean_module
from broker.services import broadcast_service as bs
from broker.services.broadcast_clean_service import (
  BroadcastCleanService,
  CleanInProgressError,
  CleanUnavailableError,
)
from broker.services.broadcast_service import CycleDeletion
from broker.services.notification_service import (
  DeleteOutcome,
  EditOutcome,
  SendOutcome,
  SendResult,
)
from tests.test_broadcast_expiry import (
  _ENTRY,
  _Telegram,
  _chat_row,
  _closed_cycle,
  _dispatcher,
  _event,
  _future,
  _now,
  _past,
  _patch_session,
  _reopen,
  _upsert,
)
from tests.test_broadcast_service import FakeBroadcastRepository

CLOSED = BroadcastCleanScopeEnum.CLOSED
ALL = BroadcastCleanScopeEnum.ALL
State = BroadcastTelegramStateEnum


@pytest.fixture(autouse=True)
def telegram_on(monkeypatch):
  monkeypatch.setattr(bs.settings.telegram, "ENABLED", True)


@pytest.fixture
def repo():
  return FakeBroadcastRepository()


async def _open_cycle(repo, dispatcher):
  """A running trade whose message has been delivered."""
  cycle = await _event(repo, SignalActionEnum.LONG, 0)
  cycle.expires_at = None
  await dispatcher.dispatch(cycle.id)
  return cycle


def _settled(repo) -> bool:
  return all(entry.status is BroadcastLogStatusEnum.DELIVERED for entry in repo.logs)


# ── Scopes ──────────────────────────────────────────────────────────


@pytest.mark.parametrize(
  ("scope", "expected"),
  [
    (CLOSED, {BroadcastStatusEnum.CLOSED}),
    (ALL, set(BroadcastStatusEnum)),
  ],
)
def test_each_scope_covers_its_statuses(scope, expected):
  assert set(statuses_in(scope)) == expected


def test_the_running_trades_have_no_scope_of_their_own():
  """``ALL`` is the only scope that reaches a live trade, deliberately: a
  cleaned trade never updates again, so the live ones are not offered as a
  group to tidy up on their own."""
  assert set(BroadcastCleanScopeEnum) == {ALL, CLOSED}


@pytest.mark.parametrize("status", [BroadcastStatusEnum.TP1, "TP1"])
def test_scope_membership_reads_the_enum_or_its_value(status):
  from types import SimpleNamespace

  cycle = SimpleNamespace(status=status)
  assert is_in_scope(cycle, ALL)
  assert not is_in_scope(cycle, CLOSED)


def test_the_trade_is_cleaned_from_the_moment_it_is_stamped():
  """The cycle's own flag, not a reading of its chats.

  It is stamped before the first delete call, so it already holds while
  Telegram is being asked — which is the window a per-chat answer misses.
  """
  from types import SimpleNamespace

  assert not is_cleaned(SimpleNamespace(cleaned_at=None))
  assert is_cleaned(SimpleNamespace(cleaned_at=_past()))


def test_a_chat_says_for_itself_whether_its_own_message_was_cleaned():
  from types import SimpleNamespace

  assert not is_cleaned_chat(SimpleNamespace(telegram_state=State.ON_TELEGRAM))
  assert not is_cleaned_chat(SimpleNamespace(telegram_state=State.EXPIRED))
  assert is_cleaned_chat(SimpleNamespace(telegram_state=State.CLEANED))


# ── Repository: what each write records ─────────────────────────────


@pytest.mark.parametrize(
  ("write", "expected"),
  [
    ({"message_id": "10", "delivered_seq": 1}, State.ON_TELEGRAM),
    ({"message_id": None, "delivered_seq": 1}, State.UNCONFIRMED),
    ({"message_id": None}, State.NOT_SENT),
  ],
  ids=["posted", "unanswered-send", "failed-send"],
)
async def test_a_new_chat_row_records_whether_its_message_is_posted(
  monkeypatch, write, expected
):
  session = _patch_session(monkeypatch, [[]])

  assert await _upsert(_chat_row(), **write)

  assert session.added[0].telegram_state is expected


@pytest.mark.parametrize(
  ("before", "write", "expected"),
  [
    (
      {"message_id": None, "telegram_state": State.NOT_SENT},
      {"message_id": "20", "delivered_seq": 2},
      State.ON_TELEGRAM,
    ),
    (
      {"message_id": None, "telegram_state": State.NOT_SENT},
      {"message_id": None, "delivered_seq": 2},
      State.UNCONFIRMED,
    ),
    (
      {"message_id": None, "telegram_state": State.NOT_SENT},
      {"message_id": None},
      State.NOT_SENT,
    ),
    (
      {"message_id": None, "telegram_state": State.EXPIRED},
      {"message_id": "20", "delivered_seq": 2},
      State.ON_TELEGRAM,
    ),
    (
      {"message_id": None, "telegram_state": State.EXPIRED},
      {"message_id": None, "delivered_seq": 2},
      State.UNCONFIRMED,
    ),
    (
      {"message_id": "10", "telegram_state": State.ON_TELEGRAM},
      {"message_id": None},
      State.ON_TELEGRAM,
    ),
    (
      {"message_id": "10", "telegram_state": State.ON_TELEGRAM},
      {"message_id": None, "delivered_seq": 2},
      State.ON_TELEGRAM,
    ),
  ],
  ids=[
    "retry-landed",
    "retry-unanswered",
    "retry-failed",
    "reposted-after-expiry",
    "repost-unanswered",
    "edit-failed",
    "keeps-the-id-it-has",
  ],
)
async def test_an_upsert_moves_the_state_with_the_message(
  monkeypatch, before, write, expected
):
  row = _chat_row(**before)
  _patch_session(monkeypatch, [[row]])

  assert await _upsert(row, **write)

  assert row.telegram_state is expected


@pytest.mark.parametrize(
  ("before", "deleted_by", "expected"),
  [
    (State.ON_TELEGRAM, State.EXPIRED, State.EXPIRED),
    (State.ON_TELEGRAM, State.CLEANED, State.CLEANED),
    (State.EXPIRED, State.CLEANED, State.CLEANED),
    (State.CLEANED, State.EXPIRED, State.CLEANED),
  ],
)
async def test_a_deletion_records_who_deleted_and_cleaned_is_final(
  monkeypatch, before, deleted_by, expected
):
  row = _chat_row(telegram_state=before)
  _patch_session(monkeypatch, [[row]])

  assert await SqlAlchemyBroadcastMessageRepository().mark_chat_deleted(
    row.broadcast_message_id,
    chat_id="-100",
    deleted_at=_now(),
    event_count=2,
    state=deleted_by,
  )

  assert row.telegram_state is expected


# ── Repository: the clean run's queries ─────────────────────────────


async def test_the_listing_asks_for_cycles_in_scope_that_hold_messages(monkeypatch):
  cycle_id = uuid.uuid4()
  session = _patch_session(monkeypatch, [[cycle_id]])

  found = await SqlAlchemyBroadcastMessageRepository().list_cycle_ids_on_telegram(
    statuses=statuses_in(ALL)
  )

  assert found == [cycle_id]
  compiled = session.statements[0].compile(dialect=postgresql.dialect())
  sql = str(compiled)
  assert "broadcast_messages.status IN " in sql
  assert "EXISTS (SELECT" in sql
  assert "broadcast_message_chats.message_id IS NOT NULL" in sql
  assert "jsonb_array_length(broadcast_message_chats.notice_message_ids) > " in sql
  assert 'ORDER BY broadcast_messages."createdAt" ASC' in sql
  assert "expires_at <=" not in sql


async def test_the_listing_can_be_bounded_to_what_was_already_broadcast(monkeypatch):
  """The cutoff is what keeps a confirmation answered later from growing."""
  cycle_id = uuid.uuid4()
  session = _patch_session(monkeypatch, [[cycle_id]])

  found = await SqlAlchemyBroadcastMessageRepository().list_cycle_ids_on_telegram(
    statuses=statuses_in(ALL), created_before=_now()
  )

  assert found == [cycle_id]
  sql = str(session.statements[0].compile(dialect=postgresql.dialect()))
  assert 'broadcast_messages."createdAt" <= ' in sql


async def test_the_listing_takes_no_more_than_it_is_asked_for(monkeypatch):
  """The cap reaches the query, so neither it nor the id list grows unbounded."""
  session = _patch_session(monkeypatch, [[uuid.uuid4()]])

  await SqlAlchemyBroadcastMessageRepository().list_cycle_ids_on_telegram(
    statuses=statuses_in(ALL), limit=500
  )

  sql = str(session.statements[0].compile(dialect=postgresql.dialect()))
  assert "LIMIT" in sql


async def test_the_first_clean_stamp_stands(monkeypatch):
  """A second run is not a second decision."""
  from types import SimpleNamespace

  first = _now()
  cycle = SimpleNamespace(id=uuid.uuid4(), cleaned_at=None)
  _patch_session(monkeypatch, [[cycle], [cycle]])
  repository = SqlAlchemyBroadcastMessageRepository()

  assert await repository.mark_cycle_cleaning(cycle.id, cleaned_at=first)
  assert cycle.cleaned_at is first

  assert await repository.mark_cycle_cleaning(cycle.id, cleaned_at=_future())
  assert cycle.cleaned_at is first


async def test_a_notice_that_is_gone_leaves_the_row_naming_the_rest(monkeypatch):
  """Replaces the list — the writer for a notice deleted, not one added."""
  row = _chat_row()
  row.notice_message_ids = ["801", "802", "803"]
  _patch_session(monkeypatch, [[row]])

  assert await SqlAlchemyBroadcastMessageRepository().keep_chat_notices(
    row.broadcast_message_id, chat_id="-100", notice_message_ids=["802", "803"]
  )

  assert row.notice_message_ids == ["802", "803"]


@pytest.mark.parametrize(
  ("before", "expected"),
  [
    (State.ON_TELEGRAM, State.GONE),
    (State.UNCONFIRMED, State.GONE),
    (State.CLEANED, State.CLEANED),
  ],
)
async def test_a_message_deleted_by_hand_drops_its_id_with_its_state(
  monkeypatch, before, expected
):
  row = _chat_row(telegram_state=before)
  row.message_id = "101"
  row.notice_message_ids = ["801"]
  _patch_session(monkeypatch, [[row]])

  assert await SqlAlchemyBroadcastMessageRepository().mark_chat_message_gone(
    row.broadcast_message_id, chat_id="-100"
  )

  assert row.message_id is None
  assert row.telegram_state is expected
  # Deleting a message does not take the replies under it.
  assert row.notice_message_ids == ["801"]


async def test_the_counts_are_grouped_by_status(monkeypatch):
  statements = []

  class _Rows:
    def all(self):
      return [
        (BroadcastStatusEnum.RUNNING, 2, 5, 1),
        (BroadcastStatusEnum.CLOSED, 7, 30, 0),
      ]

  class _Session:
    async def execute(self, statement):
      statements.append(statement)
      return _Rows()

  @contextlib.asynccontextmanager
  async def session():
    yield _Session()

  monkeypatch.setattr(repositories.broadcast_message._session, "get_session", session)

  counts = await SqlAlchemyBroadcastMessageRepository().count_messages_on_telegram()

  assert counts == {
    BroadcastStatusEnum.RUNNING: TelegramMessageCount(
      trades=2, messages=5, unconfirmed=1
    ),
    BroadcastStatusEnum.CLOSED: TelegramMessageCount(
      trades=7, messages=30, unconfirmed=0
    ),
  }
  sql = str(statements[0].compile(dialect=postgresql.dialect()))
  assert "JOIN broadcast_message_chats ON " in sql
  assert "count(DISTINCT CASE WHEN" in sql
  assert "jsonb_array_length(broadcast_message_chats.notice_message_ids)" in sql
  assert "broadcast_message_chats.telegram_state = " in sql
  assert "GROUP BY broadcast_messages.status" in sql


async def test_a_database_error_while_counting_is_raised(monkeypatch):
  """Zeros would read as an empty channel."""

  @contextlib.asynccontextmanager
  async def broken():
    raise RuntimeError("db down")
    yield

  monkeypatch.setattr(repositories.broadcast_message._session, "get_session", broken)

  with pytest.raises(RuntimeError):
    await SqlAlchemyBroadcastMessageRepository().count_messages_on_telegram()


# ── Dispatcher: what a clean deletes ────────────────────────────────


async def test_cleaning_a_running_trade_deletes_its_message(repo):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _open_cycle(repo, dispatcher)

  deletion = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert deletion == CycleDeletion(DeleteOutcome.OK, deleted=1)
  assert telegram.deleted == [("-100", "101")]
  chat = repo.chats[cycle.id]["-100"]
  assert chat.message_id is None
  assert chat.telegram_state is State.CLEANED


async def test_the_reply_notices_go_with_the_message(repo):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _closed_cycle(repo, dispatcher)

  deletion = await dispatcher.clean_cycle(cycle.id, scope=CLOSED)

  assert deletion == CycleDeletion(DeleteOutcome.OK, deleted=2)
  assert telegram.deleted == [("-100", "501"), ("-100", "101")]
  assert repo.chats[cycle.id]["-100"].notice_message_ids == []


async def test_a_trade_closed_before_expiry_existed_is_cleaned(repo):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  cycle.expires_at = None

  await dispatcher.clean_cycle(cycle.id, scope=CLOSED)

  assert ("-100", "101") in telegram.deleted


@pytest.mark.parametrize("deadline", [_past, _future], ids=["overdue", "not-due-yet"])
async def test_the_deadline_of_a_closed_trade_does_not_matter(repo, deadline):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  cycle.expires_at = deadline()

  await dispatcher.clean_cycle(cycle.id, scope=CLOSED)

  assert repo.chats[cycle.id]["-100"].telegram_state is State.CLEANED


async def test_a_running_trade_is_left_alone_by_the_closed_scope(repo):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _open_cycle(repo, dispatcher)

  deletion = await dispatcher.clean_cycle(cycle.id, scope=CLOSED)

  assert deletion == CycleDeletion(DeleteOutcome.OK)
  assert telegram.deleted == []
  assert repo.chats[cycle.id]["-100"].telegram_state is State.ON_TELEGRAM


async def test_a_trade_at_tp1_is_taken_by_the_all_scope(repo):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _open_cycle(repo, dispatcher)
  cycle.status = BroadcastStatusEnum.TP1

  await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert telegram.deleted == [("-100", "101")]


async def test_a_trade_at_tp1_is_left_alone_by_the_closed_scope(repo):
  """A partial take-profit leaves the rest of the position live."""
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _open_cycle(repo, dispatcher)
  cycle.status = BroadcastStatusEnum.TP1

  await dispatcher.clean_cycle(cycle.id, scope=CLOSED)

  assert telegram.deleted == []
  assert repo.chats[cycle.id]["-100"].telegram_state is State.ON_TELEGRAM


async def test_the_all_scope_takes_running_and_closed_trades(repo):
  dispatcher, telegram = _dispatcher(repo)
  closed = await _closed_cycle(repo, dispatcher)
  running = await repo.record_event(
    strategy="strat",
    signal_uxid="1111222233334444",
    symbol="XAGUSD",
    timeframe="15",
    action=SignalActionEnum.LONG,
    event=dict(_ENTRY),
  )
  running.expires_at = None
  await dispatcher.dispatch(running.id)

  await dispatcher.clean_cycle(closed.id, scope=ALL)
  await dispatcher.clean_cycle(running.id, scope=ALL)

  assert telegram.deleted == [("-100", "501"), ("-100", "101"), ("-100", "102")]


async def test_both_audiences_are_cleaned(repo):
  dispatcher, telegram = _dispatcher(repo, public="-200")
  cycle = await _open_cycle(repo, dispatcher)

  deletion = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert deletion.deleted == 2
  assert telegram.deleted == [("-100", "101"), ("-200", "102")]


async def test_a_message_deleted_by_hand_counts_as_cleaned(repo):
  telegram = _Telegram()
  telegram.delete_outcomes = {"101": DeleteOutcome.MISSING}
  dispatcher, _ = _dispatcher(repo, telegram=telegram)
  cycle = await _open_cycle(repo, dispatcher)

  deletion = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert deletion == CycleDeletion(DeleteOutcome.OK, deleted=1)
  assert repo.chats[cycle.id]["-100"].telegram_state is State.CLEANED


async def test_a_message_telegram_refuses_to_delete_stays_recorded_as_posted(repo):
  telegram = _Telegram()
  telegram.delete_outcomes = {"101": DeleteOutcome.REFUSED}
  dispatcher, _ = _dispatcher(repo, telegram=telegram)
  cycle = await _open_cycle(repo, dispatcher)

  deletion = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert deletion == CycleDeletion(DeleteOutcome.REFUSED)
  chat = repo.chats[cycle.id]["-100"]
  assert chat.message_id == "101"
  assert chat.telegram_state is State.ON_TELEGRAM


async def test_a_refused_clean_does_not_start_the_expiry_give_up_clock(repo):
  telegram = _Telegram()
  telegram.delete_outcomes = {"101": DeleteOutcome.REFUSED}
  dispatcher, _ = _dispatcher(repo, telegram=telegram)
  cycle = await _closed_cycle(repo, dispatcher)

  await dispatcher.clean_cycle(cycle.id, scope=CLOSED)

  assert getattr(cycle, "delete_first_refused_at", None) is None


async def test_a_notice_telegram_refuses_is_kept_for_the_next_run(repo):
  telegram = _Telegram()
  telegram.delete_outcomes = {"501": DeleteOutcome.REFUSED}
  dispatcher, _ = _dispatcher(repo, telegram=telegram)
  cycle = await _closed_cycle(repo, dispatcher)

  deletion = await dispatcher.clean_cycle(cycle.id, scope=CLOSED)

  assert deletion == CycleDeletion(DeleteOutcome.REFUSED, deleted=1)
  chat = repo.chats[cycle.id]["-100"]
  assert chat.telegram_state is State.CLEANED
  assert chat.notice_message_ids == ["501"]
  assert await repo.list_cycle_ids_on_telegram(statuses=statuses_in(CLOSED)) == [
    cycle.id
  ]


async def test_a_rate_limited_delete_says_how_long_to_wait(repo):
  class Limited(_Telegram):
    def cooldown_remaining(self, chat):
      return 7.0 if self.deleted else 0.0

  telegram = Limited()
  telegram.delete_outcomes = {"101": DeleteOutcome.FAILED}
  dispatcher, _ = _dispatcher(repo, telegram=telegram)
  cycle = await _open_cycle(repo, dispatcher)

  deletion = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert deletion == CycleDeletion(DeleteOutcome.FAILED, retry_after=7.0)
  assert repo.chats[cycle.id]["-100"].telegram_state is State.ON_TELEGRAM


async def test_a_trade_that_closes_between_two_chats_is_cleaned_in_both(repo):
  """One cleaned chat has silenced it already, so the other must not stay."""

  class ClosesMidway(_Telegram):
    async def delete_message(self, chat, message_id):
      for cycle in repo.by_id.values():
        cycle.status = BroadcastStatusEnum.CLOSED
      return await super().delete_message(chat, message_id)

  dispatcher, telegram = _dispatcher(repo, telegram=ClosesMidway(), public="-200")
  cycle = await _open_cycle(repo, dispatcher)

  await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert telegram.deleted == [("-100", "101"), ("-200", "102")]


async def test_an_unreadable_trade_is_worth_another_try(repo):
  dispatcher, _ = _dispatcher(repo)

  deletion = await dispatcher.clean_cycle(uuid.uuid4(), scope=ALL)

  assert deletion.outcome is DeleteOutcome.FAILED


async def test_the_expiry_job_records_its_own_deletions_as_expired(repo):
  dispatcher, _ = _dispatcher(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  cycle.expires_at = _past()

  assert await dispatcher.delete_expired_cycle(cycle.id) is DeleteOutcome.OK

  assert repo.chats[cycle.id]["-100"].telegram_state is State.EXPIRED


async def test_the_expiry_job_finishing_off_notices_leaves_the_trade_cleaned(repo):
  telegram = _Telegram()
  telegram.delete_outcomes = {"501": DeleteOutcome.REFUSED}
  dispatcher, _ = _dispatcher(repo, telegram=telegram)
  cycle = await _closed_cycle(repo, dispatcher)
  await dispatcher.clean_cycle(cycle.id, scope=CLOSED)

  telegram.delete_outcomes = {}
  cycle.expires_at = _past()
  assert await dispatcher.delete_expired_cycle(cycle.id) is DeleteOutcome.OK

  chat = repo.chats[cycle.id]["-100"]
  assert chat.notice_message_ids == []
  assert chat.telegram_state is State.CLEANED


# ── Dispatcher: what a cleaned trade no longer gets ─────────────────


@pytest.mark.parametrize(
  "action", [SignalActionEnum.TP1, SignalActionEnum.TP2, SignalActionEnum.SL]
)
async def test_a_cleaned_trade_stays_silent_on_its_next_event(repo, action):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _open_cycle(repo, dispatcher)
  await dispatcher.clean_cycle(cycle.id, scope=ALL)

  await _event(repo, action, 5)
  await dispatcher.dispatch(cycle.id)

  assert len(telegram.sent) == 1
  assert telegram.edited == []
  assert telegram.replied == []
  assert _settled(repo)
  assert repo.chats[cycle.id]["-100"].telegram_state is State.CLEANED


async def test_a_cleaned_trade_stays_silent_when_a_late_holder_reopens_it(repo):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  await dispatcher.clean_cycle(cycle.id, scope=CLOSED)

  _reopen(repo, cycle)
  await dispatcher.dispatch(cycle.id)

  assert len(telegram.sent) == 1
  assert _settled(repo)


async def test_a_chat_added_after_the_clean_is_not_told_about_the_trade(repo):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _open_cycle(repo, dispatcher)
  await dispatcher.clean_cycle(cycle.id, scope=ALL)
  dispatcher, telegram = _dispatcher(repo, telegram=telegram, public="-200")

  await _event(repo, SignalActionEnum.TP2, 5)
  await dispatcher.dispatch(cycle.id)

  assert [chat for chat, _ in telegram.sent] == ["-100"]
  assert "-200" not in repo.chats[cycle.id]


async def test_a_message_that_could_not_be_deleted_is_still_edited(repo):
  """It is up, so it must not keep showing the trade as running."""
  telegram = _Telegram()
  telegram.delete_outcomes = {"102": DeleteOutcome.REFUSED}
  dispatcher, _ = _dispatcher(repo, telegram=telegram, public="-200")
  cycle = await _open_cycle(repo, dispatcher)
  await dispatcher.clean_cycle(cycle.id, scope=ALL)

  await _event(repo, SignalActionEnum.TP2, 5)
  await dispatcher.dispatch(cycle.id)

  assert [(chat, message_id) for chat, message_id, _ in telegram.edited] == [
    ("-200", "102")
  ]
  assert telegram.replied == []
  assert len(telegram.sent) == 2
  assert _settled(repo)


async def test_a_message_that_could_not_be_deleted_is_not_replaced_once_gone(repo):
  class Gone(_Telegram):
    async def edit_message(self, chat, message_id, text):
      return EditOutcome.MISSING

  telegram = Gone()
  telegram.delete_outcomes = {"102": DeleteOutcome.REFUSED}
  dispatcher, _ = _dispatcher(repo, telegram=telegram, public="-200")
  cycle = await _open_cycle(repo, dispatcher)
  await dispatcher.clean_cycle(cycle.id, scope=ALL)

  await _event(repo, SignalActionEnum.TP2, 5)
  await dispatcher.dispatch(cycle.id)

  assert len(telegram.sent) == 2
  assert _settled(repo)


async def test_a_message_that_survived_a_clean_is_corrected_but_not_announced(repo):
  """Telegram would not delete it, so it stays — and stays truthful.

  The trade is cleaned from the stamp on whatever became of the message, so the
  body is edited to match the new event but nothing is posted about it: a reply
  notice is a new message, and a cleaned trade posts none.
  """
  telegram = _Telegram()
  telegram.delete_outcomes = {"101": DeleteOutcome.REFUSED}
  dispatcher, _ = _dispatcher(repo, telegram=telegram)
  cycle = await _open_cycle(repo, dispatcher)
  await dispatcher.clean_cycle(cycle.id, scope=ALL)

  await _event(repo, SignalActionEnum.TP2, 5)
  await dispatcher.dispatch(cycle.id)

  assert len(telegram.edited) == 1
  assert telegram.replied == []


async def test_a_new_trade_after_a_clean_is_broadcast_as_usual(repo):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _open_cycle(repo, dispatcher)
  await dispatcher.clean_cycle(cycle.id, scope=ALL)

  fresh = await repo.record_event(
    strategy="strat",
    signal_uxid="1111222233334444",
    symbol="XAGUSD",
    timeframe="15",
    action=SignalActionEnum.LONG,
    event=dict(_ENTRY),
  )
  fresh.expires_at = None
  await dispatcher.dispatch(fresh.id)

  assert len(telegram.sent) == 2
  assert repo.chats[fresh.id]["-100"].telegram_state is State.ON_TELEGRAM


async def test_silent_mode_does_not_hold_a_cleaned_trade_for_later(repo):
  """An expired chat of a reopened trade is normally owed a message."""
  dispatcher, _ = _dispatcher(repo, public="-200")
  cycle = await _closed_cycle(repo, dispatcher)
  cycle.expires_at = _past()
  await dispatcher.delete_expired_cycle(cycle.id)
  _reopen(repo, cycle)
  cycle.cleaned_at = _past()

  silenced, _ = _dispatcher(repo, settings_values={SILENT_SIGNAL: "1"}, public="-200")
  await silenced.dispatch(cycle.id)

  assert _settled(repo)


# ── A clean that is cut short ───────────────────────────────────────


async def _never(*_args, **_kwargs) -> bool:
  """A repository write that does not land."""
  return False


async def test_the_clean_is_recorded_before_the_very_first_delete(repo):
  """The stamp is what makes an interrupted clean safe.

  Telegram can carry a delete out and never answer, and the broker can stop
  between the answer and the row that records it. The cycle is stamped first,
  so neither leaves a trade that would be posted again.
  """
  stamps: list = []

  class _Watching(_Telegram):
    async def delete_message(self, chat, message_id):
      stamps.append(repo.by_id[cycle.id].cleaned_at)
      return await super().delete_message(chat, message_id)

  dispatcher, _ = _dispatcher(repo, telegram=_Watching())
  cycle = await _open_cycle(repo, dispatcher)

  await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert stamps and all(stamp is not None for stamp in stamps)


async def test_nothing_is_deleted_until_the_clean_could_be_recorded(repo, monkeypatch):
  telegram = _Telegram()
  dispatcher, _ = _dispatcher(repo, telegram=telegram)
  cycle = await _open_cycle(repo, dispatcher)
  monkeypatch.setattr(repo, "mark_cycle_cleaning", _never)

  deletion = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert telegram.deleted == []
  assert deletion.outcome is DeleteOutcome.FAILED


async def test_a_delete_the_row_never_heard_about_is_not_posted_again(
  repo, monkeypatch
):
  """Telegram deleted it; the write that records it failed.

  The row still names the message, so the next delivery edits it and Telegram
  answers MISSING. Before the cycle carried the clean itself, that was a fresh
  message in place of the one an operator had just taken down.
  """

  class _Gone(_Telegram):
    async def edit_message(self, chat, message_id, text):
      if (chat.chat_id, message_id) in self.deleted:
        return EditOutcome.MISSING
      return await super().edit_message(chat, message_id, text)

  telegram = _Gone()
  dispatcher, _ = _dispatcher(repo, telegram=telegram)
  cycle = await _open_cycle(repo, dispatcher)
  monkeypatch.setattr(repo, "mark_chat_deleted", _never)

  await dispatcher.clean_cycle(cycle.id, scope=ALL)
  assert telegram.deleted == [("-100", "101")]

  await _event(repo, SignalActionEnum.SL, 5)
  await dispatcher.dispatch(cycle.id)

  assert telegram.sent == [("-100", telegram.sent[0][1])]  # the first send, no more


async def test_a_run_stopped_halfway_resumes_where_it_left_off(repo):
  """Every message is recorded as it goes, not the whole chat at the end.

  A chat holding several notices used to start over on the next run and spend
  its next allowance re-deleting what was already gone.
  """
  telegram = _Telegram()
  telegram.delete_outcomes = {"802": DeleteOutcome.FAILED}
  dispatcher, _ = _dispatcher(repo, telegram=telegram)
  cycle = await _open_cycle(repo, dispatcher)
  row = repo.chats[cycle.id]["-100"]
  row.message_id, row.notice_message_ids = "800", ["801", "802", "803"]

  first = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert first.outcome is DeleteOutcome.FAILED
  assert first.deleted == 1
  assert telegram.deleted == [("-100", "801"), ("-100", "802")]
  # 801 is gone from the row; the message and the notices behind it are not.
  assert row.notice_message_ids == ["802", "803"]
  assert row.message_id == "800"

  telegram.delete_outcomes = {}
  second = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert second.outcome is DeleteOutcome.OK
  assert telegram.deleted[2:] == [
    ("-100", "802"),
    ("-100", "803"),
    ("-100", "800"),
  ]
  assert row.message_id is None
  assert row.telegram_state is State.CLEANED


async def test_a_clean_pauses_between_every_call_with_the_lock_free(repo, monkeypatch):
  """A burst of deletes is what opens the 429 window the live broadcast shares.

  The gap goes between calls rather than between chats, and outside the cycle's
  lock — the listener hands notifications over one at a time, so a lock held
  across a chat full of messages stops every other trade's broadcast too.
  """
  dispatcher, _ = _dispatcher(repo, public="-200")
  cycle = await _open_cycle(repo, dispatcher)
  repo.chats[cycle.id]["-100"].notice_message_ids = ["801"]
  pauses: list[tuple[float, bool]] = []

  async def fake_sleep(seconds):
    pauses.append((seconds, str(cycle.id) in dispatcher._locks))

  monkeypatch.setattr(bs.asyncio, "sleep", fake_sleep)

  await dispatcher.clean_cycle(cycle.id, scope=ALL, pause_seconds=1.0)

  # Two messages private (notice, body), one public.
  assert pauses == [(1.0, False)] * 3


async def test_a_message_deleted_by_hand_stops_being_counted(repo):
  """Telegram only ever says so by refusing an edit — and that is recorded.

  A row that went on naming a dead id would count as a message in the chat, and
  a later clean would report deleting one that was never there.
  """

  class _Gone(_Telegram):
    async def edit_message(self, chat, message_id, text):
      return EditOutcome.MISSING

    async def send_message(self, chat, text):
      await super().send_message(chat, text)
      return SendResult(SendOutcome.UNKNOWN, None)

  dispatcher, _ = _dispatcher(repo)
  cycle = await _open_cycle(repo, dispatcher)
  row = repo.chats[cycle.id]["-100"]
  assert row.telegram_state is State.ON_TELEGRAM

  await _event(repo, SignalActionEnum.TP1, 5)
  gone, _ = _dispatcher(repo, telegram=_Gone())
  await gone.dispatch(cycle.id)

  # The re-send went unanswered, so there is no id either way — but the chat
  # probably holds a message, which UNCONFIRMED is exactly what says.
  assert row.message_id is None
  assert row.telegram_state is State.UNCONFIRMED


async def test_a_message_deleted_by_hand_after_a_clean_is_recorded_as_gone(repo):
  """Past the deadline nothing is re-sent, so the row simply stops naming it."""

  class _Gone(_Telegram):
    async def edit_message(self, chat, message_id, text):
      return EditOutcome.MISSING

  dispatcher, _ = _dispatcher(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  cycle.expires_at = _past()
  row = repo.chats[cycle.id]["-100"]

  await _event(repo, SignalActionEnum.FLAT, 6)
  gone, _ = _dispatcher(repo, telegram=_Gone())
  await gone.dispatch(cycle.id)

  assert row.message_id is None
  assert row.telegram_state is State.GONE


# ── The run ─────────────────────────────────────────────────────────


class _Trades:
  """The repository as the run sees it: which trades there are to clean."""

  def __init__(self, count: int = 0):
    self.cycle_ids = [uuid.uuid4() for _ in range(count)]
    self.asked: list[tuple] = []
    self.error: Exception | None = None
    self.counts: dict = {}
    self.cutoffs: list = []
    self.limits: list = []

  async def list_cycle_ids_on_telegram(
    self, *, statuses, created_before=None, limit=None
  ):
    self.asked.append(tuple(statuses))
    self.cutoffs.append(created_before)
    self.limits.append(limit)
    if self.error is not None:
      raise self.error
    return list(self.cycle_ids) if limit is None else list(self.cycle_ids)[:limit]

  async def count_messages_on_telegram(self):
    return self.counts


class _Cleaner:
  """A dispatcher that answers each call with the next scripted deletion."""

  def __init__(self, *answers):
    self.answers = list(answers)
    self.calls: list[uuid.UUID] = []
    self.gate: asyncio.Event | None = None

  async def clean_cycle(self, cycle_id, *, scope, pause_seconds):
    self.calls.append(cycle_id)
    if self.gate is not None:
      await self.gate.wait()
    answer = self.answers.pop(0) if self.answers else CycleDeletion(DeleteOutcome.OK, 1)
    if isinstance(answer, Exception):
      raise answer
    return answer


class _Reports:
  def __init__(self):
    self.messages: list[str] = []

  async def send_message(self, text):
    self.messages.append(text)


def _service(trades=None, cleaner=None, reports=None, **options):
  options.setdefault("pause_seconds", 0.0)
  options.setdefault("retry_wait_seconds", 0.0)
  service = BroadcastCleanService(
    repository=trades if trades is not None else _Trades(),
    dispatcher=cleaner if cleaner is not None else _Cleaner(),
    notifier=reports if reports is not None else _Reports(),
    **options,
  )
  return service


async def _finished(service: BroadcastCleanService):
  await asyncio.wait_for(service._task, timeout=5)
  return service.latest_run


_FAILED = CycleDeletion(DeleteOutcome.FAILED)


async def test_a_run_takes_at_most_its_share_and_says_there_is_more():
  """A channel can hold years of trades; one run is not the place for all of it.

  The oldest go first, so the next run carries on where this one stopped, and
  ``capped`` is what stops "finished" from reading as "nothing left".
  """
  trades = _Trades(5)
  service = _service(trades, trades_per_run=3)

  started = await service.start_clean(ALL)
  run = await _finished(service)

  # One more than the cap is asked for: that is how the run knows there is more
  # without counting the whole table again.
  assert trades.limits == [4]
  assert (started.trades, started.capped) == (3, True)
  assert run.processed == 3
  assert run.state is BroadcastCleanRunStateEnum.FINISHED


async def test_a_run_of_no_trades_is_refused_rather_than_started():
  """Nothing is deleted and ``capped`` would say there is more: not a run.

  A negative one is worse — the database raises on it — so the limit is checked
  before anything is claimed.
  """
  trades = _Trades(5)
  service = _service(trades)

  for limit in (0, -1):
    with pytest.raises(ValueError):
      await service.start_clean(ALL, limit=limit)

  assert trades.limits == []
  assert service.latest_run is None


async def test_a_run_that_reaches_the_end_is_not_capped():
  trades = _Trades(2)
  service = _service(trades, trades_per_run=3)

  started = await service.start_clean(ALL)
  await _finished(service)

  assert (started.trades, started.capped) == (2, False)


async def test_a_request_can_ask_for_another_number_of_trades():
  trades = _Trades(5)
  service = _service(trades, trades_per_run=3)

  started = await service.start_clean(ALL, limit=1)
  await _finished(service)

  assert trades.limits == [2]
  assert (started.trades, started.capped) == (1, True)


async def test_the_report_says_when_the_cap_left_trades_behind():
  reports = _Reports()
  service = _service(_Trades(5), reports=reports, trades_per_run=3)

  await service.start_clean(ALL)
  await _finished(service)

  assert "run the clean again" in reports.messages[-1].lower()
  assert "oldest" in reports.messages[-1].lower()


async def test_a_run_only_takes_the_trades_that_were_already_there():
  """The cutoff an operator was shown reaches the listing.

  It is what keeps a confirmation answered minutes later from covering trades
  broadcast since — which for ``ALL`` means trades that were not even open when
  the question was asked.
  """
  trades = _Trades(2)
  service = _service(trades)
  cutoff = _now()

  await service.start_clean(ALL, created_before=cutoff)
  await _finished(service)

  assert trades.cutoffs == [cutoff]


async def test_a_run_cleans_every_listed_trade():
  trades, cleaner, reports = _Trades(3), _Cleaner(), _Reports()
  service = _service(trades, cleaner, reports)

  started = await service.start_clean(CLOSED)
  assert started.trades == 3
  run = await _finished(service)

  assert trades.asked == [(BroadcastStatusEnum.CLOSED,)]
  assert cleaner.calls == trades.cycle_ids
  assert run.state is BroadcastCleanRunStateEnum.FINISHED
  assert (run.processed, run.deleted, run.refused, run.failed) == (3, 3, 0, 0)
  assert run.finished_at is not None


async def test_the_management_chat_is_told_how_the_run_ended():
  reports = _Reports()
  service = _service(_Trades(2), reports=reports)

  await service.start_clean(ALL)
  await _finished(service)

  assert len(reports.messages) == 1
  report = reports.messages[0]
  assert "FINISHED" in report
  assert "<code>ALL</code>" in report
  assert "<b>2/2</b>" in report
  assert "Refused" not in report
  assert "Failed" not in report


async def test_a_run_with_nothing_to_delete_finishes_at_once():
  service = _service(_Trades(0))

  await service.start_clean(ALL)
  run = await _finished(service)

  assert run.state is BroadcastCleanRunStateEnum.FINISHED
  assert run.trades == 0


async def test_only_one_run_goes_at_a_time():
  cleaner = _Cleaner()
  cleaner.gate = asyncio.Event()
  service = _service(_Trades(1), cleaner)
  await service.start_clean(CLOSED)

  with pytest.raises(CleanInProgressError):
    await service.start_clean(ALL)

  cleaner.gate.set()
  await _finished(service)


async def test_a_request_arriving_while_the_trades_are_listed_is_refused():
  listing = asyncio.Event()

  class Slow(_Trades):
    async def list_cycle_ids_on_telegram(
      self, *, statuses, created_before=None, limit=None
    ):
      await listing.wait()
      return []

  service = _service(Slow())
  first = asyncio.create_task(service.start_clean(CLOSED))
  await asyncio.sleep(0)

  with pytest.raises(CleanInProgressError):
    await service.start_clean(CLOSED)

  listing.set()
  await first
  await _finished(service)


async def test_another_run_can_start_once_the_last_one_is_over():
  service = _service(_Trades(1))
  await service.start_clean(CLOSED)
  await _finished(service)

  second = await service.start_clean(ALL)
  run = await _finished(service)

  assert run is second
  assert run.scope is ALL


async def test_no_run_starts_while_telegram_is_off(monkeypatch):
  monkeypatch.setattr(clean_module.settings.telegram, "ENABLED", False)
  trades = _Trades(1)
  service = _service(trades)

  with pytest.raises(CleanUnavailableError, match="switched off"):
    await service.start_clean(ALL)

  assert trades.asked == []
  assert service.latest_run is None


async def test_no_run_starts_while_the_broker_shuts_down():
  service = _service(_Trades(1))
  await service.stop()

  with pytest.raises(CleanUnavailableError, match="shutting down"):
    await service.start_clean(ALL)


async def test_a_listing_that_fails_leaves_no_run_behind():
  trades = _Trades(1)
  trades.error = RuntimeError("db down")
  service = _service(trades)

  with pytest.raises(RuntimeError):
    await service.start_clean(ALL)

  assert service.latest_run is None
  trades.error = None
  await service.start_clean(ALL)
  assert (await _finished(service)).state is BroadcastCleanRunStateEnum.FINISHED


async def test_a_listing_that_fails_keeps_the_previous_run_on_show():
  trades = _Trades(1)
  service = _service(trades)
  await service.start_clean(CLOSED)
  previous = await _finished(service)

  trades.error = RuntimeError("db down")
  with pytest.raises(RuntimeError):
    await service.start_clean(ALL)

  assert service.latest_run is previous


async def test_a_trade_is_tried_again_after_a_rate_limit():
  cleaner = _Cleaner(
    CycleDeletion(DeleteOutcome.FAILED, deleted=2, retry_after=0.01),
    CycleDeletion(DeleteOutcome.OK, deleted=1),
  )
  trades = _Trades(1)
  service = _service(trades, cleaner)

  await service.start_clean(ALL)
  run = await _finished(service)

  assert cleaner.calls == trades.cycle_ids * 2
  assert (run.processed, run.deleted, run.failed) == (1, 3, 0)


async def test_the_wait_is_the_longer_of_the_rate_limit_and_the_retry_gap(monkeypatch):
  waits: list[float] = []
  cleaner = _Cleaner(
    CycleDeletion(DeleteOutcome.FAILED, retry_after=42.0),
    CycleDeletion(DeleteOutcome.FAILED, retry_after=1.0),
  )
  service = _service(_Trades(1), cleaner, retry_wait_seconds=5.0)

  async def no_wait(seconds):
    waits.append(seconds)
    return False

  monkeypatch.setattr(service, "_sleep", no_wait)

  await service.start_clean(ALL)
  await _finished(service)

  assert waits == [42.0, 5.0]


async def test_a_trade_that_keeps_failing_is_counted_and_the_run_moves_on():
  cleaner = _Cleaner(*[_FAILED] * clean_module.ATTEMPTS_PER_TRADE)
  trades, reports = _Trades(2), _Reports()
  service = _service(trades, cleaner, reports)

  await service.start_clean(ALL)
  run = await _finished(service)

  assert run.state is BroadcastCleanRunStateEnum.FINISHED
  assert (run.processed, run.failed, run.deleted) == (2, 1, 1)
  assert "Failed: <b>1</b>" in reports.messages[0]


async def test_the_run_gives_up_when_trade_after_trade_fails():
  limit = clean_module.MAX_FAILURES_IN_A_ROW
  cleaner = _Cleaner(*[_FAILED] * (clean_module.ATTEMPTS_PER_TRADE * limit))
  reports = _Reports()
  service = _service(_Trades(limit + 3), cleaner, reports)

  await service.start_clean(ALL)
  run = await _finished(service)

  assert run.state is BroadcastCleanRunStateEnum.FAILED
  assert (run.trades, run.processed, run.failed) == (limit + 3, limit, limit)
  assert "stopped early" in reports.messages[0]


async def test_a_success_in_between_resets_the_failure_streak():
  limit = clean_module.MAX_FAILURES_IN_A_ROW
  failing_trade = [_FAILED] * clean_module.ATTEMPTS_PER_TRADE
  cleaner = _Cleaner(
    *failing_trade * (limit - 1),
    CycleDeletion(DeleteOutcome.OK, 1),
    *failing_trade * (limit - 1),
  )
  service = _service(_Trades(2 * limit - 1), cleaner)

  await service.start_clean(ALL)
  run = await _finished(service)

  assert run.state is BroadcastCleanRunStateEnum.FINISHED
  assert run.failed == 2 * (limit - 1)


async def test_a_refusal_is_not_retried_and_is_reported():
  cleaner = _Cleaner(CycleDeletion(DeleteOutcome.REFUSED))
  trades, reports = _Trades(1), _Reports()
  service = _service(trades, cleaner, reports)

  await service.start_clean(ALL)
  run = await _finished(service)

  assert cleaner.calls == trades.cycle_ids
  assert (run.refused, run.failed) == (1, 0)
  assert "Delete messages" in reports.messages[0]


async def test_an_error_on_one_trade_does_not_end_the_run():
  cleaner = _Cleaner(RuntimeError("boom"))
  service = _service(_Trades(2), cleaner)

  await service.start_clean(ALL)
  run = await _finished(service)

  assert run.state is BroadcastCleanRunStateEnum.FINISHED
  assert (run.processed, run.failed, run.deleted) == (2, 1, 1)


async def test_a_report_that_cannot_be_sent_does_not_fail_the_run():
  class Mute:
    async def send_message(self, text):
      raise RuntimeError("telegram down")

  service = _service(_Trades(1), reports=Mute())

  await service.start_clean(ALL)

  assert (await _finished(service)).state is BroadcastCleanRunStateEnum.FINISHED


async def test_shutdown_ends_a_run_that_is_waiting_to_retry():
  cleaner = _Cleaner(CycleDeletion(DeleteOutcome.FAILED, retry_after=300.0))
  reports = _Reports()
  service = _service(_Trades(3), cleaner, reports)
  await service.start_clean(ALL)
  while not cleaner.calls:
    await asyncio.sleep(0)

  await asyncio.wait_for(service.stop(), timeout=2)

  run = service.latest_run
  assert run.state is BroadcastCleanRunStateEnum.STOPPED
  assert run.processed == 0
  assert reports.messages == []


async def test_shutdown_cancels_a_run_stuck_in_a_telegram_call():
  cleaner = _Cleaner()
  cleaner.gate = asyncio.Event()
  service = _service(_Trades(1), cleaner, stop_timeout_seconds=0.05)
  await service.start_clean(ALL)
  while not cleaner.calls:
    await asyncio.sleep(0)

  await asyncio.wait_for(service.stop(), timeout=2)

  assert service.latest_run.state is BroadcastCleanRunStateEnum.STOPPED


async def test_the_counts_add_up_per_scope():
  trades = _Trades()
  trades.counts = {
    BroadcastStatusEnum.RUNNING: TelegramMessageCount(2, 4, 1),
    BroadcastStatusEnum.TP1: TelegramMessageCount(1, 3, 0),
    BroadcastStatusEnum.CLOSED: TelegramMessageCount(10, 41, 2),
  }

  assert await _service(trades).counts() == {
    CLOSED: TelegramMessageCount(10, 41, 2),
    ALL: TelegramMessageCount(13, 48, 3),
  }


async def test_an_empty_channel_counts_as_zero_in_every_scope():
  assert await _service(_Trades()).counts() == {
    scope: TelegramMessageCount() for scope in BroadcastCleanScopeEnum
  }


async def test_a_run_over_the_real_dispatcher_deletes_only_its_scope(repo):
  dispatcher, telegram = _dispatcher(repo)
  await _closed_cycle(repo, dispatcher)
  running = await repo.record_event(
    strategy="strat",
    signal_uxid="1111222233334444",
    symbol="XAGUSD",
    timeframe="15",
    action=SignalActionEnum.LONG,
    event=dict(_ENTRY),
  )
  running.expires_at = None
  await dispatcher.dispatch(running.id)
  service = _service(repo, dispatcher)

  await service.start_clean(CLOSED)
  run = await _finished(service)

  assert (run.trades, run.deleted) == (1, 2)
  assert telegram.deleted == [("-100", "501"), ("-100", "101")]
  assert repo.chats[running.id]["-100"].telegram_state is State.ON_TELEGRAM
  assert (await service.counts())[ALL] == TelegramMessageCount(trades=1, messages=1)
