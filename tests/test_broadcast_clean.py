"""Cutting signal messages down to one line on an operator's request.

Three layers: the chat row's ``telegram_state`` as the repository writes it, what
the dispatcher collapses and stops posting, and the background run that walks
the trades (``broker/services/broadcast_clean_service.py``).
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
from broker.domain.broadcast_clean import is_cleaned, is_in_scope, statuses_in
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
from broker.services import broadcast_dispatcher as bs
from broker.services.broadcast_clean_service import (
  BroadcastCleanService,
  CleanInProgressError,
  CleanUnavailableError,
)
from broker.services.broadcast_collapse import CollapseOutcome, CycleCollapse
from broker.services.notification_service import (
  EditOutcome,
  SendOutcome,
  SendResult,
)
from tests.test_broadcast_expiry import (
  _ENTRY,
  _Telegram,
  _chat_row,
  _closed_cycle,
  _collapsing,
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

  It is stamped before the first edit, so it already holds while
  Telegram is being asked — which is the window a per-chat answer misses.
  """
  from types import SimpleNamespace

  assert not is_cleaned(SimpleNamespace(cleaned_at=None))
  assert is_cleaned(SimpleNamespace(cleaned_at=_past()))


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
  ("before", "collapsed_by", "expected"),
  [
    (State.ON_TELEGRAM, State.EXPIRED, State.EXPIRED),
    (State.ON_TELEGRAM, State.CLEANED, State.CLEANED),
    (State.EXPIRED, State.CLEANED, State.CLEANED),
    (State.CLEANED, State.EXPIRED, State.CLEANED),
  ],
)
async def test_a_collapse_records_who_asked_and_cleaned_is_final(
  monkeypatch, before, collapsed_by, expected
):
  row = _chat_row(telegram_state=before)
  _patch_session(monkeypatch, [[row]])

  assert await SqlAlchemyBroadcastMessageRepository().mark_chat_collapsed(
    row.broadcast_message_id,
    chat_id="-100",
    collapsed_at=_now(),
    state=collapsed_by,
    message="[CLOSED]Signal: AB",
    event_count=2,
    delivered_seq=3,
  )

  assert row.telegram_state is expected


# ── Repository: the clean run's queries ─────────────────────────────


async def test_the_listing_asks_for_cycles_in_scope_showing_in_full(monkeypatch):
  cycle_id = uuid.uuid4()
  session = _patch_session(monkeypatch, [[cycle_id]])

  found = await SqlAlchemyBroadcastMessageRepository().list_cycle_ids_to_collapse(
    statuses=statuses_in(ALL)
  )

  assert found == [cycle_id]
  compiled = session.statements[0].compile(dialect=postgresql.dialect())
  sql = str(compiled)
  assert "broadcast_messages.status IN " in sql
  assert "EXISTS (SELECT" in sql
  assert "broadcast_message_chats.message_id IS NOT NULL" in sql
  assert "broadcast_message_chats.telegram_state NOT IN " in sql
  assert "notice_message_ids" not in sql
  assert 'ORDER BY broadcast_messages."createdAt" ASC' in sql
  assert "expires_at <=" not in sql


async def test_the_listing_can_be_bounded_to_what_was_already_broadcast(monkeypatch):
  """The cutoff is what keeps a confirmation answered later from growing."""
  cycle_id = uuid.uuid4()
  session = _patch_session(monkeypatch, [[cycle_id]])

  found = await SqlAlchemyBroadcastMessageRepository().list_cycle_ids_to_collapse(
    statuses=statuses_in(ALL), created_before=_now()
  )

  assert found == [cycle_id]
  sql = str(session.statements[0].compile(dialect=postgresql.dialect()))
  assert 'broadcast_messages."createdAt" <= ' in sql


async def test_the_listing_takes_no_more_than_it_is_asked_for(monkeypatch):
  """The cap reaches the query, so neither it nor the id list grows unbounded."""
  session = _patch_session(monkeypatch, [[uuid.uuid4()]])

  await SqlAlchemyBroadcastMessageRepository().list_cycle_ids_to_collapse(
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

  counts = await SqlAlchemyBroadcastMessageRepository().count_full_messages()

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
  assert "broadcast_message_chats.telegram_state NOT IN " in sql
  assert "broadcast_message_chats.telegram_state = " in sql
  assert "notice_message_ids" not in sql
  assert "GROUP BY broadcast_messages.status" in sql
  # Both halves are public: the unconfirmed sends an operator is warned about
  # are the ones a clean cannot reach, and a private message is not one.
  assert sql.count("broadcast_message_chats.audience = ") == 5


async def test_a_database_error_while_counting_is_raised(monkeypatch):
  """Zeros would read as an empty channel."""

  @contextlib.asynccontextmanager
  async def broken():
    raise RuntimeError("db down")
    yield

  monkeypatch.setattr(repositories.broadcast_message._session, "get_session", broken)

  with pytest.raises(RuntimeError):
    await SqlAlchemyBroadcastMessageRepository().count_full_messages()


# ── Dispatcher: what a clean collapses ──────────────────────────────

_LINE = "[CLOSED]Signal: 9F2C4B7E18A3D605"


async def test_cleaning_a_running_trade_collapses_its_message(repo):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _open_cycle(repo, dispatcher)
  telegram.edited.clear()

  collapse = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert collapse == CycleCollapse(CollapseOutcome.OK, collapsed=1)
  assert telegram.edited == [("-100", "101", _LINE)]
  chat = repo.chats[cycle.id]["-100"]
  assert chat.message_id == "101"
  assert chat.message == _LINE
  assert chat.telegram_state is State.CLEANED


async def test_the_reply_notices_are_left_where_they_are(repo):
  """Telegram would refuse to delete them, and they carry no levels."""
  dispatcher, telegram = _collapsing(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  telegram.edited.clear()

  collapse = await dispatcher.clean_cycle(cycle.id, scope=CLOSED)

  assert collapse == CycleCollapse(CollapseOutcome.OK, collapsed=1)
  assert telegram.edited == [("-100", "101", _LINE)]
  assert repo.chats[cycle.id]["-100"].notice_message_ids == ["501"]


async def test_a_trade_closed_before_expiry_existed_is_cleaned(repo):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  cycle.expires_at = None
  telegram.edited.clear()

  await dispatcher.clean_cycle(cycle.id, scope=CLOSED)

  assert telegram.edited == [("-100", "101", _LINE)]


@pytest.mark.parametrize("deadline", [_past, _future], ids=["overdue", "not-due-yet"])
async def test_the_deadline_of_a_closed_trade_does_not_matter(repo, deadline):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  cycle.expires_at = deadline()

  await dispatcher.clean_cycle(cycle.id, scope=CLOSED)

  assert repo.chats[cycle.id]["-100"].telegram_state is State.CLEANED


async def test_a_running_trade_is_left_alone_by_the_closed_scope(repo):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _open_cycle(repo, dispatcher)
  telegram.edited.clear()

  collapse = await dispatcher.clean_cycle(cycle.id, scope=CLOSED)

  assert collapse == CycleCollapse(CollapseOutcome.OK)
  assert telegram.edited == []
  assert repo.chats[cycle.id]["-100"].telegram_state is State.ON_TELEGRAM


async def test_a_trade_at_tp1_is_taken_by_the_all_scope(repo):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _open_cycle(repo, dispatcher)
  cycle.status = BroadcastStatusEnum.TP1
  telegram.edited.clear()

  await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert telegram.edited == [("-100", "101", _LINE)]


async def test_a_trade_at_tp1_is_left_alone_by_the_closed_scope(repo):
  """A partial take-profit leaves the rest of the position live."""
  dispatcher, telegram = _collapsing(repo)
  cycle = await _open_cycle(repo, dispatcher)
  cycle.status = BroadcastStatusEnum.TP1
  telegram.edited.clear()

  await dispatcher.clean_cycle(cycle.id, scope=CLOSED)

  assert telegram.edited == []
  assert repo.chats[cycle.id]["-100"].telegram_state is State.ON_TELEGRAM


async def test_the_all_scope_takes_running_and_closed_trades(repo):
  dispatcher, telegram = _collapsing(repo)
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
  telegram.edited.clear()

  await dispatcher.clean_cycle(closed.id, scope=ALL)
  await dispatcher.clean_cycle(running.id, scope=ALL)

  assert [message_id for _, message_id, _ in telegram.edited] == ["101", "102"]


async def test_every_public_chat_of_the_trade_is_cleaned(repo):
  dispatcher, telegram = _collapsing(repo, public="-100,-200")
  cycle = await _open_cycle(repo, dispatcher)
  telegram.edited.clear()

  collapse = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert collapse.collapsed == 2
  assert [chat for chat, _, _ in telegram.edited] == ["-100", "-200"]


async def test_a_clean_leaves_the_private_chat_whole(repo):
  """A clean clears the channel, not the operator's own record of the trade.

  The private message is what ``/admin_signal`` links back into and ``/signal``
  re-renders from, and an edit cannot be undone — so the request reaches the
  public chats only, and the trade's own ``cleaned_at`` stamp is what keeps it
  from being posted about again.
  """
  dispatcher, telegram = _dispatcher(repo, public="-200")
  cycle = await _open_cycle(repo, dispatcher)
  telegram.edited.clear()

  collapse = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert collapse == CycleCollapse(CollapseOutcome.OK, collapsed=1)
  assert [chat for chat, _, _ in telegram.edited] == ["-200"]
  private = repo.chats[cycle.id]["-100"]
  assert private.telegram_state is State.ON_TELEGRAM
  assert private.collapsed_at is None
  assert "XAGUSD" in private.message
  assert is_cleaned(cycle)


async def test_the_trades_next_event_leaves_the_cleaned_private_chat_whole(repo):
  """The operator's copy survives the trade's next event, not just the clean.

  The clean itself reaches the public chats only, but every delivery after it
  renders the cycle collapsed — and one line rendered for both audiences would
  edit the private message down to it on the trade's very next event, undoing
  by the back door what the clean deliberately left alone.
  """
  dispatcher, telegram = _dispatcher(repo, public="-200")
  cycle = await _open_cycle(repo, dispatcher)
  await dispatcher.clean_cycle(cycle.id, scope=ALL)
  telegram.edited.clear()
  telegram.replied.clear()

  closed = await _event(repo, SignalActionEnum.TP2, 5, price=44.233)
  closed.expires_at = _future()
  await dispatcher.dispatch(closed.id)

  # Only the private chat is edited: the public one is down to its line and the
  # trade is cleaned, so there is nothing left to deliver there.
  assert [chat for chat, _, _ in telegram.edited] == ["-100"]
  private = repo.chats[cycle.id]["-100"]
  assert "XAGUSD" in private.message
  assert "TP2" in private.message
  assert private.collapsed_at is None
  assert private.telegram_state is State.ON_TELEGRAM
  assert repo.chats[cycle.id]["-200"].message == "[CLOSED]Signal: 9F2C4B7E18A3D605"
  # Cleaned means nothing more is posted about the trade, in either chat.
  assert telegram.replied == []


async def test_a_trade_with_only_private_messages_is_not_listed_for_a_clean(repo):
  """Nothing there to collapse, so an operator is not offered it."""
  dispatcher, _ = _dispatcher(repo)
  cycle = await _open_cycle(repo, dispatcher)

  assert await repo.list_cycle_ids_to_collapse(statuses=statuses_in(ALL)) == []
  assert await repo.count_full_messages() == {}
  assert repo.chats[cycle.id]["-100"].message_id == "101"


async def test_a_missing_message_is_retired_without_counting_an_edit(repo):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _open_cycle(repo, dispatcher)
  telegram.edit_outcomes = {"101": EditOutcome.MISSING}

  collapse = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert collapse == CycleCollapse(CollapseOutcome.OK, collapsed=0)
  chat = repo.chats[cycle.id]["-100"]
  assert chat.message_id is None
  assert chat.telegram_state is State.GONE
  # The operator's decision still holds for the trade as a whole.
  assert is_cleaned(cycle)


async def test_a_missing_message_is_retried_if_its_id_could_not_be_cleared(
  repo, monkeypatch
):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _open_cycle(repo, dispatcher)
  telegram.edit_outcomes = {"101": EditOutcome.MISSING}
  with monkeypatch.context() as failed_write:
    failed_write.setattr(repo, "mark_chat_message_gone", _never)
    result = await dispatcher.clean_cycle(cycle.id, scope=ALL)
    assert result == CycleCollapse(CollapseOutcome.FAILED)
    assert repo.chats[cycle.id]["-100"].message_id == "101"

  assert await dispatcher.clean_cycle(cycle.id, scope=ALL) == CycleCollapse(
    CollapseOutcome.OK, collapsed=0
  )
  assert repo.chats[cycle.id]["-100"].telegram_state is State.GONE


async def test_a_message_that_could_not_be_edited_stays_recorded_as_posted(repo):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _open_cycle(repo, dispatcher)
  telegram.edit_outcomes = {"101": EditOutcome.FAILED}

  collapse = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert collapse == CycleCollapse(CollapseOutcome.FAILED)
  chat = repo.chats[cycle.id]["-100"]
  assert chat.message_id == "101"
  assert chat.telegram_state is State.ON_TELEGRAM
  # Still listed, so the next run picks it up again.
  assert await repo.list_cycle_ids_to_collapse(statuses=statuses_in(ALL)) == [cycle.id]


async def test_a_rate_limited_edit_says_how_long_to_wait(repo):
  class Limited(_Telegram):
    def cooldown_remaining(self, chat):
      return 7.0

  telegram = Limited(edit_outcomes={"101": EditOutcome.FAILED})
  dispatcher, _ = _collapsing(repo, telegram=telegram)
  cycle = await _open_cycle(repo, dispatcher)

  collapse = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert collapse == CycleCollapse(CollapseOutcome.FAILED, retry_after=7.0)
  assert repo.chats[cycle.id]["-100"].telegram_state is State.ON_TELEGRAM


async def test_a_trade_that_closes_between_two_chats_is_cleaned_in_both(repo):
  """One cleaned chat has silenced it already, so the other must not stay."""

  class ClosesMidway(_Telegram):
    async def edit_message(self, chat, message_id, text):
      for cycle in repo.by_id.values():
        cycle.status = BroadcastStatusEnum.CLOSED
      return await super().edit_message(chat, message_id, text)

  dispatcher, telegram = _collapsing(repo, telegram=ClosesMidway(), public="-100,-200")
  cycle = await _open_cycle(repo, dispatcher)
  telegram.edited.clear()

  await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert [chat for chat, _, _ in telegram.edited] == ["-100", "-200"]


async def test_an_unreadable_trade_is_worth_another_try(repo):
  dispatcher, _ = _collapsing(repo)

  collapse = await dispatcher.clean_cycle(uuid.uuid4(), scope=ALL)

  assert collapse.outcome is CollapseOutcome.FAILED


async def test_the_expiry_job_records_its_own_collapses_as_expired(repo):
  dispatcher, _ = _collapsing(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  cycle.expires_at = _past()

  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.OK

  assert repo.chats[cycle.id]["-100"].telegram_state is State.EXPIRED


async def test_the_nightly_job_does_not_take_a_cleaned_trade_back(repo):
  """It would otherwise make a trade an operator cleaned postable again."""
  telegram = _Telegram()
  dispatcher, _ = _collapsing(repo, telegram=telegram)
  cycle = await _closed_cycle(repo, dispatcher)
  await dispatcher.clean_cycle(cycle.id, scope=CLOSED)

  cycle.expires_at = _past()
  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.OK

  assert repo.chats[cycle.id]["-100"].telegram_state is State.CLEANED


# ── Dispatcher: what a cleaned trade no longer gets ─────────────────


@pytest.mark.parametrize(
  "action", [SignalActionEnum.TP1, SignalActionEnum.TP2, SignalActionEnum.SL]
)
async def test_a_cleaned_trade_stays_silent_on_its_next_event(repo, action):
  """Its message is down to its line and stays there, event after event.

  Nothing is even edited: the line is what a cleaned cycle renders as, so a
  chat that already holds it is skipped. Editing it again would cost a Telegram
  call per event and record the chat as showing the trade in full once more.
  """
  dispatcher, telegram = _collapsing(repo)
  cycle = await _open_cycle(repo, dispatcher)
  await dispatcher.clean_cycle(cycle.id, scope=ALL)
  telegram.edited.clear()

  await _event(repo, action, 5)
  await dispatcher.dispatch(cycle.id)

  assert len(telegram.sent) == 1
  assert telegram.edited == []
  assert telegram.replied == []
  assert _settled(repo)
  chat = repo.chats[cycle.id]["-100"]
  assert chat.telegram_state is State.CLEANED
  assert chat.message == _LINE


async def test_a_cleaned_trade_stays_silent_when_a_late_holder_reopens_it(repo):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  await dispatcher.clean_cycle(cycle.id, scope=CLOSED)
  telegram.edited.clear()

  _reopen(repo, cycle)
  await dispatcher.dispatch(cycle.id)

  assert len(telegram.sent) == 1
  assert telegram.edited == []
  assert _settled(repo)


async def test_a_chat_added_after_the_clean_is_not_told_about_the_trade(repo):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _open_cycle(repo, dispatcher)
  await dispatcher.clean_cycle(cycle.id, scope=ALL)
  dispatcher, telegram = _collapsing(repo, telegram=telegram, public="-100,-200")

  await _event(repo, SignalActionEnum.TP2, 5)
  await dispatcher.dispatch(cycle.id)

  assert [chat for chat, _ in telegram.sent] == ["-100"]
  assert "-200" not in repo.chats[cycle.id]


async def test_a_message_that_could_not_be_collapsed_is_cut_down_by_the_next_event(
  repo,
):
  """It is up, so it must not keep showing the trade as running.

  The delivery renders the cleaned cycle as its line, so the chat the clean run
  could not reach is cut down here instead — silently, because a reply notice is
  a new message and a cleaned trade posts none. The delivery also retires it
  from the next clean run.
  """
  telegram = _Telegram(edit_outcomes={"102": EditOutcome.FAILED})
  dispatcher, _ = _collapsing(repo, telegram=telegram, public="-100,-200")
  cycle = await _open_cycle(repo, dispatcher)
  await dispatcher.clean_cycle(cycle.id, scope=ALL)
  telegram.edit_outcomes = {}
  telegram.edited.clear()

  await _event(repo, SignalActionEnum.TP2, 5)
  await dispatcher.dispatch(cycle.id)

  assert telegram.edited == [("-200", "102", _LINE)]
  assert repo.chats[cycle.id]["-200"].telegram_state is State.CLEANED
  assert await repo.count_full_messages() == {}
  assert telegram.replied == []
  assert len(telegram.sent) == 2
  assert _settled(repo)


async def test_a_message_gone_after_a_clean_is_not_replaced(repo):
  """A cleaned trade gets no new message, whatever became of the old one."""
  telegram = _Telegram(edit_outcomes={"102": EditOutcome.FAILED})
  dispatcher, _ = _collapsing(repo, telegram=telegram, public="-100,-200")
  cycle = await _open_cycle(repo, dispatcher)
  await dispatcher.clean_cycle(cycle.id, scope=ALL)
  telegram.edit_outcomes = {"102": EditOutcome.MISSING}

  await _event(repo, SignalActionEnum.TP2, 5)
  await dispatcher.dispatch(cycle.id)

  assert len(telegram.sent) == 2
  assert repo.chats[cycle.id]["-200"].message_id is None
  assert _settled(repo)


async def test_a_new_trade_after_a_clean_is_broadcast_as_usual(repo):
  dispatcher, telegram = _collapsing(repo)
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
  dispatcher, _ = _collapsing(repo, public="-100,-200")
  cycle = await _closed_cycle(repo, dispatcher)
  cycle.expires_at = _past()
  await dispatcher.collapse_expired_cycle(cycle.id)
  _reopen(repo, cycle)
  cycle.cleaned_at = _past()

  silenced, _ = _collapsing(
    repo, settings_values={SILENT_SIGNAL: "1"}, public="-100,-200"
  )
  await silenced.dispatch(cycle.id)

  assert _settled(repo)


# ── A clean that is cut short ───────────────────────────────────────


async def _never(*_args, **_kwargs) -> bool:
  """A repository write that does not land."""
  return False


async def test_the_clean_is_recorded_before_the_very_first_edit(repo):
  """The stamp is what makes an interrupted clean safe.

  Telegram can carry an edit out and never answer, and the broker can stop
  between the answer and the row that records it. The cycle is stamped first,
  so neither leaves a trade whose full body goes back up.
  """
  stamps: list = []

  class _Watching(_Telegram):
    async def edit_message(self, chat, message_id, text):
      stamps.append(repo.by_id[cycle.id].cleaned_at)
      return await super().edit_message(chat, message_id, text)

  dispatcher, _ = _collapsing(repo, telegram=_Watching())
  cycle = await _open_cycle(repo, dispatcher)

  await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert stamps and all(stamp is not None for stamp in stamps)


async def test_nothing_is_collapsed_until_the_clean_could_be_recorded(
  repo, monkeypatch
):
  telegram = _Telegram()
  dispatcher, _ = _collapsing(repo, telegram=telegram)
  cycle = await _open_cycle(repo, dispatcher)
  monkeypatch.setattr(repo, "mark_cycle_cleaning", _never)

  collapse = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert telegram.edited == []
  assert collapse.outcome is CollapseOutcome.FAILED


async def test_a_collapse_the_row_never_heard_about_is_not_posted_again(
  repo, monkeypatch
):
  """Telegram cut the message down; the write that records it failed.

  The row goes on calling the message full, so the next pass edits it again —
  which Telegram answers with "message is not modified" — rather than putting a
  fresh copy of the trade in the chat.
  """
  telegram = _Telegram()
  dispatcher, _ = _collapsing(repo, telegram=telegram)
  cycle = await _open_cycle(repo, dispatcher)
  monkeypatch.setattr(repo, "mark_chat_collapsed", _never)

  collapse = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert collapse == CycleCollapse(CollapseOutcome.FAILED)
  assert telegram.edited == [("-100", "101", _LINE)]
  assert len(telegram.sent) == 1
  # The trade carries the operator's decision all the same.
  assert is_cleaned(cycle)
  assert repo.chats[cycle.id]["-100"].message_id == "101"


async def test_a_run_stopped_halfway_resumes_where_it_left_off(repo):
  """Every chat is recorded as it goes, not the whole cycle at the end.

  A run a rate limit cut short used to start the cycle over and spend its next
  allowance on messages that were already down to their line.
  """
  telegram = _Telegram(edit_outcomes={"102": EditOutcome.FAILED})
  dispatcher, _ = _collapsing(repo, telegram=telegram, public="-100,-200")
  cycle = await _open_cycle(repo, dispatcher)
  telegram.edited.clear()

  first = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert first == CycleCollapse(CollapseOutcome.FAILED, collapsed=1)
  assert [message_id for _, message_id, _ in telegram.edited] == ["101", "102"]
  assert repo.chats[cycle.id]["-100"].telegram_state is State.CLEANED
  assert repo.chats[cycle.id]["-200"].telegram_state is State.ON_TELEGRAM

  telegram.edit_outcomes = {}
  second = await dispatcher.clean_cycle(cycle.id, scope=ALL)

  assert second == CycleCollapse(CollapseOutcome.OK, collapsed=1)
  # Only the chat still showing the trade in full is asked again.
  assert [message_id for _, message_id, _ in telegram.edited[2:]] == ["102"]
  assert repo.chats[cycle.id]["-200"].telegram_state is State.CLEANED


async def test_a_clean_pauses_between_every_call_with_the_lock_free(repo, monkeypatch):
  """A burst of edits is what opens the 429 window the live broadcast shares.

  The gap goes between calls rather than between chats, and outside the cycle's
  lock — the listener hands notifications over one at a time, so a lock held
  across every chat of a trade stops every other trade's broadcast too.
  """
  dispatcher, _ = _collapsing(repo, public="-100,-200")
  cycle = await _open_cycle(repo, dispatcher)
  pauses: list[tuple[float, bool]] = []

  async def fake_sleep(seconds):
    pauses.append((seconds, str(cycle.id) in dispatcher._locks))

  monkeypatch.setattr(bs.asyncio, "sleep", fake_sleep)

  await dispatcher.clean_cycle(cycle.id, scope=ALL, pause_seconds=1.0)

  # One message per audience: the private body and the public one.
  assert pauses == [(1.0, False)] * 2


async def test_a_message_deleted_by_hand_stops_being_counted(repo):
  """Telegram only ever says so by refusing an edit — and that is recorded.

  A row that went on naming a dead id would count as a message in the chat, and
  a later clean would report cutting down one that was never there.
  """

  class _Gone(_Telegram):
    async def edit_message(self, chat, message_id, text):
      return EditOutcome.MISSING

    async def send_message(self, chat, text):
      await super().send_message(chat, text)
      return SendResult(SendOutcome.UNKNOWN, None)

  dispatcher, _ = _collapsing(repo)
  cycle = await _open_cycle(repo, dispatcher)
  row = repo.chats[cycle.id]["-100"]
  assert row.telegram_state is State.ON_TELEGRAM

  await _event(repo, SignalActionEnum.TP1, 5)
  gone, _ = _collapsing(repo, telegram=_Gone())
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

  dispatcher, _ = _collapsing(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  cycle.expires_at = _past()
  row = repo.chats[cycle.id]["-100"]

  await _event(repo, SignalActionEnum.FLAT, 6)
  gone, _ = _collapsing(repo, telegram=_Gone())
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

  async def list_cycle_ids_to_collapse(
    self, *, statuses, created_before=None, limit=None
  ):
    self.asked.append(tuple(statuses))
    self.cutoffs.append(created_before)
    self.limits.append(limit)
    if self.error is not None:
      raise self.error
    return list(self.cycle_ids) if limit is None else list(self.cycle_ids)[:limit]

  async def count_full_messages(self):
    return self.counts


class _Cleaner:
  """A dispatcher that answers each call with the next scripted collapse."""

  def __init__(self, *answers):
    self.answers = list(answers)
    self.calls: list[uuid.UUID] = []
    self.gate: asyncio.Event | None = None

  async def clean_cycle(self, cycle_id, *, scope, pause_seconds):
    self.calls.append(cycle_id)
    if self.gate is not None:
      await self.gate.wait()
    answer = (
      self.answers.pop(0) if self.answers else CycleCollapse(CollapseOutcome.OK, 1)
    )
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


_FAILED = CycleCollapse(CollapseOutcome.FAILED)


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
  """Nothing is collapsed and ``capped`` would say there is more: not a run.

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
  assert (run.processed, run.collapsed, run.failed) == (3, 3, 0)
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
  assert "Collapsed: <b>2</b>" in report
  assert "Failed" not in report


async def test_a_run_with_nothing_to_collapse_finishes_at_once():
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
    async def list_cycle_ids_to_collapse(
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
    CycleCollapse(CollapseOutcome.FAILED, collapsed=2, retry_after=0.01),
    CycleCollapse(CollapseOutcome.OK, collapsed=1),
  )
  trades = _Trades(1)
  service = _service(trades, cleaner)

  await service.start_clean(ALL)
  run = await _finished(service)

  assert cleaner.calls == trades.cycle_ids * 2
  assert (run.processed, run.collapsed, run.failed) == (1, 3, 0)


async def test_the_wait_is_the_longer_of_the_rate_limit_and_the_retry_gap(monkeypatch):
  waits: list[float] = []
  cleaner = _Cleaner(
    CycleCollapse(CollapseOutcome.FAILED, retry_after=42.0),
    CycleCollapse(CollapseOutcome.FAILED, retry_after=1.0),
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
  assert (run.processed, run.failed, run.collapsed) == (2, 1, 1)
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
    CycleCollapse(CollapseOutcome.OK, 1),
    *failing_trade * (limit - 1),
  )
  service = _service(_Trades(2 * limit - 1), cleaner)

  await service.start_clean(ALL)
  run = await _finished(service)

  assert run.state is BroadcastCleanRunStateEnum.FINISHED
  assert run.failed == 2 * (limit - 1)


async def test_an_error_on_one_trade_does_not_end_the_run():
  cleaner = _Cleaner(RuntimeError("boom"))
  service = _service(_Trades(2), cleaner)

  await service.start_clean(ALL)
  run = await _finished(service)

  assert run.state is BroadcastCleanRunStateEnum.FINISHED
  assert (run.processed, run.failed, run.collapsed) == (2, 1, 1)


async def test_a_report_that_cannot_be_sent_does_not_fail_the_run():
  class Mute:
    async def send_message(self, text):
      raise RuntimeError("telegram down")

  service = _service(_Trades(1), reports=Mute())

  await service.start_clean(ALL)

  assert (await _finished(service)).state is BroadcastCleanRunStateEnum.FINISHED


async def test_shutdown_ends_a_run_that_is_waiting_to_retry():
  cleaner = _Cleaner(CycleCollapse(CollapseOutcome.FAILED, retry_after=300.0))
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


async def test_a_run_over_the_real_dispatcher_collapses_only_its_scope(repo):
  dispatcher, telegram = _collapsing(repo)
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
  telegram.edited.clear()
  service = _service(repo, dispatcher)

  await service.start_clean(CLOSED)
  run = await _finished(service)

  assert (run.trades, run.collapsed) == (1, 1)
  assert telegram.edited == [("-100", "101", _LINE)]
  assert repo.chats[running.id]["-100"].telegram_state is State.ON_TELEGRAM
  assert (await service.counts())[ALL] == TelegramMessageCount(trades=1, messages=1)


async def test_the_end_of_a_run_is_announced_to_the_notice_job():
  calls = []
  service = _service(on_cleaned=lambda: calls.append("cleaned"))
  await service.start()
  await service.start_clean(CLOSED)
  await service._task

  assert calls == ["cleaned"]
