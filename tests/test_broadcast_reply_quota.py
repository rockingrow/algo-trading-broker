"""The reader-lookup allowance and its escalating mute.

``_decide`` is pure on a row, so the rules are tested against a plain model
instance with no database in the way — which is the point of keeping them
separable from the locked read that loads it.
"""

from __future__ import annotations

import contextlib
from datetime import datetime, timedelta, timezone

from sqlalchemy.sql.dml import Insert

from broker.constants import (
  BROADCAST_REPLY_ALLOWANCE,
  BROADCAST_REPLY_ALLOWANCE_WINDOW_SECONDS,
  BROADCAST_REPLY_MUTE_SECONDS,
  BROADCAST_REPLY_STRIKE_DECAY_SECONDS,
)
from broker.db.models import BroadcastReplyMute
from broker.db.repository import broadcast_reply as broadcast_reply_repository
from broker.db.repository.broadcast_reply import SqlAlchemyBroadcastReplyRepository
from broker.domain.broadcast_reply import mute_seconds

NOW = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)


def _row(**kwargs) -> BroadcastReplyMute:
  row = BroadcastReplyMute(
    broadcast_chat_id="-1001111",
    telegram_user_id=42,
    request_count=0,
    strikes=0,
    warned=False,
  )
  for key, value in kwargs.items():
    setattr(row, key, value)
  return row


def _decide(row, now=NOW):
  return SqlAlchemyBroadcastReplyRepository()._decide(row, now)


# ── The escalation ladder ───────────────────────────────────────────


def test_each_strike_earns_the_next_level():
  assert mute_seconds(1) == BROADCAST_REPLY_MUTE_SECONDS[0]
  assert mute_seconds(2) == BROADCAST_REPLY_MUTE_SECONDS[1]
  assert mute_seconds(3) == BROADCAST_REPLY_MUTE_SECONDS[2]


def test_the_last_level_repeats_rather_than_growing():
  # Past a day there is nothing longer worth escalating to.
  assert mute_seconds(9) == BROADCAST_REPLY_MUTE_SECONDS[-1]


def test_the_three_levels_are_a_minute_an_hour_and_a_day():
  assert BROADCAST_REPLY_MUTE_SECONDS == (60, 3600, 86400)


# ── The allowance ───────────────────────────────────────────────────


def test_a_question_inside_the_allowance_is_served():
  row = _row()
  assert _decide(row).allowed is True
  assert row.request_count == 1


def test_the_whole_allowance_is_served():
  row = _row()
  for _ in range(BROADCAST_REPLY_ALLOWANCE):
    assert _decide(row).allowed is True


def test_the_question_that_goes_over_is_itself_refused():
  # Otherwise the limit is a warning, not a limit.
  row = _row()
  for _ in range(BROADCAST_REPLY_ALLOWANCE):
    _decide(row)
  quota = _decide(row)
  assert quota.allowed is False
  assert quota.just_muted is True
  assert quota.level == 1
  assert row.muted_until == NOW + timedelta(seconds=BROADCAST_REPLY_MUTE_SECONDS[0])


def test_the_window_reopens_once_it_has_run_out():
  row = _row(
    request_count=BROADCAST_REPLY_ALLOWANCE,
    window_started_at=NOW
    - timedelta(seconds=BROADCAST_REPLY_ALLOWANCE_WINDOW_SECONDS + 1),
  )
  assert _decide(row).allowed is True
  assert row.request_count == 1


# ── While muted ─────────────────────────────────────────────────────


def test_a_mute_in_force_refuses_without_counting_anything():
  # Hammering the bot through a mute must achieve nothing: no further strike,
  # no longer mute.
  until = NOW + timedelta(minutes=5)
  row = _row(strikes=1, muted_until=until, warned=True, request_count=3)
  quota = _decide(row)
  assert quota.allowed is False
  assert row.strikes == 1
  assert row.muted_until == until
  assert row.request_count == 3


def test_the_asker_is_told_once_per_mute():
  # Repeating it on every mention would hand a spammer a bot that keeps posting.
  row = _row(strikes=1, muted_until=NOW + timedelta(minutes=5), warned=False)
  assert _decide(row).notify is True
  assert _decide(row).notify is False


def test_a_mute_that_has_run_out_keeps_its_strike():
  # Waiting out the clock is not evidence of anything, so the next offence
  # escalates rather than starting over.
  row = _row(strikes=1, muted_until=NOW - timedelta(seconds=1), last_request_at=NOW)
  assert _decide(row).allowed is True
  assert row.strikes == 1
  assert row.muted_until is None

  for _ in range(BROADCAST_REPLY_ALLOWANCE):
    _decide(row)
  quota = _decide(row)
  assert quota.level == 2
  assert row.muted_until == NOW + timedelta(seconds=BROADCAST_REPLY_MUTE_SECONDS[1])


def test_strikes_decay_a_day_after_the_last_offence():
  row = _row(
    strikes=2,
    last_strike_at=NOW - timedelta(seconds=BROADCAST_REPLY_STRIKE_DECAY_SECONDS + 1),
  )
  _decide(row)
  assert row.strikes == 0


def test_strikes_survive_a_short_quiet_spell():
  row = _row(strikes=2, last_strike_at=NOW - timedelta(seconds=60))
  _decide(row)
  assert row.strikes == 2


def test_ordinary_use_does_not_hold_a_strike_alive():
  """The decay measures the last *offence*, not the last question.

  Measuring from ``last_request_at`` meant a reader who asked once a day never
  decayed — that column is bumped by every question — so a slip in January was
  still worth a day's mute in December.
  """
  row = _row(
    strikes=2,
    last_strike_at=NOW - timedelta(seconds=BROADCAST_REPLY_STRIKE_DECAY_SECONDS + 1),
    # Asked a question a minute ago, as an ordinary reader would have.
    last_request_at=NOW - timedelta(seconds=60),
  )
  _decide(row)
  assert row.strikes == 0


def test_a_strike_records_when_it_happened():
  row = _row(request_count=BROADCAST_REPLY_ALLOWANCE, window_started_at=NOW)
  quota = _decide(row)
  assert not quota.allowed
  assert row.last_strike_at == NOW


async def test_lifting_a_mute_clears_the_decay_clock_too(monkeypatch):
  # The strikes are forgiven, so the clock they would have decayed from has
  # nothing left to measure — and a leftover value would be read as "their last
  # offence was long ago" the next time anything looks.
  row = _row(strikes=3, last_strike_at=NOW, muted_until=NOW + timedelta(days=1))
  session = _RecordingSession([row])
  _patch_session(monkeypatch, session)

  assert await SqlAlchemyBroadcastReplyRepository().unmute(
    broadcast_chat_id="-1001111", telegram_user_id=42
  )
  assert row.muted_until is None
  assert row.strikes == 0
  assert row.last_strike_at is None


async def test_lifting_a_mute_nobody_has_is_false(monkeypatch):
  session = _RecordingSession([None])
  _patch_session(monkeypatch, session)

  assert not await SqlAlchemyBroadcastReplyRepository().unmute(
    broadcast_chat_id="-1001111", telegram_user_id=99
  )


# ── The asker's first question ever ─────────────────────────────────


class _Result:
  def __init__(self, row):
    self._row = row

  def scalars(self):
    return self

  def first(self):
    return self._row


class _RecordingSession:
  """Answers the two selects around the insert, and records the order."""

  def __init__(self, rows: list):
    self._rows = list(rows)
    self.statements: list[str] = []

  async def execute(self, statement):
    self.statements.append(type(statement).__name__)
    if isinstance(statement, Insert):
      return _Result(None)
    return _Result(self._rows.pop(0) if self._rows else None)

  def begin(self):
    @contextlib.asynccontextmanager
    async def _tx():
      yield

    return _tx()

  def add(self, obj):
    raise AssertionError("consume must not add() a row it did not lock")


def _patch_session(monkeypatch, session) -> None:
  @contextlib.asynccontextmanager
  async def get_session():
    yield session

  monkeypatch.setattr(broadcast_reply_repository._session, "get_session", get_session)


async def test_a_first_question_inserts_then_locks(monkeypatch):
  # A row that does not exist locks nothing, so it has to be created before the
  # lock can mean anything. The order is what is pinned: select, insert, select.
  created = _row()
  session = _RecordingSession([None, created])
  _patch_session(monkeypatch, session)

  quota = await SqlAlchemyBroadcastReplyRepository().consume(
    broadcast_chat_id="-1001111", telegram_user_id=42
  )

  assert quota.allowed
  assert session.statements == ["Select", "Insert", "Select"]


async def test_the_loser_of_a_first_question_race_is_not_an_error(monkeypatch):
  # Two first questions arrive together: both miss, both insert, and the second
  # insert does nothing rather than raising. The re-select finds the winner's
  # row and the asker is answered instead of told the broker is down.
  # The winner's row already carries a question inside an open window, which is
  # how we can tell the loser counted against it rather than against a row of
  # its own.
  rival = _row(request_count=1, window_started_at=NOW)
  session = _RecordingSession([None, rival])
  _patch_session(monkeypatch, session)

  quota = await SqlAlchemyBroadcastReplyRepository().consume(
    broadcast_chat_id="-1001111", telegram_user_id=42, now=NOW
  )

  assert quota.allowed
  assert rival.request_count == 2


async def test_an_existing_row_costs_no_insert(monkeypatch):
  session = _RecordingSession([_row()])
  _patch_session(monkeypatch, session)

  await SqlAlchemyBroadcastReplyRepository().consume(
    broadcast_chat_id="-1001111", telegram_user_id=42
  )

  assert session.statements == ["Select"]
