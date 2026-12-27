"""Tests for the expiry of closed broadcast messages.

One topic, followed through the layers that take part in it: the deadline a
close is stamped with (repository), the compact body and the single line it
renders as (formatter), what the dispatcher does and no longer does for the
cycle, and the nightly job that collapses the message.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy.dialects import postgresql

from broker.constants import (
  CLOSED_MESSAGE_EXPIRY_KEY,
  CLOSED_MESSAGE_TTL_KEY,
  NOTIFICATION_TIMEZONE_KEY,
  PUBLIC_BROADCAST_CHAT_IDS_KEY,
  SILENT_SIGNAL,
)
from broker.db import repository as repositories
from broker.db.models import (
  BroadcastMessage,
  BroadcastMessageChat,
  BroadcastMessageLog,
  BroadcastMessageWorker,
  BrokerSetting,
)
from broker.db.repository import SqlAlchemyBroadcastMessageRepository
from broker.domain.broadcast_expiry import (
  is_collapsed_chat,
  is_expired,
  is_expiry_enabled,
  resolve_ttl_seconds,
)
from broker.domain.broadcast_status import closing_event
from broker.helpers import emoji_constants as em
from broker.helpers.message_formatter import (
  format_broadcast_caption,
  format_broadcast_message,
  format_collapsed_body,
)
from broker.schemas.core import (
  BroadcastAudienceEnum,
  BroadcastLogKindEnum,
  BroadcastStatusEnum,
  BroadcastTelegramStateEnum,
  SignalActionEnum,
)
from broker.schemas.trade_schema import TradeStatusEnum
from broker.services import broadcast_expiry_job as job_module
from broker.services import broadcast_collapse as bc
from broker.services import broadcast_dispatcher as bs
from broker.services.broadcast_expiry_job import BroadcastExpiryJob, next_midnight
from broker.services.broadcast_collapse import CollapseOutcome
from broker.services.broadcast_dispatcher import BroadcastDispatcher
from broker.services.chart_service import ChartImage
from broker.services import notification_service as ns
from broker.services.notification_service import (
  BroadcastNotifier,
  ChatTarget,
  EditOutcome,
  SendOutcome,
  SendResult,
)

THREE_DAYS = 3 * 86400


def _now() -> datetime:
  return datetime.now(timezone.utc)


def _past() -> datetime:
  return _now() - timedelta(hours=1)


def _future() -> datetime:
  return _now() + timedelta(days=1)


# ── Settings and the deadline rule ──────────────────────────────────


@pytest.mark.parametrize(("raw", "expected"), [(None, True), ("1", True), ("0", False)])
def test_the_feature_is_on_until_switched_off(raw, expected):
  assert is_expiry_enabled(raw) is expected


@pytest.mark.parametrize(
  ("raw", "expected"),
  [
    (None, THREE_DAYS),
    ("3600", 3600),
    (" 7200 ", 7200),
    ("", THREE_DAYS),
    ("soon", THREE_DAYS),
    ("59", THREE_DAYS),
    ("-1", THREE_DAYS),
    ("999999999999", THREE_DAYS),
  ],
)
def test_ttl_falls_back_to_the_env_default(raw, expected):
  assert resolve_ttl_seconds(raw) == expected


@pytest.mark.parametrize("raw", ["0", "59", "259200000000"])
def test_an_env_default_out_of_bounds_is_refused_at_startup(monkeypatch, raw):
  from broker.settings import BroadcastSettings

  monkeypatch.setenv("BROADCAST_CLOSED_MESSAGE_TTL_SECONDS", raw)
  with pytest.raises(ValueError, match="CLOSED_MESSAGE_TTL_SECONDS"):
    BroadcastSettings()


def test_the_env_default_is_read_from_settings(monkeypatch):
  from broker.settings import settings

  monkeypatch.setattr(settings.broadcast, "CLOSED_MESSAGE_TTL_SECONDS", 120)
  assert resolve_ttl_seconds(None) == 120


@pytest.mark.parametrize(
  ("status", "expires_at", "expected"),
  [
    (BroadcastStatusEnum.CLOSED, _past(), True),
    ("CLOSED", _past(), True),
    (BroadcastStatusEnum.CLOSED, _future(), False),
    (BroadcastStatusEnum.CLOSED, None, False),
    (BroadcastStatusEnum.RUNNING, _past(), False),
    (BroadcastStatusEnum.TP1, _past(), False),
  ],
)
def test_only_a_closed_cycle_past_its_deadline_is_expired(status, expires_at, expected):
  cycle = SimpleNamespace(status=status, expires_at=expires_at)
  assert is_expired(cycle, _now()) is expected


@pytest.mark.parametrize(
  ("state", "expected"),
  [
    (BroadcastTelegramStateEnum.ON_TELEGRAM, False),
    (BroadcastTelegramStateEnum.NOT_SENT, False),
    (BroadcastTelegramStateEnum.UNCONFIRMED, False),
    (BroadcastTelegramStateEnum.GONE, False),
    (BroadcastTelegramStateEnum.EXPIRED, True),
    (BroadcastTelegramStateEnum.CLEANED, True),
    ("EXPIRED", True),
    (None, False),
  ],
)
def test_both_collapses_count_as_collapsed(state, expected):
  assert is_collapsed_chat(SimpleNamespace(telegram_state=state)) is expected


# ── The compact body ────────────────────────────────────────────────


def _record(
  events, *, status=BroadcastStatusEnum.CLOSED, expires_at="future", **overrides
):
  values = dict(
    strategy="strat",
    signal_uxid="9F2C4B7E18A3D605",
    symbol="XAGUSD",
    timeframe="15",
    status=status,
    events=events,
    expires_at=_future() if expires_at == "future" else expires_at,
  )
  values.update(overrides)
  return SimpleNamespace(**values)


_ENTRY = {
  "action": "LONG",
  "price": 42.407,
  "quantity": 0.5,
  "sl": 41.488,
  "tp1": None,
  "tp2": 44.233,
  "tp": None,
  "timestamp": "2026-01-01T00:00:00+00:00",
}


def test_closed_body_is_the_three_compact_lines():
  record = _record([_ENTRY, {"action": "TP2", "price": 44.233}])

  assert format_broadcast_message(record) == (
    f"{em.LONG}{em.TP2} LONG XAGUSD · M15 · TP2\n"
    "Entry 42.407 | SL 41.488 | TP2 44.233\n"
    "Signal: 9F2C4B7E18A3D605"
  )


def test_private_and_public_get_the_same_closed_body():
  record = _record([_ENTRY, {"action": "SL", "price": 41.488}])
  workers = [
    SimpleNamespace(
      account_id="12345678",
      gateway="MT5",
      market=None,
      latest_status=TradeStatusEnum.CLOSED,
      latest_action="SL",
    )
  ]

  private = format_broadcast_message(
    record, workers=workers, include_meta=True, include_raw=True
  )
  assert private == format_broadcast_message(record)
  assert "Workers" not in private
  assert "strat" not in private


def test_the_compact_body_can_be_turned_off_for_a_lookup():
  """What ``/signal`` asks for is the detail the channel's copy dropped."""
  record = _record([_ENTRY, {"action": "TP2", "price": 44.233}])

  body = format_broadcast_message(record, compact_closed=False)

  assert body != format_broadcast_message(record)
  assert "LONG XAGUSD · M15 · TP2" in body
  assert "Quantity: 0.5" in body
  assert "Actions:" in body
  assert "Signal: 9F2C4B7E18A3D605" in body


def test_a_single_target_trade_shows_its_tp():
  entry = {**_ENTRY, "action": "SHORT", "tp2": None, "tp": 40.1, "sl": 43.0}
  body = format_broadcast_message(_record([entry, {"action": "TP"}]))

  assert body.splitlines()[:2] == [
    f"{em.SHORT}{em.TP} SHORT XAGUSD · M15 · TP",
    "Entry 42.407 | SL 43 | TP 40.1",
  ]


def test_the_last_closing_action_names_the_close():
  events = [_ENTRY, {"action": "TP1"}, {"action": "FLAT"}, {"action": "R_SL"}]
  assert format_broadcast_message(_record(events)).startswith(
    f"{em.LONG}{em.R_SL} LONG XAGUSD · M15 · R_SL\n"
  )


def test_a_late_partial_does_not_rename_the_close():
  events = [_ENTRY, {"action": "SL"}, {"action": "TP1"}]
  assert format_broadcast_message(_record(events)).startswith(
    f"{em.LONG}{em.SL} LONG XAGUSD · M15 · SL\n"
  )


def test_levels_come_from_the_entry_not_from_the_close():
  events = [_ENTRY, {"action": "FLAT", "price": 99.9, "sl": 98.0}]
  body = format_broadcast_message(_record(events))
  assert "Entry 42.407 | SL 41.488" in body


def test_a_cycle_without_a_recorded_entry_keeps_the_full_body():
  """The close's own price is the only one there is, so it must stay."""
  record = _record([{"action": "SL", "price": 41.25}], timeframe=None)

  body = format_broadcast_message(record)

  assert "41.25" in body
  assert "Entry —" not in body


def test_producer_text_is_escaped():
  body = format_broadcast_message(
    _record([_ENTRY, {"action": "TP2"}], symbol="A<B", signal_uxid="x&y")
  )
  assert "LONG A&lt;B · M15 · TP2" in body
  assert "Signal: x&amp;y" in body


def test_a_close_without_a_deadline_keeps_the_full_body():
  record = _record([_ENTRY, {"action": "TP2"}], expires_at=None)
  assert "Actions:" in format_broadcast_message(record)


def test_a_record_without_the_column_keeps_the_full_body():
  record = _record([_ENTRY, {"action": "TP2"}])
  del record.expires_at
  assert "Actions:" in format_broadcast_message(record)


def test_an_open_cycle_keeps_the_full_body_whatever_its_deadline():
  record = _record([_ENTRY], status=BroadcastStatusEnum.RUNNING)
  body = format_broadcast_message(record)
  assert body.startswith(f"{em.LONG}{em.CYCLE_RUNNING} LONG XAGUSD · M15\n")
  assert "Entry 42.407 |" not in body


def test_a_cycle_whose_events_closed_it_renders_compact():
  """The body folds the status from the events, like the reply notices do."""
  record = _record([_ENTRY, {"action": "SL"}], status=BroadcastStatusEnum.RUNNING)
  assert format_broadcast_message(record).startswith(
    f"{em.LONG}{em.SL} LONG XAGUSD · M15 · SL\n"
  )


def test_the_caption_of_a_photo_message_is_the_same_body():
  record = _record([_ENTRY, {"action": "TP2"}])
  assert format_broadcast_caption(record, include_meta=True) == (
    format_broadcast_message(record)
  )


# ── The collapsed line ──────────────────────────────────────────────


def test_the_collapsed_body_is_one_line():
  record = _record([_ENTRY, {"action": "TP2"}])
  assert format_collapsed_body(record) == "[CLOSED]Signal: 9F2C4B7E18A3D605"


def test_the_collapsed_body_escapes_the_signal_id():
  assert format_collapsed_body(_record([_ENTRY], signal_uxid="x&y")) == (
    "[CLOSED]Signal: x&amp;y"
  )


def test_a_cycle_without_a_signal_id_collapses_to_the_bracket_alone():
  assert format_collapsed_body(_record([_ENTRY], signal_uxid="")) == "[CLOSED]"


def test_the_collapsed_body_fits_a_photo_caption():
  record = _record([_ENTRY, {"action": "TP2"}])
  assert len(format_collapsed_body(record)) < 1024


# ── Repository: stamping the deadline ───────────────────────────────


class _Result:
  def __init__(self, rows):
    self._rows = rows

  def scalars(self):
    return self

  def first(self):
    return self._rows[0] if self._rows else None

  def all(self):
    return list(self._rows)


class _Session:
  """AsyncSession stand-in: ``execute`` pops pre-seeded results in order."""

  def __init__(self, results):
    self._results = list(results)
    self.statements = []
    self.added = []

  async def execute(self, statement):
    self.statements.append(statement)
    return _Result(self._results.pop(0) if self._results else [])

  def add(self, obj):
    self.added.append(obj)

  async def flush(self):
    pass

  async def refresh(self, obj):
    pass


def _patch_session(monkeypatch, results) -> _Session:
  session = _Session(results)

  @contextlib.asynccontextmanager
  async def get_session():
    yield session

  monkeypatch.setattr(
    repositories.broadcast_message._session, "get_session", get_session
  )
  return session


def _cycle(**overrides) -> BroadcastMessage:
  values = dict(
    id=uuid.uuid4(),
    strategy="strat",
    signal_uxid="9F2C4B7E18A3D605",
    symbol="XAUUSD",
    timeframe="60",
    actions="LONG",
    latest_action=SignalActionEnum.LONG,
    status=BroadcastStatusEnum.RUNNING,
    events=[{"action": "LONG", "timestamp": "2026-01-01T00:00:00+00:00"}],
    last_seq=1,
  )
  values.update(overrides)
  return BroadcastMessage(**values)


def _setting(key: str, value: str) -> BrokerSetting:
  return BrokerSetting(key=key, value=value)


async def _signal(action: SignalActionEnum):
  return await SqlAlchemyBroadcastMessageRepository().record_event(
    strategy="strat",
    signal_uxid="9F2C4B7E18A3D605",
    symbol="XAUUSD",
    timeframe="60",
    action=action,
    event={"action": action.value, "timestamp": "2026-01-01T01:00:00+00:00"},
  )


def _assert_due_in(expires_at: datetime | None, seconds: int) -> None:
  assert expires_at is not None
  expected = _now() + timedelta(seconds=seconds)
  assert abs((expires_at - expected).total_seconds()) < 30


@pytest.mark.parametrize(
  "action",
  [
    SignalActionEnum.TP2,
    SignalActionEnum.TP,
    SignalActionEnum.SL,
    SignalActionEnum.R_SL,
    SignalActionEnum.FLAT,
  ],
)
async def test_a_closing_signal_stamps_the_deadline(monkeypatch, action):
  _patch_session(monkeypatch, [[_cycle()], []])

  row = await _signal(action)

  assert row.status == BroadcastStatusEnum.CLOSED
  _assert_due_in(row.expires_at, THREE_DAYS)


async def test_the_stored_ttl_wins_over_the_env(monkeypatch):
  _patch_session(monkeypatch, [[_cycle()], [_setting(CLOSED_MESSAGE_TTL_KEY, "3600")]])

  row = await _signal(SignalActionEnum.SL)

  _assert_due_in(row.expires_at, 3600)


async def test_nothing_is_stamped_while_the_feature_is_off(monkeypatch):
  _patch_session(monkeypatch, [[_cycle()], [_setting(CLOSED_MESSAGE_EXPIRY_KEY, "0")]])

  row = await _signal(SignalActionEnum.SL)

  assert row.status == BroadcastStatusEnum.CLOSED
  assert row.expires_at is None


async def test_a_partial_take_profit_neither_stamps_nor_reads_settings(monkeypatch):
  session = _patch_session(monkeypatch, [[_cycle()]])

  row = await _signal(SignalActionEnum.TP1)

  assert row.expires_at is None
  assert len(session.statements) == 1  # the locked cycle, nothing else


async def test_a_close_holds_the_lifetime_it_read_until_it_commits(monkeypatch):
  """So a lifetime saved meanwhile waits, and its reschedule finds the trade."""
  session = _patch_session(monkeypatch, [[_cycle()], []])

  await _signal(SignalActionEnum.SL)

  sql = str(session.statements[1].compile(dialect=postgresql.dialect()))
  assert "FROM broker_settings" in sql
  assert "FOR SHARE" in sql


async def test_a_late_event_on_a_closed_cycle_does_not_move_the_deadline(monkeypatch):
  deadline = _now() + timedelta(hours=5)
  closed = _cycle(status=BroadcastStatusEnum.CLOSED, expires_at=deadline)
  _patch_session(monkeypatch, [[closed]])

  row = await _signal(SignalActionEnum.FLAT)

  assert row.expires_at == deadline


async def test_a_cycle_closed_before_the_feature_is_never_stamped(monkeypatch):
  _patch_session(monkeypatch, [[_cycle(status=BroadcastStatusEnum.CLOSED)]])

  row = await _signal(SignalActionEnum.TP2)

  assert row.expires_at is None


async def test_a_cycle_that_opens_with_its_exit_is_stamped(monkeypatch):
  _patch_session(monkeypatch, [[], []])

  row = await _signal(SignalActionEnum.SL)

  _assert_due_in(row.expires_at, THREE_DAYS)


async def test_a_replayed_close_stamps_nothing(monkeypatch):
  event = {"action": "SL", "timestamp": "2026-01-01T01:00:00+00:00"}
  closed = _cycle(status=BroadcastStatusEnum.CLOSED, events=[event])
  session = _patch_session(monkeypatch, [[closed]])

  await _signal(SignalActionEnum.SL)

  assert len(session.statements) == 1


async def test_an_admin_flat_stamps_every_cycle_it_closes(monkeypatch):
  first, second = _cycle(), _cycle(status=BroadcastStatusEnum.TP1)
  session = _patch_session(monkeypatch, [[first, second], []])

  closed = await SqlAlchemyBroadcastMessageRepository().close_open_cycles(
    event={"action": "FLAT", "timestamp": "2026-01-01T02:00:00+00:00"}
  )

  assert closed == [first, second]
  _assert_due_in(first.expires_at, THREE_DAYS)
  assert second.expires_at == first.expires_at
  assert len(session.statements) == 2  # the cycles, then the settings once


async def test_an_admin_flat_that_closes_nothing_reads_no_settings(monkeypatch):
  session = _patch_session(monkeypatch, [[]])

  closed = await SqlAlchemyBroadcastMessageRepository().close_open_cycles(
    event={"action": "FLAT"}
  )

  assert closed == []
  assert len(session.statements) == 1


async def _report(status: TradeStatusEnum, action: str):
  return await SqlAlchemyBroadcastMessageRepository().record_worker_execution(
    symbol="XAUUSD",
    strategy="strat",
    signal_uxid="9F2C4B7E18A3D605",
    worker_id="FOREX-MT5-12345678",
    account_id="12345678",
    market=None,
    gateway="MT5",
    latest_status=status,
    latest_action=action,
  )


def _worker(cycle: BroadcastMessage, status: TradeStatusEnum) -> BroadcastMessageWorker:
  return BroadcastMessageWorker(
    broadcast_message_id=cycle.id,
    worker_id="FOREX-MT5-12345678",
    account_id="12345678",
    latest_status=status,
    latest_action=status.value,
  )


async def test_the_last_worker_out_stamps_the_deadline(monkeypatch):
  cycle = _cycle()
  own = _worker(cycle, TradeStatusEnum.OPENED)
  # cycle, this worker's row, the other workers (none), the settings.
  _patch_session(monkeypatch, [[cycle], [own], [], []])

  row = await _report(TradeStatusEnum.CLOSED, "SL")

  assert row.status == BroadcastStatusEnum.CLOSED
  _assert_due_in(row.expires_at, THREE_DAYS)


async def test_a_reopened_cycle_loses_its_deadline(monkeypatch):
  cycle = _cycle(
    status=BroadcastStatusEnum.CLOSED,
    expires_at=_future(),
    events=[
      {"action": "LONG", "timestamp": "2026-01-01T00:00:00+00:00"},
      {"action": "FLAT", "source": "WORKERS"},
    ],
    last_seq=2,
  )
  _patch_session(monkeypatch, [[cycle], []])

  row = await _report(TradeStatusEnum.OPENED, "OPENED")

  assert row.status == BroadcastStatusEnum.RUNNING
  assert row.expires_at is None


# ── Repository: chat rows and the job's query ───────────────────────


def _chat_row(**overrides) -> BroadcastMessageChat:
  values = dict(
    id=uuid.uuid4(),
    broadcast_message_id=uuid.uuid4(),
    audience=BroadcastAudienceEnum.PRIVATE,
    chat_id="-100",
    message_id="10",
    message="body",
    delivered_seq=1,
    notified_event_count=1,
    notice_message_ids=["11"],
  )
  values.update(overrides)
  return BroadcastMessageChat(**values)


async def _upsert(row: BroadcastMessageChat, **kwargs) -> bool:
  return await SqlAlchemyBroadcastMessageRepository().upsert_chat(
    row.broadcast_message_id,
    audience=row.audience,
    chat_id=row.chat_id,
    message=None,
    **kwargs,
  )


async def test_notice_ids_accumulate_on_the_chat_row(monkeypatch):
  row = _chat_row()
  _patch_session(monkeypatch, [[row]])

  assert await _upsert(row, message_id=None, notice_message_ids=["12", "13"])

  assert row.notice_message_ids == ["11", "12", "13"]


async def test_an_upsert_without_notices_keeps_the_recorded_ones(monkeypatch):
  row = _chat_row()
  _patch_session(monkeypatch, [[row]])

  assert await _upsert(row, message_id=None, notice_message_ids=[])

  assert row.notice_message_ids == ["11"]


async def test_a_new_chat_row_starts_with_the_notices_it_is_given(monkeypatch):
  session = _patch_session(monkeypatch, [[]])

  assert await _upsert(_chat_row(), message_id="10")

  assert session.added[0].notice_message_ids == []


async def test_a_new_message_clears_the_collapsed_mark(monkeypatch):
  row = _chat_row(message_id=None, collapsed_at=_past())
  _patch_session(monkeypatch, [[row]])

  assert await _upsert(row, message_id="20")

  assert row.collapsed_at is None


async def test_an_upsert_without_a_message_keeps_the_collapsed_mark(monkeypatch):
  collapsed_at = _past()
  row = _chat_row(message_id=None, collapsed_at=collapsed_at)
  _patch_session(monkeypatch, [[row]])

  assert await _upsert(row, message_id=None)

  assert row.collapsed_at == collapsed_at


async def test_an_unanswered_send_clears_the_collapsed_mark(monkeypatch):
  """No id, but a delivered sequence: the body is assumed to be in the chat."""
  row = _chat_row(message_id=None, collapsed_at=_past())
  _patch_session(monkeypatch, [[row]])

  assert await _upsert(row, message_id=None, delivered_seq=3)

  assert row.collapsed_at is None


async def test_marking_a_chat_collapsed_keeps_its_message_id(monkeypatch):
  """The message is still in the chat — a reopen edits that same message."""
  row = _chat_row(last_error="edit failed")
  _patch_session(monkeypatch, [[row]])
  collapsed_at = _now()

  assert await SqlAlchemyBroadcastMessageRepository().mark_chat_collapsed(
    row.broadcast_message_id,
    chat_id="-100",
    collapsed_at=collapsed_at,
    state=BroadcastTelegramStateEnum.EXPIRED,
    event_count=2,
    delivered_seq=3,
    message="[CLOSED]Signal: AB",
  )

  assert row.message_id == "10"
  assert row.message == "[CLOSED]Signal: AB"
  assert row.notice_message_ids == ["11"]
  assert row.notified_event_count == 2
  assert row.delivered_seq == 3
  assert row.telegram_state is BroadcastTelegramStateEnum.EXPIRED
  assert row.collapsed_at == collapsed_at
  assert row.last_error is None


async def test_a_nightly_pass_does_not_take_a_cleaned_chat_back(monkeypatch):
  row = _chat_row(telegram_state=BroadcastTelegramStateEnum.CLEANED)
  _patch_session(monkeypatch, [[row]])

  assert await SqlAlchemyBroadcastMessageRepository().mark_chat_collapsed(
    row.broadcast_message_id,
    chat_id="-100",
    collapsed_at=_now(),
    state=BroadcastTelegramStateEnum.EXPIRED,
    message="[CLOSED]Signal: AB",
    event_count=2,
    delivered_seq=3,
  )

  assert row.telegram_state is BroadcastTelegramStateEnum.CLEANED


async def test_marking_an_unknown_chat_collapsed_reports_failure(monkeypatch):
  _patch_session(monkeypatch, [[]])

  assert not await SqlAlchemyBroadcastMessageRepository().mark_chat_collapsed(
    uuid.uuid4(),
    chat_id="-100",
    collapsed_at=_now(),
    state=BroadcastTelegramStateEnum.EXPIRED,
    message="[CLOSED]",
    event_count=2,
    delivered_seq=3,
  )


async def test_marking_a_chat_collapsed_survives_a_database_error(monkeypatch):
  @contextlib.asynccontextmanager
  async def broken():
    raise RuntimeError("db down")
    yield

  monkeypatch.setattr(repositories.broadcast_message._session, "get_session", broken)

  assert not await SqlAlchemyBroadcastMessageRepository().mark_chat_collapsed(
    uuid.uuid4(),
    chat_id="-100",
    collapsed_at=_now(),
    state=BroadcastTelegramStateEnum.EXPIRED,
    message="[CLOSED]",
    event_count=2,
    delivered_seq=3,
  )


# ── Changing the time to live of trades already closed ──────────────


def _timed_event(action: str, hour: int, **extra) -> dict:
  return {"action": action, "timestamp": f"2026-01-01T{hour:02}:00:00+00:00", **extra}


_REOPEN = _timed_event("LONG", 3, reopen=True, status="RUNNING")


@pytest.mark.parametrize(
  ("events", "closing"),
  [
    ([_timed_event("LONG", 1), _timed_event("SL", 2)], 1),
    # A late event does not move the close.
    ([_timed_event("LONG", 1), _timed_event("SL", 2), _timed_event("TP1", 5)], 1),
    ([_timed_event("LONG", 1), _timed_event("SL", 2), _timed_event("FLAT", 5)], 1),
    # A reopen cancels the close before it.
    ([_timed_event("LONG", 1), _timed_event("SL", 2), _REOPEN], None),
    (
      [_timed_event("LONG", 1), _timed_event("SL", 2), _REOPEN, _timed_event("TP", 4)],
      3,
    ),
    ([_timed_event("LONG", 1), _timed_event("TP1", 2)], None),
    ([], None),
    (None, None),
  ],
)
def test_the_closing_event_is_that_of_the_close_that_stands(events, closing):
  expected = None if closing is None else events[closing]
  assert closing_event(events) == expected


def _log(cycle, seq: int, event: dict, hour: int) -> BroadcastMessageLog:
  return BroadcastMessageLog(
    broadcast_message_id=cycle.id,
    seq=seq,
    kind=BroadcastLogKindEnum.SIGNAL,
    payload=dict(event),
    createdAt=datetime(2026, 1, 1, hour, tzinfo=timezone.utc),
  )


def _cycle_with_exit(exit_action: str, **overrides) -> BroadcastMessage:
  return _cycle(
    status=BroadcastStatusEnum.CLOSED,
    events=[_timed_event("LONG", 1), _timed_event(exit_action, 2)],
    expires_at=datetime(2026, 1, 9, tzinfo=timezone.utc),
    **overrides,
  )


async def test_a_new_ttl_is_counted_from_when_the_broker_saw_the_close(monkeypatch):
  """Not from the event's own timestamp, which may be the open of a bar."""
  first, second = _cycle_with_exit("SL"), _cycle_with_exit("TP")
  unlogged = _cycle_with_exit("SL")
  logs = [
    _log(first, 1, first.events[0], 1),
    _log(first, 2, first.events[1], 6),
    _log(second, 2, second.events[1], 10),
  ]
  _patch_session(monkeypatch, [[first, second, unlogged], [], logs])

  moved = await SqlAlchemyBroadcastMessageRepository().reschedule_expiry(
    ttl_seconds=36 * 3600
  )

  assert moved == 2
  assert first.expires_at == datetime(2026, 1, 2, 18, tzinfo=timezone.utc)
  assert second.expires_at == datetime(2026, 1, 2, 22, tzinfo=timezone.utc)
  # Nothing says when it closed, so it keeps the deadline it has.
  assert unlogged.expires_at == datetime(2026, 1, 9, tzinfo=timezone.utc)


async def test_rescheduling_binds_the_waiting_trades_as_one_parameter(monkeypatch):
  """asyncpg refuses a statement with more than 32767 of them."""
  cycles = [_cycle_with_exit("SL") for _ in range(3)]
  session = _patch_session(monkeypatch, [cycles, [], []])

  await SqlAlchemyBroadcastMessageRepository().reschedule_expiry(ttl_seconds=60)

  ids = [cycle.id for cycle in cycles]
  for statement in session.statements[1:3]:
    compiled = statement.compile(
      dialect=postgresql.dialect(), compile_kwargs={"render_postcompile": True}
    )
    assert ids in compiled.params.values()
    assert not any(value in ids for value in compiled.params.values())


async def test_a_trade_collapsed_while_waiting_for_its_lock_is_left(monkeypatch):
  cycle = _cycle_with_exit("SL")
  logs = [_log(cycle, 2, cycle.events[1], 2)]
  _patch_session(monkeypatch, [[cycle], [cycle.id], logs])

  moved = await SqlAlchemyBroadcastMessageRepository().reschedule_expiry(ttl_seconds=60)

  assert moved == 0
  assert cycle.expires_at == datetime(2026, 1, 9, tzinfo=timezone.utc)


@pytest.mark.parametrize(
  ("state", "expires_in", "event_count", "pulled_back"),
  [
    # The TTL was raised while the message was being edited.
    (BroadcastTelegramStateEnum.EXPIRED, 3600, 2, True),
    # The deadline the collapse acted on: left as it is.
    (BroadcastTelegramStateEnum.EXPIRED, -3600, 2, False),
    # Reopened and closed again since: the deadline is the new close's.
    (BroadcastTelegramStateEnum.EXPIRED, 3600, 1, False),
    # A clean run is final whatever the deadline says.
    (BroadcastTelegramStateEnum.CLEANED, 3600, 2, False),
  ],
)
async def test_a_deadline_moved_during_a_collapse_is_pulled_back(
  monkeypatch, state, expires_in, event_count, pulled_back
):
  now = _now()
  expires_at = now + timedelta(seconds=expires_in)
  cycle = _cycle_with_exit("SL")
  cycle.expires_at = expires_at
  session = _patch_session(monkeypatch, [[_chat_row()], [cycle]])

  assert await SqlAlchemyBroadcastMessageRepository().mark_chat_collapsed(
    cycle.id,
    chat_id="-200",
    collapsed_at=now,
    state=state,
    message="[CLOSED]",
    event_count=event_count,
    delivered_seq=3,
  )

  assert cycle.expires_at == (now if pulled_back else expires_at)
  sql = str(session.statements[1].compile(dialect=postgresql.dialect()))
  assert "FOR UPDATE" in sql


async def test_only_closed_trades_still_waiting_in_full_are_rescheduled(monkeypatch):
  session = _patch_session(monkeypatch, [[]])

  assert (
    await SqlAlchemyBroadcastMessageRepository().reschedule_expiry(ttl_seconds=60) == 0
  )

  sql = str(session.statements[0].compile(dialect=postgresql.dialect()))
  assert "broadcast_messages.status = " in sql
  # Closed while the feature was off: no deadline, and none is given now.
  assert "broadcast_messages.expires_at IS NOT NULL" in sql
  assert "broadcast_messages.cleaned_at IS NULL" in sql
  assert "broadcast_message_chats.telegram_state NOT IN " in sql
  # A deadline moved past a collapse would have the full body put back.
  assert "NOT (EXISTS " in sql
  assert "broadcast_message_chats.deleted_at IS NOT NULL" in sql
  assert "FOR UPDATE" in sql


async def test_a_reschedule_that_fails_is_told_apart_from_nothing_to_move(monkeypatch):
  def get_session():
    raise RuntimeError("db down")

  monkeypatch.setattr(
    repositories.broadcast_message._session, "get_session", get_session
  )

  assert (
    await SqlAlchemyBroadcastMessageRepository().reschedule_expiry(ttl_seconds=60)
    is None
  )


async def test_the_job_query_asks_for_closed_due_cycles_showing_in_full(
  monkeypatch,
):
  cycle_id = uuid.uuid4()
  session = _patch_session(monkeypatch, [[cycle_id]])

  found = await SqlAlchemyBroadcastMessageRepository().list_expired_cycle_ids(
    now=_now()
  )

  assert found == [cycle_id]
  sql = str(session.statements[0].compile(dialect=postgresql.dialect()))
  assert "broadcast_messages.status = " in sql
  assert "broadcast_messages.expires_at IS NOT NULL" in sql
  assert "broadcast_messages.expires_at <= " in sql
  assert "broadcast_messages.expires_at > " not in sql
  assert "delete_first_refused_at" not in sql
  assert "broadcast_message_chats.message_id IS NOT NULL" in sql
  assert "broadcast_message_chats.telegram_state NOT IN " in sql
  # Public only: a private message keeps the whole trade, so a cycle with
  # nothing but those left is done — counting one would put every closed trade
  # on every night's list for ever.
  assert "broadcast_message_chats.audience = " in sql
  # The reply notices stay in the chat, so they never make a cycle due.
  assert "notice_message_ids" not in sql


# ── Dispatcher ──────────────────────────────────────────────────────


class _Telegram:
  """Records every call; message ids count up from 101, notice ids from 501.

  ``edit_outcomes`` maps a message id to the answer its edits get, so a test can
  make one chat's message fail or go missing while the others go through.
  """

  def __init__(self, edit_outcomes: dict | None = None):
    self.sent: list[tuple[str, str]] = []
    self.edited: list[tuple[str, str, str]] = []
    self.captions: list[tuple[str, str, str]] = []
    self.replied: list[tuple[str, str]] = []
    self.photo_edits: list[str] = []
    self.edit_outcomes = edit_outcomes or {}
    self._message_id = 100
    self._notice_id = 500

  async def send_message(self, chat, text):
    self.sent.append((chat.chat_id, text))
    self._message_id += 1
    return SendResult(SendOutcome.OK, str(self._message_id))

  async def edit_message(self, chat, message_id, text):
    self.edited.append((chat.chat_id, message_id, text))
    return self.edit_outcomes.get(message_id, EditOutcome.OK)

  async def edit_caption(self, chat, message_id, caption):
    self.captions.append((chat.chat_id, message_id, caption))
    return self.edit_outcomes.get(message_id, EditOutcome.OK)

  async def edit_photo(self, chat, message_id, png, caption):
    self.photo_edits.append(message_id)
    return EditOutcome.OK

  async def send_reply(self, chat, reply_to_message_id, text):
    self.replied.append((chat.chat_id, reply_to_message_id))
    self._notice_id += 1
    return SendResult(SendOutcome.OK, str(self._notice_id))


class _Settings:
  def __init__(self, **values):
    self.values = dict(values)
    self.fail = False

  async def get(self, key):
    return self.values.get(key)

  async def get_strict(self, key):
    if self.fail:
      raise RuntimeError("db down")
    return self.values.get(key)

  async def get_many(self, keys):
    return {key: value for key, value in self.values.items() if key in keys}


@pytest.fixture
def repo():
  from tests.test_broadcast_service import FakeBroadcastRepository

  return FakeBroadcastRepository()


def _dispatcher(
  repo, *, settings_values=None, telegram=None, public="", private="-100"
):
  channel = telegram or _Telegram()
  values = {PUBLIC_BROADCAST_CHAT_IDS_KEY: public, **(settings_values or {})}
  dispatcher = BroadcastDispatcher(
    repository=repo,
    setting_repository=_Settings(**values),
    notifier=channel,
    listener=SimpleNamespace(),
    private_chat_ids=[entry for entry in private.split(",") if entry],
  )
  return dispatcher, channel


def _collapsing(repo, *, public="-100", **kwargs):
  """A dispatcher whose chats are all public — the only ones a collapse touches.

  A private chat keeps the whole trade for ever (see ``is_collapsible_chat``),
  so a collapse over one would have nothing to cut down. The first public chat
  is ``-100`` so a cycle's message ids read the same as everywhere else.
  """
  return _dispatcher(repo, public=public, private="", **kwargs)


async def _event(
  repo, action: SignalActionEnum, minute: int, price: float | None = None
):
  """One stored event of the cycle, at *price* when it closed away from the entry."""
  return await repo.record_event(
    strategy="strat",
    signal_uxid="9F2C4B7E18A3D605",
    symbol="XAGUSD",
    timeframe="15",
    action=action,
    event={
      **_ENTRY,
      "action": action.value,
      "timestamp": f"2026-01-01T00:{minute:02}",
      **({} if price is None else {"price": price}),
    },
  )


async def _closed_cycle(repo, dispatcher):
  """A cycle that opened, was delivered, then closed and was delivered again."""
  cycle = await _event(repo, SignalActionEnum.LONG, 0)
  cycle.expires_at = None
  await dispatcher.dispatch(cycle.id)
  cycle = await _event(repo, SignalActionEnum.TP2, 5)
  cycle.expires_at = _future()
  await dispatcher.dispatch(cycle.id)
  return cycle


async def test_the_close_edits_the_message_to_the_compact_body(repo):
  dispatcher, telegram = _dispatcher(repo)

  await _closed_cycle(repo, dispatcher)

  assert telegram.edited == [
    (
      "-100",
      "101",
      f"{em.LONG}{em.TP2} LONG XAGUSD · M15 · TP2\n"
      "Entry 42.407 | SL 41.488 | TP2 44.233\n"
      "Signal: 9F2C4B7E18A3D605",
    )
  ]


async def test_the_reply_notice_of_the_close_is_remembered(repo):
  dispatcher, _ = _dispatcher(repo)

  cycle = await _closed_cycle(repo, dispatcher)

  assert repo.chats[cycle.id]["-100"].notice_message_ids == ["501"]


async def test_a_notifier_that_returns_no_reply_id_records_none(repo):
  class Legacy(_Telegram):
    send_reply = None

    async def reply_message(self, chat, reply_to_message_id, text):
      self.replied.append((chat.chat_id, reply_to_message_id))
      return SendOutcome.OK

  dispatcher, telegram = _dispatcher(repo, telegram=Legacy())

  cycle = await _closed_cycle(repo, dispatcher)

  assert telegram.replied == [("-100", "101")]
  assert repo.chats[cycle.id]["-100"].notice_message_ids == []


async def test_a_late_event_on_an_expired_cycle_posts_nothing_new(repo):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  cycle.expires_at = _past()
  replies = len(telegram.replied)

  await _event(repo, SignalActionEnum.FLAT, 10)
  await dispatcher.dispatch(cycle.id)

  assert len(telegram.sent) == 1
  assert len(telegram.replied) == replies
  assert all(entry.status.value == "DELIVERED" for entry in repo.logs)


async def test_a_close_that_had_not_landed_by_the_deadline_is_still_edited_in(repo):
  """Or the message would keep saying RUNNING, for good.

  In the channel the detail has expired by then, so what lands there is the
  collapsed line rather than the three-line closed body: the next midnight would
  cut it down to that anyway, and either way the message stops showing the
  trade as live. The private chat gets the close itself — it is never
  collapsed, by this delivery or by the nightly job.
  """
  dispatcher, telegram = _dispatcher(repo, public="-200")
  cycle = await _event(repo, SignalActionEnum.LONG, 0)
  cycle.expires_at = None
  await dispatcher.dispatch(cycle.id)

  cycle = await _event(repo, SignalActionEnum.TP2, 5)
  cycle.expires_at = _past()
  await dispatcher.dispatch(cycle.id)

  edited = {chat: text for chat, _, text in telegram.edited}
  assert edited["-200"] == "[CLOSED]Signal: 9F2C4B7E18A3D605"
  assert "TP2" in edited["-100"]
  assert "XAGUSD" in edited["-100"]
  assert telegram.replied == []
  assert len(telegram.sent) == 2


async def test_an_expired_cycle_is_not_posted_to_a_chat_without_a_message(repo):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  cycle.expires_at = _past()
  dispatcher, telegram = _dispatcher(repo, telegram=telegram, public="-200")

  await _event(repo, SignalActionEnum.FLAT, 10)
  await dispatcher.dispatch(cycle.id)

  assert [chat for chat, _ in telegram.sent] == ["-100"]


async def test_an_expired_message_found_missing_is_not_replaced(repo):
  class Gone(_Telegram):
    async def edit_message(self, chat, message_id, text):
      return EditOutcome.MISSING

  dispatcher, _ = _dispatcher(repo)
  cycle = await _event(repo, SignalActionEnum.LONG, 0)
  cycle.expires_at = None
  await dispatcher.dispatch(cycle.id)

  dispatcher, telegram = _dispatcher(repo, telegram=Gone())
  cycle = await _event(repo, SignalActionEnum.TP2, 5)
  cycle.expires_at = _past()
  await dispatcher.dispatch(cycle.id)

  assert telegram.sent == []
  assert all(entry.status.value == "DELIVERED" for entry in repo.logs)


async def test_an_expired_cycle_is_delivered_normally_while_the_feature_is_off(repo):
  """Switched off, a message already past its deadline keeps its body.

  The switch is what an operator reaches for to stop the collapsing, so a
  delivery must not cut the body down behind their back — the deadline it is
  past was stamped while the feature was on, and an edit cannot be undone.
  """
  dispatcher, telegram = _dispatcher(
    repo, settings_values={CLOSED_MESSAGE_EXPIRY_KEY: "0"}
  )
  cycle = await _closed_cycle(repo, dispatcher)
  cycle.expires_at = _past()
  edits = len(telegram.edited)

  await _event(repo, SignalActionEnum.FLAT, 10)
  await dispatcher.dispatch(cycle.id)

  assert len(telegram.edited) == edits + 1
  body = telegram.edited[-1][2]
  assert body != format_collapsed_body(cycle)
  assert "XAGUSD" in body
  # Updated like any other live message, notice included.
  assert telegram.replied[-1] == ("-100", "101")


async def _mark_deleted(repo, cycle) -> None:
  """The private chat's message is gone — a row the earlier delete flow left.

  Nothing writes rows like this any more (collapsing keeps the ``message_id``),
  but they are in the table of every deployment that ran that flow, so the
  dispatcher still has to do the right thing with them.
  """
  row = repo.chats[cycle.id]["-100"]
  row.message_id = None
  row.notice_message_ids = []
  row.notified_event_count = len(cycle.events)
  row.collapsed_at = _now()
  row.telegram_state = BroadcastTelegramStateEnum.EXPIRED
  row.last_error = None


def _reopen(repo, cycle) -> None:
  """A late holder takes the trade again, as ``_reopen_for_late_holder`` records."""
  cycle.events = [
    *cycle.events,
    {"action": "LONG", "source": "WORKERS", "reopen": True, "status": "RUNNING"},
  ]
  cycle.status = BroadcastStatusEnum.RUNNING
  cycle.expires_at = None
  repo._append_log(cycle, "SIGNAL", {})


async def test_a_deleted_chat_is_not_posted_to_again(repo):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  await _mark_deleted(repo, cycle)

  await _event(repo, SignalActionEnum.FLAT, 10)
  await dispatcher.dispatch(cycle.id)

  assert len(telegram.sent) == 1
  assert repo.chats[cycle.id]["-100"].message_id is None


async def test_a_chat_that_never_had_the_message_still_gets_the_closed_body(repo):
  """Only a chat whose message was deleted is finished."""
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  await _mark_deleted(repo, cycle)
  dispatcher, telegram = _dispatcher(repo, telegram=telegram, public="-200")

  await _event(repo, SignalActionEnum.FLAT, 10)
  await dispatcher.dispatch(cycle.id)

  assert [chat for chat, _ in telegram.sent] == ["-100", "-200"]
  assert telegram.sent[-1][1].startswith(
    f"{em.LONG}{em.FLAT} LONG XAGUSD · M15 · FLAT\n"
  )


async def test_a_reopened_cycle_gets_a_new_message(repo):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  await _mark_deleted(repo, cycle)

  _reopen(repo, cycle)
  await dispatcher.dispatch(cycle.id)

  assert len(telegram.sent) == 2
  assert telegram.sent[-1][1].startswith(f"{em.LONG}{em.CYCLE_RUNNING} LONG")
  chat = repo.chats[cycle.id]["-100"]
  assert chat.message_id == "102"
  assert chat.collapsed_at is None


async def test_a_trade_reopened_and_closed_again_before_delivery_is_posted(repo):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  await _mark_deleted(repo, cycle)

  _reopen(repo, cycle)
  cycle = await _event(repo, SignalActionEnum.SL, 20)
  cycle.expires_at = _future()
  await dispatcher.dispatch(cycle.id)

  assert len(telegram.sent) == 2
  assert telegram.sent[-1][1].startswith(f"{em.LONG}{em.SL} LONG XAGUSD · M15 · SL\n")
  assert repo.chats[cycle.id]["-100"].message_id == "102"


async def test_the_close_is_posted_after_a_repost_telegram_never_answered(repo):
  class RepostTimesOut(_Telegram):
    async def send_message(self, chat, text):
      result = await super().send_message(chat, text)
      if len(self.sent) == 2:
        return SendResult(SendOutcome.UNKNOWN, None)
      return result

  dispatcher, telegram = _dispatcher(repo, telegram=RepostTimesOut())
  cycle = await _closed_cycle(repo, dispatcher)
  await _mark_deleted(repo, cycle)

  _reopen(repo, cycle)
  await dispatcher.dispatch(cycle.id)
  assert len(telegram.sent) == 2

  cycle = await _event(repo, SignalActionEnum.SL, 20)
  cycle.expires_at = _future()
  await dispatcher.dispatch(cycle.id)

  assert len(telegram.sent) == 3
  assert telegram.sent[-1][1].startswith(f"{em.LONG}{em.SL} LONG XAGUSD · M15 · SL\n")


async def test_a_reopen_the_chat_has_already_seen_does_not_bring_it_back(repo):
  """Reopened, closed and deleted again: the second deletion is final too."""
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  _reopen(repo, cycle)
  await dispatcher.dispatch(cycle.id)
  cycle = await _event(repo, SignalActionEnum.SL, 20)
  cycle.expires_at = _future()
  await dispatcher.dispatch(cycle.id)
  await _mark_deleted(repo, cycle)

  await _event(repo, SignalActionEnum.FLAT, 30)
  await dispatcher.dispatch(cycle.id)

  assert len(telegram.sent) == 1
  assert repo.chats[cycle.id]["-100"].message_id is None


async def test_a_trade_reopened_while_silenced_is_posted_once_unsilenced(repo):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  await _mark_deleted(repo, cycle)
  _reopen(repo, cycle)

  dispatcher._settings.values[SILENT_SIGNAL] = "1"
  await dispatcher.dispatch(cycle.id)
  assert repo.logs[-1].status.value == "PENDING"
  assert len(telegram.sent) == 1

  dispatcher._settings.values[SILENT_SIGNAL] = "0"
  await dispatcher.sweep()

  assert len(telegram.sent) == 2
  assert telegram.sent[-1][1].startswith(f"{em.LONG}{em.CYCLE_RUNNING} LONG")


async def test_a_deleted_chat_owes_nothing_while_silenced(repo):
  """Without a reopen there is nothing to hold the entry for."""
  dispatcher, _ = _dispatcher(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  await _mark_deleted(repo, cycle)

  await _event(repo, SignalActionEnum.FLAT, 10)
  dispatcher._settings.values[SILENT_SIGNAL] = "1"
  await dispatcher.dispatch(cycle.id)

  assert repo.logs[-1].status.value == "DELIVERED"


async def test_a_chart_is_not_attached_to_an_expired_cycle(repo, monkeypatch):
  dispatcher, telegram = _dispatcher(repo)
  cycle = await _closed_cycle(repo, dispatcher)
  cycle.expires_at = _past()

  async def find_cycle_id(**_):
    return cycle.id

  async def chart_state(view):
    return SimpleNamespace(name="exit.png", png=b"png"), {}, None

  monkeypatch.setattr(repo, "find_cycle_id", find_cycle_id, raising=False)
  monkeypatch.setattr(dispatcher._charts, "enabled", lambda: True)
  monkeypatch.setattr(dispatcher._charts, "state", chart_state)

  assert await dispatcher.attach_chart(
    symbol="XAGUSD", strategy="strat", signal_uxid="9F2C4B7E18A3D605"
  )
  assert telegram.photo_edits == []


# ── Dispatcher: collapsing an expired cycle ─────────────────────────


async def _expired_cycle(repo, dispatcher):
  cycle = await _closed_cycle(repo, dispatcher)
  cycle.expires_at = _past()
  return cycle


_LINE = "[CLOSED]Signal: 9F2C4B7E18A3D605"


async def test_collapsing_edits_the_message_down_to_one_line(repo):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _expired_cycle(repo, dispatcher)
  telegram.edited.clear()

  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.OK

  assert telegram.edited == [("-100", "101", _LINE)]
  chat = repo.chats[cycle.id]["-100"]
  assert chat.message_id == "101"
  assert chat.message == _LINE
  assert chat.telegram_state is BroadcastTelegramStateEnum.EXPIRED
  assert chat.collapsed_at is not None


async def test_collapsing_leaves_the_reply_notices_alone(repo):
  """Telegram would refuse to delete them, and they carry no levels."""
  dispatcher, telegram = _collapsing(repo)
  cycle = await _expired_cycle(repo, dispatcher)

  await dispatcher.collapse_expired_cycle(cycle.id)

  assert repo.chats[cycle.id]["-100"].notice_message_ids == ["501"]
  assert [message_id for _, message_id, _ in telegram.edited] == ["101", "101"]


async def test_collapsing_covers_every_chat_of_the_cycle(repo):
  dispatcher, telegram = _collapsing(repo, public="-100,-200")
  cycle = await _expired_cycle(repo, dispatcher)
  # The second chat has been taken out of the settings since.
  dispatcher, telegram = _collapsing(repo, telegram=telegram)
  telegram.edited.clear()

  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.OK

  assert {chat for chat, _, _ in telegram.edited} == {"-100", "-200"}


async def test_collapsing_in_a_topic_addresses_its_group(repo):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _expired_cycle(repo, dispatcher)
  row = repo.chats[cycle.id].pop("-100")
  row.chat_id = "-100_42"
  repo.chats[cycle.id]["-100_42"] = row
  telegram.edited.clear()

  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.OK

  assert {chat for chat, _, _ in telegram.edited} == {"-100"}


async def test_a_collapsed_chat_is_not_edited_a_second_night(repo):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _expired_cycle(repo, dispatcher)
  await dispatcher.collapse_expired_cycle(cycle.id)
  telegram.edited.clear()

  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.OK

  assert telegram.edited == []


async def test_a_message_deleted_by_hand_is_recorded_as_gone(repo):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _expired_cycle(repo, dispatcher)
  telegram.edit_outcomes = {"101": EditOutcome.MISSING}

  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.OK

  chat = repo.chats[cycle.id]["-100"]
  assert chat.message_id is None
  assert chat.telegram_state is BroadcastTelegramStateEnum.GONE


@pytest.mark.parametrize("reason", ["message can't be edited", "MESSAGE_ID_INVALID"])
async def test_an_edit_refusal_keeps_the_message_available_for_retry(
  repo, monkeypatch, notifier, reason
):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _expired_cycle(repo, dispatcher)
  _http(monkeypatch, status=400, json_body={"ok": False, "description": reason})
  dispatcher._delivery._notifier = notifier
  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.FAILED
  row = repo.chats[cycle.id]["-100"]
  assert row.message_id == "101"
  assert row.telegram_state is BroadcastTelegramStateEnum.ON_TELEGRAM
  assert await repo.list_expired_cycle_ids(now=_now()) == [cycle.id]

  dispatcher._delivery._notifier = telegram
  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.OK
  assert telegram.edited[-1] == ("-100", "101", _LINE)


async def test_a_failed_edit_leaves_the_chat_for_another_night(repo):
  telegram = _Telegram(edit_outcomes={"101": EditOutcome.FAILED})
  dispatcher, _ = _collapsing(repo, telegram=telegram)
  cycle = await _expired_cycle(repo, dispatcher)

  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.FAILED

  chat = repo.chats[cycle.id]["-100"]
  assert chat.message_id == "101"
  assert chat.telegram_state is BroadcastTelegramStateEnum.ON_TELEGRAM
  assert chat.collapsed_at is None


async def test_a_failed_edit_is_tried_again_the_next_night(repo):
  telegram = _Telegram(edit_outcomes={"101": EditOutcome.FAILED})
  dispatcher, _ = _collapsing(repo, telegram=telegram)
  cycle = await _expired_cycle(repo, dispatcher)
  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.FAILED

  telegram.edit_outcomes = {}
  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.OK

  assert repo.chats[cycle.id]["-100"].message == _LINE


async def test_one_chat_failing_does_not_keep_the_other(repo):
  dispatcher, telegram = _collapsing(repo, public="-100,-200")
  cycle = await _expired_cycle(repo, dispatcher)
  first, second = repo.chats[cycle.id]["-100"], repo.chats[cycle.id]["-200"]
  telegram.edit_outcomes = {first.message_id: EditOutcome.FAILED}

  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.FAILED

  assert second.collapsed_at is not None
  assert first.collapsed_at is None


async def test_a_photo_message_has_its_caption_collapsed(repo):
  """Telegram cannot turn a photo back into text, so the chart stays."""

  class Photo(_Telegram):
    async def edit_message(self, chat, message_id, text):
      await super().edit_message(chat, message_id, text)
      return EditOutcome.NOT_TEXT

  telegram = Photo()
  dispatcher, _ = _collapsing(repo, telegram=telegram)
  cycle = await _expired_cycle(repo, dispatcher)
  telegram.captions.clear()

  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.OK

  assert telegram.captions == [("-100", "101", _LINE)]
  assert repo.chats[cycle.id]["-100"].message == _LINE


async def test_a_row_that_could_not_be_marked_is_retried(repo, monkeypatch):
  dispatcher, _ = _collapsing(repo)
  cycle = await _expired_cycle(repo, dispatcher)

  async def cannot_mark(*_, **__):
    return False

  monkeypatch.setattr(repo, "mark_chat_collapsed", cannot_mark)

  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.FAILED


async def test_a_cycle_reopened_since_it_was_listed_is_left_alone(repo):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _expired_cycle(repo, dispatcher)
  cycle.status = BroadcastStatusEnum.RUNNING
  cycle.expires_at = None
  telegram.edited.clear()

  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.OK

  assert telegram.edited == []


async def test_a_cycle_reopened_halfway_keeps_its_other_message(repo):
  class Reopening(_Telegram):
    async def edit_message(self, chat, message_id, text):
      outcome = await super().edit_message(chat, message_id, text)
      cycle.status = BroadcastStatusEnum.RUNNING
      cycle.expires_at = None
      return outcome

  dispatcher, _ = _collapsing(repo, public="-100,-200")
  cycle = await _expired_cycle(repo, dispatcher)
  dispatcher, telegram = _collapsing(repo, telegram=Reopening(), public="-100,-200")

  await dispatcher.collapse_expired_cycle(cycle.id)

  assert len({chat for chat, _, _ in telegram.edited}) == 1


@pytest.mark.parametrize("parked", [False, True])
@pytest.mark.parametrize("expiry_enabled", [False, True])
async def test_a_reopen_and_close_before_delivery_edits_the_same_collapsed_message(
  repo, parked, expiry_enabled
):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _expired_cycle(repo, dispatcher)
  await dispatcher.collapse_expired_cycle(cycle.id)
  telegram.edited.clear()
  telegram.replied.clear()

  _reopen(repo, cycle)
  await _event(repo, SignalActionEnum.SL, 20)
  if expiry_enabled:
    cycle.expires_at = _future()
  else:
    dispatcher._settings.values[CLOSED_MESSAGE_EXPIRY_KEY] = "0"
  if parked:
    dispatcher._settings.values[SILENT_SIGNAL] = "1"
    await dispatcher.dispatch(cycle.id)
    assert repo.logs[-1].status.value == "PENDING"
    dispatcher._settings.values[SILENT_SIGNAL] = "0"
  await dispatcher.dispatch(cycle.id)
  await dispatcher.sweep()

  assert len(telegram.sent) == 1
  [(chat_id, message_id, body)] = telegram.edited
  assert (chat_id, message_id) == ("-100", "101")
  assert "SL" in body and "XAGUSD" in body
  assert len(telegram.replied) == (0 if parked else 2)
  chat = repo.chats[cycle.id][chat_id]
  assert chat.telegram_state is BroadcastTelegramStateEnum.ON_TELEGRAM
  assert chat.collapsed_at is None
  assert chat.delivered_seq == cycle.last_seq


async def test_a_reopened_cycle_has_its_full_body_edited_back_in(repo):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _expired_cycle(repo, dispatcher)
  await dispatcher.collapse_expired_cycle(cycle.id)
  telegram.edited.clear()

  _reopen(repo, cycle)
  await dispatcher.dispatch(cycle.id)

  assert telegram.sent == [("-100", telegram.sent[0][1])]
  assert len(telegram.edited) == 1
  assert telegram.edited[-1][2].startswith(f"{em.LONG}{em.CYCLE_RUNNING} LONG")
  chat = repo.chats[cycle.id]["-100"]
  assert chat.message_id == "101"
  assert chat.collapsed_at is None
  assert chat.telegram_state is BroadcastTelegramStateEnum.ON_TELEGRAM


async def test_a_chat_nothing_can_address_is_logged_and_left(repo, monkeypatch):
  """A stored chat id that resolves to no chat at all.

  Nothing can be edited there and no later night will change that, so the run
  says so once and moves on; only an operator fixing the setting can help.
  """
  warnings: list[tuple] = []
  monkeypatch.setattr(bc.log, "warning", lambda *args, **_: warnings.append(args))
  dispatcher, telegram = _collapsing(repo)
  cycle = await _expired_cycle(repo, dispatcher)
  row = repo.chats[cycle.id].pop("-100")
  row.chat_id = ""
  repo.chats[cycle.id][""] = row
  telegram.edited.clear()

  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.OK

  assert telegram.edited == []
  assert len(warnings) == 1


async def test_a_cycle_that_cannot_be_loaded_is_retried(repo):
  dispatcher, telegram = _collapsing(repo)

  outcome = await dispatcher.collapse_expired_cycle(uuid.uuid4())

  assert outcome is CollapseOutcome.FAILED
  assert telegram.edited == []


async def test_collapsing_waits_for_a_delivery_of_the_same_cycle(repo):
  dispatcher, telegram = _collapsing(repo)
  cycle = await _expired_cycle(repo, dispatcher)
  telegram.edited.clear()

  async with dispatcher._cycle_lock(cycle.id):
    collapse = asyncio.create_task(dispatcher.collapse_expired_cycle(cycle.id))
    for _ in range(5):
      await asyncio.sleep(0)
    assert telegram.edited == []

  assert await collapse is CollapseOutcome.OK


async def test_the_private_chats_are_never_collapsed(repo):
  """The operator's own record of the trade stays whole.

  It is what ``/signal`` and ``/admin_signal`` lead a reader back to, and an
  edit cannot be undone. Only the public channel is cleared.
  """
  dispatcher, telegram = _dispatcher(repo, public="-200")
  cycle = await _expired_cycle(repo, dispatcher)
  telegram.edited.clear()

  assert await dispatcher.collapse_expired_cycle(cycle.id) is CollapseOutcome.OK

  assert [chat for chat, _, _ in telegram.edited] == ["-200"]
  private = repo.chats[cycle.id]["-100"]
  assert private.telegram_state is BroadcastTelegramStateEnum.ON_TELEGRAM
  assert private.collapsed_at is None
  assert "XAGUSD" in private.message


async def test_a_late_event_past_the_deadline_collapses_only_the_public_chat(repo):
  """A delivery collapses exactly what a collapse would: the public copy.

  An event can land after the deadline has passed — a worker reporting the
  close, a reopen, a TP the strategy sent late — and that delivery renders the
  cycle collapsed rather than putting the trade back up in the channel. The
  private chat is not part of that: it keeps the whole trade, the same as when
  the nightly job does the collapsing.
  """
  dispatcher, telegram = _dispatcher(repo, public="-200")
  cycle = await _event(repo, SignalActionEnum.LONG, 0)
  cycle.expires_at = None
  await dispatcher.dispatch(cycle.id)
  telegram.edited.clear()
  telegram.replied.clear()

  late = await _event(repo, SignalActionEnum.SL, 5, price=41.488)
  late.expires_at = _past()
  await dispatcher.dispatch(late.id)

  assert ("-200", "102", _LINE) in telegram.edited
  assert (
    repo.chats[cycle.id]["-200"].telegram_state is BroadcastTelegramStateEnum.EXPIRED
  )
  assert await repo.list_expired_cycle_ids(now=_now()) == []
  private = repo.chats[cycle.id]["-100"]
  assert private.message != _LINE
  assert "XAGUSD" in private.message
  assert "SL" in private.message
  assert private.collapsed_at is None
  # Past the deadline the cycle is only corrected, never announced again.
  assert telegram.replied == []


async def test_a_photo_past_the_deadline_collapses_only_the_public_caption(
  repo, monkeypatch
):
  """The caption path cuts down the same copy the text path does.

  A legacy message carrying a chart is a photo, so its body is a caption and
  the collapsed line goes out through ``editMessageCaption``. The private copy
  keeps the trade there too — the audience, not the kind of message, is what
  decides.
  """
  dispatcher, telegram = _dispatcher(repo, public="-200")
  cycle = await _event(repo, SignalActionEnum.LONG, 0)
  cycle.expires_at = None
  await dispatcher.dispatch(cycle.id)

  async def chart_state(view):
    # Both messages already carry the latest chart, so the edit is the caption.
    attached = {"-100": "entry.png", "-200": "entry.png"}
    return ChartImage(name="entry.png", png=b"png"), attached, None

  monkeypatch.setattr(dispatcher._charts, "enabled", lambda: True)
  monkeypatch.setattr(dispatcher._charts, "state", chart_state)

  late = await _event(repo, SignalActionEnum.TP2, 5, price=44.233)
  late.expires_at = _past()
  await dispatcher.dispatch(late.id)

  captions = {chat: text for chat, _, text in telegram.captions}
  assert captions["-200"] == _LINE
  assert captions["-100"] != _LINE
  assert "XAGUSD" in captions["-100"]


async def test_a_cycle_whose_only_full_message_is_private_is_not_listed(repo):
  """Nothing is left to collapse, so the nightly query must let it go.

  Listed, it would come back every night for ever: the private row never leaves
  the state the query looks for.
  """
  dispatcher, _ = _dispatcher(repo, public="-200")
  cycle = await _expired_cycle(repo, dispatcher)

  await dispatcher.collapse_expired_cycle(cycle.id)

  assert await repo.list_expired_cycle_ids(now=_now()) == []


async def test_collapsing_paces_its_calls_without_holding_the_cycle_lock(
  repo, monkeypatch
):
  dispatcher, _ = _collapsing(repo, public="-100,-200")
  cycle = await _expired_cycle(repo, dispatcher)
  pauses: list[tuple[float, bool]] = []

  async def fake_sleep(seconds):
    pauses.append((seconds, str(cycle.id) in dispatcher._locks))

  monkeypatch.setattr(bs.asyncio, "sleep", fake_sleep)

  await dispatcher.collapse_expired_cycle(cycle.id, pause_seconds=1.5)

  # One pause per Telegram call, and the cycle's lock free in every one.
  assert pauses == [(1.5, False)] * 2


# ── Notifier: the reply notice's id ─────────────────────────────────


def _http(monkeypatch, *, status: int = 200, json_body=None, raises=None) -> list:
  calls: list[tuple[str, dict]] = []

  def handler(request: httpx.Request) -> httpx.Response:
    import json

    calls.append((str(request.url), json.loads(request.content)))
    if raises is not None:
      raise raises
    return httpx.Response(status, json=json_body if json_body is not None else {})

  real_client = httpx.AsyncClient
  monkeypatch.setattr(
    httpx,
    "AsyncClient",
    lambda **_: real_client(transport=httpx.MockTransport(handler)),
  )
  return calls


@pytest.fixture
def notifier(monkeypatch) -> BroadcastNotifier:
  monkeypatch.setattr(ns.settings.telegram, "ENABLED", True)
  monkeypatch.setattr(ns.settings.telegram, "BOT_TOKEN", "tok")
  return BroadcastNotifier()


async def test_send_reply_hands_back_the_notices_id(monkeypatch, notifier):
  _http(monkeypatch, json_body={"ok": True, "result": {"message_id": 4242}})

  result = await notifier.send_reply(ChatTarget("-100111"), "42", "TP2")

  assert result == SendResult(SendOutcome.OK, "4242")


async def test_send_reply_without_an_id_is_still_ok(monkeypatch, notifier):
  _http(monkeypatch, json_body={"ok": True})

  result = await notifier.send_reply(ChatTarget("-100111"), "42", "TP2")

  assert result == SendResult(SendOutcome.OK, None)


# ── The nightly job ─────────────────────────────────────────────────


@pytest.mark.parametrize(
  ("now", "offset", "expected"),
  [
    # 10:00 UTC is 17:00 in UTC+7: the next local midnight is 17:00 UTC.
    ("2026-03-10T10:00", 7, "2026-03-10T17:00"),
    # 18:00 UTC is already 01:00 the next day in UTC+7.
    ("2026-03-10T18:00", 7, "2026-03-11T17:00"),
    # Exactly midnight schedules the following one.
    ("2026-03-10T17:00", 7, "2026-03-11T17:00"),
    ("2026-03-10T10:00", 0, "2026-03-11T00:00"),
    ("2026-03-10T03:00", -5, "2026-03-10T05:00"),
    ("2026-03-10T18:00", 5.5, "2026-03-10T18:30"),
    ("2026-12-31T20:00", 7, "2027-01-01T17:00"),
  ],
)
def test_next_midnight_is_in_the_notification_timezone(now, offset, expected):
  def utc(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)

  assert next_midnight(utc(now), offset) == utc(expected)


class _ExpiredCycles:
  def __init__(self, ids):
    self.ids = list(ids)
    self.queries: list[datetime] = []

  async def list_expired_cycle_ids(self, *, now):
    self.queries.append(now)
    return list(self.ids)


class _Collapser:
  def __init__(
    self,
    outcomes: dict | None = None,
    fail: set | None = None,
    unaddressable: set | None = None,
  ):
    self.calls: list[uuid.UUID] = []
    self.outcomes = outcomes or {}
    self.fail = fail or set()
    #: Cycles the dispatcher reports as held in a chat it cannot address.
    self.unaddressable = unaddressable or set()

  async def collapse_expired_cycle(self, cycle_id, *, pause_seconds=0.0, stuck=None):
    self.calls.append(cycle_id)
    if cycle_id in self.unaddressable and stuck is not None:
      stuck.add(cycle_id)
    if cycle_id in self.fail:
      raise RuntimeError("boom")
    return self.outcomes.get(cycle_id, CollapseOutcome.OK)


@pytest.fixture
def telegram_on(monkeypatch):
  monkeypatch.setattr(job_module.settings.telegram, "ENABLED", True)


def _job(cycles, collapser, settings_repo=None, **kwargs) -> BroadcastExpiryJob:
  return BroadcastExpiryJob(
    repository=cycles,
    setting_repository=settings_repo or _Settings(),
    dispatcher=collapser,
    pause_seconds=0,
    pass_gap_seconds=0.001,
    **kwargs,
  )


async def test_a_run_collapses_every_due_cycle(telegram_on):
  ids = [uuid.uuid4(), uuid.uuid4()]
  cycles, collapser = _ExpiredCycles(ids), _Collapser()
  now = _now()

  left = await _job(cycles, collapser, clock=lambda: now).run_once()

  assert left == 0
  assert collapser.calls == ids
  assert cycles.queries == [now]


async def test_a_run_counts_what_is_worth_another_pass(telegram_on):
  stuck, broken, fine = (uuid.uuid4() for _ in range(3))
  collapser = _Collapser(outcomes={stuck: CollapseOutcome.FAILED}, fail={broken})

  cycles = _ExpiredCycles([stuck, broken, fine])
  left = await _job(cycles, collapser).run_once()

  assert left == 2
  assert collapser.calls == [stuck, broken, fine]


async def test_a_stuck_cycle_is_tried_again_the_same_night(telegram_on):
  stuck = uuid.uuid4()
  collapser = _Collapser(outcomes={stuck: CollapseOutcome.FAILED})

  await _job(_ExpiredCycles([stuck]), collapser).run_night()

  assert collapser.calls.count(stuck) == job_module.PASSES_PER_NIGHT


async def test_a_disabled_feature_collapses_nothing(telegram_on):
  cycles, collapser = _ExpiredCycles([uuid.uuid4()]), _Collapser()
  settings_repo = _Settings(**{CLOSED_MESSAGE_EXPIRY_KEY: "0"})

  assert await _job(cycles, collapser, settings_repo).run_once() == 0

  assert cycles.queries == []
  assert collapser.calls == []


async def test_nothing_runs_while_telegram_is_disabled(monkeypatch):
  monkeypatch.setattr(job_module.settings.telegram, "ENABLED", False)
  cycles, collapser = _ExpiredCycles([uuid.uuid4()]), _Collapser()

  assert await _job(cycles, collapser).run_once() == 0

  assert cycles.queries == []


async def test_an_unreadable_switch_collapses_nothing(telegram_on):
  cycles, collapser = _ExpiredCycles([uuid.uuid4()]), _Collapser()
  settings_repo = _Settings()
  settings_repo.fail = True

  with pytest.raises(RuntimeError, match="db down"):
    await _job(cycles, collapser, settings_repo).run_once()

  assert collapser.calls == []


async def test_switching_the_feature_off_stops_a_run_in_progress(telegram_on):
  settings_repo = _Settings()

  class SwitchingOff(_Collapser):
    async def collapse_expired_cycle(self, cycle_id, **options):
      settings_repo.values[CLOSED_MESSAGE_EXPIRY_KEY] = "0"
      return await super().collapse_expired_cycle(cycle_id, **options)

  collapser = SwitchingOff()
  ids = [uuid.uuid4(), uuid.uuid4()]

  await _job(_ExpiredCycles(ids), collapser, settings_repo).run_once()

  assert collapser.calls == ids[:1]


async def test_a_night_stops_after_the_pass_that_finishes(telegram_on, monkeypatch):
  job = _job(_ExpiredCycles([]), _Collapser())
  left = iter([2, 0, 5])
  passes: list[int] = []

  async def run_once():
    passes.append(next(left))
    return passes[-1]

  monkeypatch.setattr(job, "run_once", run_once)

  await job.run_night()

  assert passes == [2, 0]


async def test_a_night_gives_up_after_its_passes(telegram_on, monkeypatch):
  job = _job(_ExpiredCycles([]), _Collapser())
  passes: list[int] = []

  async def run_once():
    passes.append(1)
    return 1

  monkeypatch.setattr(job, "run_once", run_once)

  await job.run_night()

  assert len(passes) == job_module.PASSES_PER_NIGHT


class _Clock:
  def __init__(self, now: datetime):
    self.now = now

  def __call__(self) -> datetime:
    return self.now


async def test_the_loop_runs_at_midnight_and_not_before(monkeypatch):
  clock = _Clock(datetime(2026, 3, 10, 16, 0, tzinfo=timezone.utc))
  settings_repo = _Settings(**{NOTIFICATION_TIMEZONE_KEY: "7"})
  job = _job(_ExpiredCycles([]), _Collapser(), settings_repo, clock=clock)
  runs: list[datetime] = []
  sleeps: list[float] = []

  async def run_night():
    runs.append(clock.now)

  async def sleep(seconds):
    sleeps.append(seconds)
    clock.now += timedelta(seconds=seconds)
    # Stop once a full day has been walked past the first midnight.
    if clock.now > datetime(2026, 3, 11, 16, 0, tzinfo=timezone.utc):
      job._stop.set()
      return True
    return False

  monkeypatch.setattr(job, "run_night", run_night)
  monkeypatch.setattr(job, "_sleep", sleep)

  await job._run()

  assert runs == [datetime(2026, 3, 10, 17, 0, tzinfo=timezone.utc)]
  assert max(sleeps) <= job_module.RECHECK_SECONDS


async def test_the_loop_follows_a_changed_timezone(monkeypatch):
  clock = _Clock(datetime(2026, 3, 10, 10, 0, tzinfo=timezone.utc))
  settings_repo = _Settings(**{NOTIFICATION_TIMEZONE_KEY: "7"})
  job = _job(_ExpiredCycles([]), _Collapser(), settings_repo, clock=clock)
  runs: list[datetime] = []

  async def run_night():
    runs.append(clock.now)
    job._stop.set()

  async def sleep(seconds):
    clock.now += timedelta(seconds=seconds)
    settings_repo.values[NOTIFICATION_TIMEZONE_KEY] = "0"
    return False

  monkeypatch.setattr(job, "run_night", run_night)
  monkeypatch.setattr(job, "_sleep", sleep)

  await job._run()

  # 00:00 UTC, not the 17:00 UTC the timezone at startup pointed at.
  assert len(runs) == 1
  assert (runs[0].hour, runs[0].day) == (0, 11)


async def test_a_timezone_change_past_the_new_midnight_still_runs_tonight(
  monkeypatch,
):
  clock = _Clock(datetime(2026, 3, 10, 10, 0, tzinfo=timezone.utc))
  settings_repo = _Settings(**{NOTIFICATION_TIMEZONE_KEY: "7"})
  job = _job(_ExpiredCycles([]), _Collapser(), settings_repo, clock=clock)
  runs: list[datetime] = []
  change_at = datetime(2026, 3, 10, 16, 30, tzinfo=timezone.utc)

  async def run_night():
    runs.append(clock.now)
    job._stop.set()

  async def sleep(seconds):
    clock.now += timedelta(seconds=seconds)
    if clock.now >= change_at:
      # 23:30 in UTC+7, and already 00:30 in UTC+8.
      settings_repo.values[NOTIFICATION_TIMEZONE_KEY] = "8"
    return False

  monkeypatch.setattr(job, "run_night", run_night)
  monkeypatch.setattr(job, "_sleep", sleep)

  await job._run()

  assert runs == [change_at]


async def test_a_night_that_failed_is_tried_again(monkeypatch):
  clock = _Clock(datetime(2026, 3, 10, 16, 59, tzinfo=timezone.utc))
  settings_repo = _Settings(**{NOTIFICATION_TIMEZONE_KEY: "7"})
  job = _job(_ExpiredCycles([]), _Collapser(), settings_repo, clock=clock)
  runs: list[datetime] = []

  async def run_night():
    runs.append(clock.now)
    if len(runs) == 1:
      raise RuntimeError("db down")
    job._stop.set()

  async def sleep(seconds):
    clock.now += timedelta(seconds=seconds)
    return False

  monkeypatch.setattr(job, "run_night", run_night)
  monkeypatch.setattr(job, "_sleep", sleep)

  await job._run()

  assert runs == [
    datetime(2026, 3, 10, 17, 0, tzinfo=timezone.utc),
    datetime(2026, 3, 10, 17, 10, tzinfo=timezone.utc),
  ]


async def test_stop_cancels_a_collapse_that_does_not_finish(telegram_on):
  started = asyncio.Event()

  class Stuck(_Collapser):
    async def collapse_expired_cycle(self, cycle_id, **options):
      started.set()
      await asyncio.Event().wait()

  times = iter([datetime(2026, 3, 10, 16, 59, tzinfo=timezone.utc)])

  def clock() -> datetime:
    return next(times, datetime(2026, 3, 10, 17, 1, tzinfo=timezone.utc))

  job = _job(
    _ExpiredCycles([uuid.uuid4()]), Stuck(), clock=clock, stop_timeout_seconds=0.05
  )
  await job.start()
  await asyncio.wait_for(started.wait(), timeout=5)

  await asyncio.wait_for(job.stop(), timeout=2)

  assert job._task is None


async def test_stop_ends_a_job_that_is_waiting_for_midnight():
  job = _job(_ExpiredCycles([]), _Collapser())

  await job.start()
  await asyncio.sleep(0)
  await asyncio.wait_for(job.stop(), timeout=1)

  assert job._task is None
