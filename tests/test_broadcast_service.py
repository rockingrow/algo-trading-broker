"""Tests for the signal-cycle broadcast (broker.services.broadcast_service).

The feature has two halves and they are tested as such:

* the **writer** (``SignalBroadcastService``) only touches the database — a
  signal or a worker's TRADE report records a change and appends a write-log
  entry, and never calls Telegram;
* the **dispatcher** (``BroadcastDispatcher``) reads that log back and edits the
  one message each chat holds for the trade.

The fake repository below keeps the same invariants the real one does (a
per-cycle ``last_seq``, a pending/sending/delivered log, per-chat
``delivered_seq``) so the tests exercise the real sequencing rules rather than a
simplified model of them.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from broker.constants import (
  NOTIFICATION_INCLUDE_SIGNAL_RAW,
  NOTIFICATION_TIMEZONE_KEY,
  PRIVATE_REPLY_NOTIFY_KEY,
  PUBLIC_BROADCAST_CHAT_IDS_KEY,
  PUBLIC_REPLY_NOTIFY_KEY,
  SILENT_SIGNAL,
)
from broker.domain.broadcast_status import merge_status, status_for_action
from broker.helpers import emoji_constants as em
from broker.helpers.closed_body import is_closed_body
from broker.interfaces import BroadcastCycleView
from broker.interfaces.db_protocol import TelegramMessageCount
from broker.schemas.account_schema import MarketTypeEnum
from broker.schemas.core import (
  BroadcastAudienceEnum,
  BroadcastLogKindEnum,
  BroadcastLogStatusEnum,
  BroadcastStatusEnum,
  BroadcastTelegramStateEnum,
  SignalActionEnum,
)
from broker.schemas.trade_event_schema import PositionEvent
from broker.schemas.trade_schema import TradeStatusEnum
from broker.schemas.webhook_schema import (
  IndicatorsSchema,
  InputsSchema,
  PositionSchema,
  WebhookPayload,
)
from broker.services import broadcast_chat_delivery as bd
from broker.services import broadcast_service as bs
from broker.services.broadcast_dispatcher import BroadcastDispatcher
from broker.services.broadcast_service import (
  BroadcastRecordError,
  SignalBroadcastService,
  build_broadcast_event,
)
from broker.services.notification_service import EditOutcome, SendOutcome


@pytest.fixture(autouse=True)
def telegram_on(monkeypatch):
  """The writer records nothing while Telegram is switched off."""
  monkeypatch.setattr(bs.settings.telegram, "ENABLED", True)


# ── Fakes ───────────────────────────────────────────────────────────


class FakeBroadcastRepository:
  """In-memory stand-in keyed the same way the tables are."""

  def __init__(self):
    self.cycles: dict[tuple[str, str], SimpleNamespace] = {}
    self.by_id: dict[uuid.UUID, SimpleNamespace] = {}
    self.chats: dict[uuid.UUID, dict[str, SimpleNamespace]] = {}
    self.workers: dict[uuid.UUID, dict[str, SimpleNamespace]] = {}
    self.logs: list[SimpleNamespace] = []
    self.marked: list[uuid.UUID] = []
    self.fail_record = False
    self.fail_close = False
    self.fail_worker = False
    self.closed_prices: list = []
    self.close_calls: list[dict] = []

  # -- writers --
  def _append_log(self, cycle, kind, payload) -> None:
    cycle.last_seq += 1
    self.logs.append(
      SimpleNamespace(
        id=uuid.uuid4(),
        broadcast_message_id=cycle.id,
        seq=cycle.last_seq,
        kind=kind,
        payload=payload,
        status=BroadcastLogStatusEnum.PENDING,
        attempts=0,
        last_error=None,
      )
    )

  async def record_event(
    self, *, strategy, signal_uxid, symbol, timeframe, action, event
  ):
    if self.fail_record:
      return None
    key = (symbol, strategy, signal_uxid)
    cycle = self.cycles.get(key)
    incoming = status_for_action(action)
    if cycle is None:
      cycle = SimpleNamespace(
        id=uuid.uuid4(),
        strategy=strategy,
        signal_uxid=signal_uxid,
        symbol=symbol,
        timeframe=timeframe,
        actions=action.value,
        latest_action=action,
        status=incoming,
        events=[event],
        last_seq=0,
        createdAt=datetime.now(timezone.utc),
        cleaned_at=None,
      )
      self.cycles[key] = cycle
      self.by_id[cycle.id] = cycle
      self.chats[cycle.id] = {}
      self.workers[cycle.id] = {}
      self._append_log(cycle, BroadcastLogKindEnum.SIGNAL, event)
      return cycle

    last = cycle.events[-1] if cycle.events else {}
    if (last.get("action"), last.get("timestamp")) == (
      event.get("action"),
      event.get("timestamp"),
    ):
      return cycle  # replay

    cycle.events = list(cycle.events) + [event]
    cycle.actions = f"{cycle.actions},{action.value}"
    cycle.latest_action = action
    cycle.status = merge_status(cycle.status, incoming)
    self._append_log(cycle, BroadcastLogKindEnum.SIGNAL, event)
    return cycle

  async def record_worker_execution(
    self,
    *,
    symbol,
    strategy,
    signal_uxid,
    worker_id,
    account_id,
    market,
    gateway,
    latest_status,
    latest_action=None,
    reject_reason=None,
    event_at=None,
    closed_price=None,
  ):
    if self.fail_worker:
      raise RuntimeError("db down")
    self.closed_prices.append(closed_price)
    cycle = self.cycles.get((symbol, strategy, signal_uxid))
    if cycle is None:
      return None
    workers = self.workers.setdefault(cycle.id, {})
    worker = workers.get(worker_id)
    if worker is not None and (worker.latest_status, worker.latest_action) == (
      latest_status,
      latest_action,
    ):
      return cycle
    workers[worker_id] = SimpleNamespace(
      worker_id=worker_id,
      account_id=account_id,
      market=market,
      gateway=gateway,
      latest_status=latest_status,
      latest_action=latest_action,
      reject_reason=reject_reason,
    )
    self._append_log(
      cycle,
      BroadcastLogKindEnum.EXECUTION,
      {
        "worker_id": worker_id,
        "status": getattr(latest_status, "value", latest_status),
      },
    )
    return cycle

  async def close_open_cycles(
    self,
    *,
    event,
    strategy=None,
    symbol=None,
    account_id=None,
    market=None,
    gateway=None,
    single_cycle=False,
  ):
    self.close_calls.append(
      dict(
        event=event,
        strategy=strategy,
        symbol=symbol,
        account_id=account_id,
        market=market,
        gateway=gateway,
        single_cycle=single_cycle,
      )
    )
    if self.fail_close:
      raise RuntimeError("db down")

    def in_scope(worker):
      return (
        (account_id is None or worker.account_id == account_id)
        and (market is None or worker.market == market)
        and (gateway is None or worker.gateway == gateway)
      )

    matched = []
    for cycle in self.cycles.values():
      if cycle.status not in (BroadcastStatusEnum.RUNNING, BroadcastStatusEnum.TP1):
        continue
      if strategy and cycle.strategy != strategy:
        continue
      if symbol and cycle.symbol != symbol:
        continue
      if account_id is not None or market is not None or gateway is not None:
        workers = list(self.workers.get(cycle.id, {}).values())
        took_it = any(
          in_scope(w) and w.latest_status != TradeStatusEnum.REJECTED for w in workers
        )
        held_by_other = any(
          not in_scope(w)
          and w.latest_status
          in (TradeStatusEnum.OPENED, TradeStatusEnum.PARTIALLY_CLOSED)
          for w in workers
        )
        if not took_it or held_by_other:
          continue
      matched.append(cycle)
    if single_cycle and len(matched) > 1:
      return []
    for cycle in matched:
      cycle.events = list(cycle.events) + [dict(event)]
      cycle.actions = f"{cycle.actions},FLAT"
      cycle.latest_action = SignalActionEnum.FLAT
      cycle.status = merge_status(
        cycle.status, status_for_action(SignalActionEnum.FLAT)
      )
      self._append_log(cycle, BroadcastLogKindEnum.SIGNAL, event)
    return matched

  # -- dispatcher side --
  async def claim_pending_logs(self, broadcast_message_id, *, max_attempts):
    claimed = [
      entry
      for entry in self.logs
      if entry.broadcast_message_id == broadcast_message_id
      and entry.status == BroadcastLogStatusEnum.PENDING
      and entry.attempts < max_attempts
    ]
    for entry in claimed:
      entry.status = BroadcastLogStatusEnum.SENDING
      entry.attempts += 1
    return sorted(claimed, key=lambda e: e.seq)

  async def finish_logs(self, log_ids, *, delivered, error=None, max_attempts=None):
    for entry in self.logs:
      if entry.id not in log_ids:
        continue
      if delivered:
        entry.status = BroadcastLogStatusEnum.DELIVERED
        continue
      entry.last_error = error
      entry.status = (
        BroadcastLogStatusEnum.FAILED
        if max_attempts is not None and entry.attempts >= max_attempts
        else BroadcastLogStatusEnum.PENDING
      )
    return True

  async def defer_logs(self, log_ids, *, reason):
    for entry in self.logs:
      if entry.id not in log_ids:
        continue
      entry.status = BroadcastLogStatusEnum.PENDING
      entry.attempts = max(0, entry.attempts - 1)
      entry.last_error = reason
    return True

  async def list_cycles_with_pending_logs(
    self, *, max_attempts, stale_after_seconds, limit=50
  ):
    ids = [
      entry.broadcast_message_id
      for entry in self.logs
      if entry.status == BroadcastLogStatusEnum.PENDING
      and entry.attempts < max_attempts
    ]
    return list(dict.fromkeys(ids))[:limit]

  async def reclaim_stale_logs(self, *, stale_after_seconds):
    return 0

  async def load_cycle(self, broadcast_message_id):
    cycle = self.by_id.get(broadcast_message_id)
    if cycle is None:
      return None
    return BroadcastCycleView(
      message=cycle,
      chats=list(self.chats.get(cycle.id, {}).values()),
      workers=list(self.workers.get(cycle.id, {}).values()),
    )

  async def upsert_chat(
    self,
    broadcast_message_id,
    *,
    audience,
    chat_id,
    message_id,
    message,
    delivered_seq=None,
    notified_event_count=None,
    last_error=None,
    notice_message_ids=None,
  ):
    rows = self.chats.setdefault(broadcast_message_id, {})
    row = rows.get(chat_id)
    if row is None:
      rows[chat_id] = SimpleNamespace(
        audience=audience,
        chat_id=chat_id,
        message_id=message_id,
        message=message,
        delivered_seq=delivered_seq or 0,
        notified_event_count=notified_event_count,
        notice_message_ids=list(notice_message_ids or []),
        telegram_state=(
          BroadcastTelegramStateEnum.ON_TELEGRAM
          if message_id
          else BroadcastTelegramStateEnum.UNCONFIRMED
          if delivered_seq
          else BroadcastTelegramStateEnum.NOT_SENT
        ),
        collapsed_at=None,
        last_error=last_error,
      )
      return True
    row.audience = audience
    if message_id is not None:
      row.message_id = message_id
      row.telegram_state = BroadcastTelegramStateEnum.ON_TELEGRAM
    elif delivered_seq is not None and row.message_id is None:
      row.telegram_state = BroadcastTelegramStateEnum.UNCONFIRMED
    if message_id is not None or delivered_seq is not None:
      row.collapsed_at = None
    if notice_message_ids:
      row.notice_message_ids = [*row.notice_message_ids, *notice_message_ids]
    if message is not None:
      row.message = message
    if delivered_seq is not None and delivered_seq > row.delivered_seq:
      row.delivered_seq = delivered_seq
    if notified_event_count is not None and notified_event_count > (
      row.notified_event_count or 0
    ):
      row.notified_event_count = notified_event_count
    row.last_error = last_error
    return True

  async def mark_broadcast(self, broadcast_message_id):
    self.marked.append(broadcast_message_id)
    return True

  # -- expiry --
  async def mark_chat_collapsed(
    self,
    broadcast_message_id,
    *,
    chat_id,
    collapsed_at,
    state,
    message,
    event_count,
    delivered_seq,
  ):
    row = self.chats.get(broadcast_message_id, {}).get(chat_id)
    if row is None:
      return False
    row.message = message
    row.collapsed_at = collapsed_at
    row.notified_event_count = max(row.notified_event_count or 0, event_count)
    row.delivered_seq = max(row.delivered_seq or 0, delivered_seq)
    if row.telegram_state != BroadcastTelegramStateEnum.CLEANED:
      row.telegram_state = state
    row.last_error = None
    return True

  async def mark_chat_message_gone(self, broadcast_message_id, *, chat_id):
    row = self.chats.get(broadcast_message_id, {}).get(chat_id)
    if row is None:
      return False
    row.message_id = None
    if row.telegram_state != BroadcastTelegramStateEnum.CLEANED:
      row.telegram_state = BroadcastTelegramStateEnum.GONE
    return True

  # -- clean runs --
  async def mark_cycle_cleaning(self, broadcast_message_id, *, cleaned_at):
    cycle = self.by_id.get(broadcast_message_id)
    if cycle is None:
      return False
    if getattr(cycle, "cleaned_at", None) is None:
      cycle.cleaned_at = cleaned_at
    return True

  async def list_expired_cycle_ids(self, *, now):
    return [
      cycle.id
      for cycle in self.by_id.values()
      if cycle.status == BroadcastStatusEnum.CLOSED
      and getattr(cycle, "expires_at", None) is not None
      and cycle.expires_at <= now
      and any(_shows_in_full(row) for row in self.chats.get(cycle.id, {}).values())
    ]

  async def list_cycle_ids_to_collapse(
    self, *, statuses, created_before=None, limit=None
  ):
    found = [
      cycle.id
      for cycle in self.by_id.values()
      if cycle.status in statuses
      and (created_before is None or cycle.createdAt <= created_before)
      and any(_shows_in_full(row) for row in self.chats.get(cycle.id, {}).values())
    ]
    return found if limit is None else found[:limit]

  async def count_full_messages(self):
    counts = {}
    for cycle in self.by_id.values():
      rows = list(self.chats.get(cycle.id, {}).values())
      messages = sum(_shows_in_full(row) for row in rows)
      unconfirmed = sum(
        row.telegram_state == BroadcastTelegramStateEnum.UNCONFIRMED for row in rows
      )
      if not messages and not unconfirmed:
        continue
      before = counts.get(cycle.status, TelegramMessageCount())
      counts[cycle.status] = TelegramMessageCount(
        trades=before.trades + bool(messages),
        messages=before.messages + messages,
        unconfirmed=before.unconfirmed + unconfirmed,
      )
    return counts


def _shows_in_full(row) -> bool:
  """A chat row a collapse may still cut down: public, posted, not collapsed.

  Mirrors ``_chat_has_full_message`` in the repository (and
  ``is_collapsible_chat`` in the domain): a private chat keeps the whole trade
  for ever, so it is never listed and never counted.
  """
  return (
    row.audience == BroadcastAudienceEnum.PUBLIC
    and bool(row.message_id)
    and row.telegram_state
    not in (
      BroadcastTelegramStateEnum.EXPIRED,
      BroadcastTelegramStateEnum.CLEANED,
    )
  )


class FakeTelegram:
  """Records sends and edits; ``edit_outcome`` drives the edit result."""

  def __init__(
    self,
    edit_outcome: EditOutcome = EditOutcome.OK,
    send_ok: bool = True,
    enabled: bool = True,
    reply_outcome: SendOutcome = SendOutcome.OK,
  ):
    self.sent: list[tuple[str, str]] = []
    self.edited: list[tuple[str, str, str]] = []
    # (chat id, message replied to, body) of every update notice.
    self.replied: list[tuple[str, str, str]] = []
    self.edit_outcome = edit_outcome
    self.send_ok = send_ok
    self.enabled = enabled
    self.reply_outcome = reply_outcome
    self._next_id = 100

  async def send_and_get_message_id(self, chat, text):
    # BroadcastNotifier hands us a ChatTarget so it can also carry the
    # supergroup-topic id — the tests only ever address plain chats, so we
    # keep asserting on ``chat.chat_id`` for readability.
    self.sent.append((chat.chat_id, text))
    if not self.send_ok:
      return None
    self._next_id += 1
    return str(self._next_id)

  async def edit_message(self, chat, message_id, text):
    self.edited.append((chat.chat_id, message_id, text))
    return self.edit_outcome

  async def reply_message(self, chat, reply_to_message_id, text):
    self.replied.append((chat.chat_id, reply_to_message_id, text))
    return self.reply_outcome


class FakeListener:
  """Stands in for the Postgres LISTEN connection."""

  def __init__(self):
    self.started = False
    self.stopped = False

  async def start(self):
    self.started = True

  async def stop(self):
    self.stopped = True


class FakeSettingRepository:
  def __init__(self, **values):
    self.values = dict(values)

  async def get(self, key):
    return self.values.get(key)

  async def get_many(self, keys):
    return {k: v for k, v in self.values.items() if k in keys}

  async def set(self, key, value):
    self.values[key] = value
    return True


class FakeSignalRepository:
  """Only ``get_by_id`` matters here: it is how a TRADE event finds its cycle."""

  def __init__(self, rows: dict | None = None, *, fail: bool = False):
    self.rows = rows if rows is not None else {}
    self.lookups: list[str] = []
    self.raise_on_error: list[bool] = []
    self.fail = fail

  async def get_by_id(self, signal_id, *, raise_on_error=False):
    self.lookups.append(signal_id)
    self.raise_on_error.append(raise_on_error)
    if self.fail:
      raise RuntimeError("db down")
    return self.rows.get(signal_id)


def _payload(action=SignalActionEnum.LONG, uxid="9F2C4B7E18A3D605", **overrides):
  base = dict(
    strategy="strat",
    symbol="XAUUSD",
    timeframe="60",
    timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc),
    signal_uxid=uxid,
    position=PositionSchema(action=action, price=100.0, quantity=1.0, sl=95.0),
    token="secret",
  )
  base.update(overrides)
  return WebhookPayload(**base)


def _trade_event(**overrides) -> PositionEvent:
  base = dict(
    event="CREATED",
    market="FOREX",
    strategy="strat",
    id=1,
    # A worker echoes back the per-signal id it was given on the SIGNAL
    # payload; the broker reads that row to find the cycle behind it.
    signal_id="sig-1",
    ref_source_id="r1",
    ref_id="r1",
    symbol="XAUUSD",
    action="LONG",
    volume=0.1,
    opened_price=100.0,
    status="OPENED",
    account_id="12345678",
    gateway="MT5",
  )
  base.update(overrides)
  return PositionEvent(**base)


def _signal_row(strategy="strat", uxid="9F2C4B7E18A3D605", symbol="XAUUSD"):
  return SimpleNamespace(strategy=strategy, signal_uxid=uxid, symbol=symbol)


def _writer(repo=None, signals=None):
  repo = repo if repo is not None else FakeBroadcastRepository()
  return (
    SignalBroadcastService(
      repository=repo,
      signal_repository=signals
      if signals is not None
      else FakeSignalRepository({"sig-1": _signal_row()}),
    ),
    repo,
  )


def _dispatcher(
  repo, *, private=("-100",), public="", telegram=None, settings_values=None
):
  channel = telegram or FakeTelegram()
  values = dict(settings_values or {})
  values.setdefault(PUBLIC_BROADCAST_CHAT_IDS_KEY, public)
  dispatcher = BroadcastDispatcher(
    repository=repo,
    setting_repository=FakeSettingRepository(**values),
    notifier=channel,
    listener=FakeListener(),
    private_chat_ids=list(private),
  )
  return dispatcher, channel


async def _run(payload, repo=None, **dispatcher_kwargs):
  """Record a signal and immediately dispatch its cycle."""
  writer, repo = _writer(repo)
  await writer.broadcast(payload)
  cycle = repo.cycles[(payload.symbol, payload.strategy, payload.signal_uxid)]
  dispatcher, channel = _dispatcher(repo, **dispatcher_kwargs)
  await dispatcher.dispatch(cycle.id)
  return repo, channel, cycle


def _cycle_of(repo, strategy="strat", uxid="9F2C4B7E18A3D605", symbol="XAUUSD"):
  return repo.cycles[(symbol, strategy, uxid)]


def _only_cycle(repo):
  """The single cycle a test recorded, without spelling out its key."""
  return next(iter(repo.cycles.values()))


# ── Writer: signals ─────────────────────────────────────────────────


async def test_signal_records_a_cycle_and_a_log_entry():
  writer, repo = _writer()
  await writer.broadcast(_payload())

  cycle = _cycle_of(repo)
  assert cycle.events[0]["action"] == "LONG"
  assert [entry.kind for entry in repo.logs] == [BroadcastLogKindEnum.SIGNAL]
  assert repo.logs[0].seq == cycle.last_seq == 1


async def test_writer_never_calls_telegram():
  """The whole point of the split: a Telegram outage cannot delay a signal."""
  writer, repo = _writer()
  _, channel = _dispatcher(repo)
  await writer.broadcast(_payload())
  assert channel.sent == []
  assert channel.edited == []


async def test_writer_is_a_noop_when_telegram_is_disabled(monkeypatch):
  monkeypatch.setattr(bs.settings.telegram, "ENABLED", False)
  writer, repo = _writer()
  await writer.broadcast(_payload())
  assert repo.cycles == {}


async def test_follow_up_signal_appends_to_the_same_cycle():
  writer, repo = _writer()
  await writer.broadcast(_payload())
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))

  assert len(repo.cycles) == 1
  assert _cycle_of(repo).actions == "LONG,TP1"
  assert len(repo.logs) == 2


async def test_a_different_uxid_starts_its_own_cycle():
  writer, repo = _writer()
  await writer.broadcast(_payload())
  await writer.broadcast(_payload(uxid="0000111122223333"))
  assert len(repo.cycles) == 2


async def test_same_uxid_on_another_strategy_is_a_separate_cycle():
  """The unique key is the triple, so two strategies may reuse an id."""
  writer, repo = _writer()
  await writer.broadcast(_payload())
  await writer.broadcast(_payload(strategy="other"))
  assert len(repo.cycles) == 2


async def test_same_uxid_on_another_symbol_is_a_separate_cycle():
  """``symbol`` is in the key too, so an id minted for one symbol cannot
  swallow another symbol's cycle."""
  writer, repo = _writer()
  await writer.broadcast(_payload())
  await writer.broadcast(_payload(symbol="EURUSD"))
  assert len(repo.cycles) == 2


async def test_concurrent_cycles_on_one_symbol_and_strategy_stay_separate():
  """One symbol + strategy runs several trades at once: each ``signal_uxid``
  keeps its own entry-to-exit trail and its own cycle row."""
  writer, repo = _writer()
  first = "9F2C4B7E18A3D605"
  second = "0000111122223333"

  # Interleaved, as two live trades on the same instrument actually arrive.
  await writer.broadcast(_payload(uxid=first))
  await writer.broadcast(_payload(uxid=second))
  await writer.broadcast(_payload(action=SignalActionEnum.TP1, uxid=first))
  await writer.broadcast(_payload(action=SignalActionEnum.SL, uxid=second))
  await writer.broadcast(_payload(action=SignalActionEnum.FLAT, uxid=first))

  assert len(repo.cycles) == 2
  assert repo.cycles[("XAUUSD", "strat", first)].actions == "LONG,TP1,FLAT"
  assert repo.cycles[("XAUUSD", "strat", second)].actions == "LONG,SL"


# ── Writer: worker executions ───────────────────────────────────────


async def test_trade_event_records_the_worker_on_the_cycle():
  writer, repo = _writer()
  await writer.broadcast(_payload())

  await writer.record_execution(_trade_event())

  workers = repo.workers[_cycle_of(repo).id]
  assert list(workers) == ["FOREX-MT5-12345678"]
  assert workers["FOREX-MT5-12345678"].latest_status == TradeStatusEnum.OPENED
  assert repo.logs[-1].kind == BroadcastLogKindEnum.EXECUTION


@pytest.mark.parametrize("known", [False, True], ids=["insert", "update"])
async def test_a_long_reject_reason_reaches_the_worker_row_cut(known):
  """The worker row has the same column length as the trade row, and a write it
  refuses sends the report back for redelivery just the same."""
  writer, repo = _writer()
  await writer.broadcast(_payload())
  if known:
    await writer.record_execution(_trade_event())

  await writer.record_execution(
    _trade_event(status="REJECTED", reject_reason="x" * 284)
  )

  worker = repo.workers[_cycle_of(repo).id]["FOREX-MT5-12345678"]
  assert worker.reject_reason == "x" * 254 + "…"


async def test_a_trade_event_lands_on_the_cycle_of_its_signals_symbol():
  """The cycle key is read off the ``signals`` row, symbol included, so a
  worker's report cannot land on a same-id cycle of another symbol."""
  uxid = "9F2C4B7E18A3D605"
  writer, repo = _writer(
    signals=FakeSignalRepository(
      {
        "sig-1": _signal_row(uxid=uxid, symbol="XAUUSD"),
        "sig-2": _signal_row(uxid=uxid, symbol="EURUSD"),
      }
    )
  )
  await writer.broadcast(_payload(uxid=uxid))
  await writer.broadcast(_payload(uxid=uxid, symbol="EURUSD"))

  await writer.record_execution(_trade_event(signal_id="sig-2", symbol="EURUSD"))

  gold = repo.cycles[("XAUUSD", "strat", uxid)]
  euro = repo.cycles[("EURUSD", "strat", uxid)]
  assert repo.workers[gold.id] == {}
  assert list(repo.workers[euro.id]) == ["FOREX-MT5-12345678"]


async def test_the_cycle_is_found_through_the_echoed_signal_id():
  """The event carries the per-signal id, so the signals row is what maps it
  onto a cycle."""
  signals = FakeSignalRepository({"sig-1": _signal_row()})
  writer, repo = _writer(signals=signals)
  await writer.broadcast(_payload())

  await writer.record_execution(_trade_event())

  assert signals.lookups == ["sig-1"]
  assert repo.workers[_cycle_of(repo).id]


async def test_trade_event_without_a_signal_id_is_ignored():
  """A manual trade, or a worker too old to echo the id, has no cycle."""
  writer, repo = _writer()
  await writer.broadcast(_payload())
  await writer.record_execution(_trade_event(signal_id=None))
  assert repo.workers[_cycle_of(repo).id] == {}


async def test_trade_event_for_an_unknown_signal_is_ignored():
  """A worker can report a trade for a signal that was never broadcast."""
  writer, repo = _writer(signals=FakeSignalRepository({}))
  await writer.broadcast(_payload())
  await writer.record_execution(_trade_event())
  assert repo.workers[_cycle_of(repo).id] == {}


async def test_trade_event_with_an_unmappable_status_is_ignored():
  writer, repo = _writer()
  await writer.broadcast(_payload())
  await writer.record_execution(_trade_event(status="SOMETHING_ELSE"))
  assert repo.workers[_cycle_of(repo).id] == {}


# ── Dispatcher: first delivery ──────────────────────────────────────


async def test_entry_sends_one_message_per_chat():
  repo, channel, cycle = await _run(_payload(), private=("-100", "-200"), public="-300")

  assert [chat_id for chat_id, _ in channel.sent] == ["-100", "-200", "-300"]
  assert channel.edited == []
  assert repo.marked == [cycle.id]


async def test_delivery_stores_message_id_body_and_sequence():
  repo, channel, cycle = await _run(_payload())

  chat = repo.chats[cycle.id]["-100"]
  assert chat.message_id == "101"
  assert chat.audience == BroadcastAudienceEnum.PRIVATE
  assert "LONG XAUUSD" in chat.message
  assert chat.delivered_seq == cycle.last_seq == 1


async def test_public_chats_are_tagged_as_public():
  repo, _, cycle = await _run(_payload(), private=(), public="-300")
  assert repo.chats[cycle.id]["-300"].audience == BroadcastAudienceEnum.PUBLIC


async def test_a_chat_listed_in_both_audiences_is_broadcast_once():
  _, channel, _ = await _run(_payload(), private=("-100",), public="-100")
  assert len(channel.sent) == 1


async def test_delivered_entries_are_marked_and_not_resent():
  repo, _, cycle = await _run(_payload())
  assert all(e.status == BroadcastLogStatusEnum.DELIVERED for e in repo.logs)

  dispatcher, channel = _dispatcher(repo)
  await dispatcher.dispatch(cycle.id)
  assert channel.sent == []


async def test_no_configured_chats_delivers_nothing_and_clears_the_log():
  """Recording still happens — a chat configured mid-trade picks up the full
  history — but there is nothing owed to anyone."""
  repo, channel, _ = await _run(_payload(), private=(), public="")
  assert channel.sent == []
  assert all(e.status == BroadcastLogStatusEnum.DELIVERED for e in repo.logs)


# ── Dispatcher: follow-ups edit the same message ────────────────────


async def test_follow_up_actions_edit_instead_of_sending():
  writer, repo = _writer()
  dispatcher, channel = _dispatcher(repo, private=("-100",), public="-300")

  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.SL))
  await dispatcher.dispatch(cycle.id)

  # Two chats × one send each; every later action is an edit of those two.
  assert len(channel.sent) == 2
  assert [chat_id for chat_id, _, _ in channel.edited] == [
    "-100",
    "-300",
    "-100",
    "-300",
  ]


# ── Dispatcher: update notices ──────────────────────────────────────


def _notice_writer(repo=None):
  """Writer whose signal row resolves to the cycle ``_payload()`` opens.

  The worker path finds a cycle through the signal row's ``signal_uxid``, and
  these tests mix signals and worker executions on one trade.
  """
  return _writer(
    repo,
    signals=FakeSignalRepository({"sig-1": _signal_row(uxid=_payload().signal_uxid)}),
  )


async def test_the_first_message_carries_no_notice():
  """Nothing to announce yet — the message that just went out *is* the news."""
  repo, channel, cycle = await _run(_payload(), private=("-100",), public="-300")

  assert channel.replied == []
  assert repo.chats[cycle.id]["-100"].notified_event_count == 1


async def test_a_follow_up_replies_to_the_edited_message_in_every_audience():
  """An edit is silent, so each new action also gets a two-line reply."""
  writer, repo = _notice_writer()
  dispatcher, channel = _dispatcher(repo, private=("-100",), public="-300")

  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)

  private_message_id = repo.chats[cycle.id]["-100"].message_id
  public_message_id = repo.chats[cycle.id]["-300"].message_id
  assert channel.replied == [
    ("-100", private_message_id, f"{em.LONG}{em.TP1} LONG XAUUSD · H1 · TP1"),
    ("-300", public_message_id, f"{em.LONG}{em.TP1} LONG XAUUSD · H1 · TP1"),
  ]


async def test_a_closing_action_is_announced_as_closed():
  writer, repo = _notice_writer()
  dispatcher, channel = _dispatcher(repo)

  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.TP2))
  await dispatcher.dispatch(cycle.id)

  assert channel.replied[-1][2] == f"{em.LONG}{em.TP2} LONG XAUUSD · H1 · TP2"


async def test_events_delivered_together_get_one_notice_each():
  """A dispatch coalescing two actions still tells the chat about both, and
  the intermediate one is not back-dated to the cycle's final status."""
  writer, repo = _notice_writer()
  dispatcher, channel = _dispatcher(repo)

  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await writer.broadcast(_payload(action=SignalActionEnum.TP2))
  await dispatcher.dispatch(cycle.id)

  assert [text for _, _, text in channel.replied] == [
    f"{em.LONG}{em.TP1} LONG XAUUSD · H1 · TP1",
    f"{em.LONG}{em.TP2} LONG XAUUSD · H1 · TP2",
  ]


async def test_a_worker_execution_alone_announces_nothing():
  """The worker table changes the body, but no new action happened."""
  writer, repo = _notice_writer()
  dispatcher, channel = _dispatcher(repo)

  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.record_execution(_trade_event())
  await dispatcher.dispatch(cycle.id)

  assert channel.edited  # the body did change
  assert channel.replied == []


async def test_a_redelivery_does_not_repeat_a_notice():
  writer, repo = _notice_writer()
  dispatcher, channel = _dispatcher(repo)

  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)
  # A sweep finding nothing new must not announce TP1 a second time.
  await writer.record_execution(_trade_event())
  await dispatcher.dispatch(cycle.id)

  assert len(channel.replied) == 1


async def test_a_failed_notice_is_retried_on_the_next_pass():
  writer, repo = _notice_writer()
  channel = FakeTelegram(reply_outcome=SendOutcome.FAILED)
  dispatcher, _ = _dispatcher(repo, telegram=channel)

  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)

  assert repo.chats[cycle.id]["-100"].notified_event_count == 1
  channel.reply_outcome = SendOutcome.OK
  await writer.record_execution(_trade_event())
  await dispatcher.dispatch(cycle.id)
  assert [text for _, _, text in channel.replied][-1].endswith(" · TP1")
  assert repo.chats[cycle.id]["-100"].notified_event_count == 2


class ReplyLimitedTelegram(FakeTelegram):
  """Edits land; while ``limit_replies`` is on, a reply hits a 429 and opens
  that chat's window, the way ``BroadcastNotifier`` does."""

  def __init__(self):
    super().__init__()
    self.limit_replies = True
    self.cooling: set[str] = set()

  def cooldown_remaining(self, chat):
    return 15.0 if chat.chat_id in self.cooling else 0.0

  async def reply_message(self, chat, reply_to_message_id, text):
    if self.limit_replies:
      self.cooling.add(chat.chat_id)
      return SendOutcome.FAILED
    return await super().reply_message(chat, reply_to_message_id, text)

  def window_closes(self):
    self.limit_replies = False
    self.cooling.clear()


async def _cycle_with_a_rate_limited_notice(channel):
  """TP1 edited into the message, its reply refused by a 429."""
  writer, repo = _notice_writer()
  dispatcher, _ = _dispatcher(repo, telegram=channel)
  channel.limit_replies = False
  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)
  channel.limit_replies = True
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)
  return repo, cycle


async def test_a_notice_rate_limited_after_its_edit_is_retried_without_a_new_event():
  """The edit landed and moved ``delivered_seq`` on, then the reply hit a 429.
  The chat used to count as up to date from then on, so the notice waited for
  an event that, after a close, never comes."""
  channel = ReplyLimitedTelegram()
  repo, cycle = await _cycle_with_a_rate_limited_notice(channel)

  held = _latest_log(repo)
  assert held.status == BroadcastLogStatusEnum.PENDING
  assert held.attempts == 0
  edits = len(channel.edited)
  channel.window_closes()
  dispatcher, _ = _dispatcher(repo, telegram=channel)
  await dispatcher.dispatch(cycle.id)

  assert [text for _, _, text in channel.replied][-1].endswith(" · TP1")
  assert repo.chats[cycle.id]["-100"].notified_event_count == 2
  # Only the notice is owed: the body already on screen is not edited again.
  assert len(channel.edited) == edits
  assert _latest_log(repo).status == BroadcastLogStatusEnum.DELIVERED


async def test_a_chat_that_refuses_replies_does_not_fail_a_delivered_body():
  """A refusal that is not a 429 (a closed topic, a bot without the right to
  reply) does not hold the entry: it would run every event out of attempts
  and mark a body that reached the chat as FAILED."""
  writer, repo = _notice_writer()
  channel = FakeTelegram(reply_outcome=SendOutcome.FAILED)
  dispatcher, _ = _dispatcher(repo, telegram=channel)

  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)

  assert _latest_log(repo).status == BroadcastLogStatusEnum.DELIVERED
  assert repo.chats[cycle.id]["-100"].notified_event_count == 1


async def test_a_refused_notice_is_not_retried_on_every_pass():
  """A chat that refused a reply for a reason other than a 429 is not asked
  again by passes that only retry *another* chat's rate-limited delivery."""
  writer, repo = _notice_writer()
  channel = CoolingTelegram()
  dispatcher, _ = _dispatcher(repo, private=("-100", "-200"), telegram=channel)
  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)

  channel.reply_outcome = SendOutcome.FAILED
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)
  assert repo.chats[cycle.id]["-100"].last_error == bd.NOTICE_REFUSED

  # -200's next delivery hits a 429 and keeps the cycle's entry pending.
  await writer.broadcast(_payload(action=SignalActionEnum.TP2))
  repo.chats[cycle.id]["-100"].delivered_seq = cycle.last_seq
  channel.cooling.add("-200")
  replies = len(channel.replied)
  await dispatcher.dispatch(cycle.id)
  await dispatcher.dispatch(cycle.id)

  assert len(channel.replied) == replies
  assert _latest_log(repo).status == BroadcastLogStatusEnum.PENDING


async def test_a_rate_limited_notice_is_marked_on_the_chat_row():
  channel = ReplyLimitedTelegram()
  repo, cycle = await _cycle_with_a_rate_limited_notice(channel)
  assert repo.chats[cycle.id]["-100"].last_error == bd.NOTICE_RATE_LIMITED

  channel.window_closes()
  dispatcher, _ = _dispatcher(repo, telegram=channel)
  await dispatcher.dispatch(cycle.id)
  assert repo.chats[cycle.id]["-100"].last_error is None


async def test_turning_notices_off_settles_an_owed_notice():
  channel = ReplyLimitedTelegram()
  repo, cycle = await _cycle_with_a_rate_limited_notice(channel)
  replies = len(channel.replied)

  channel.cooling.clear()
  quiet, _ = _dispatcher(
    repo, telegram=channel, settings_values={PRIVATE_REPLY_NOTIFY_KEY: "0"}
  )
  await quiet.dispatch(cycle.id)

  assert len(channel.replied) == replies
  assert repo.chats[cycle.id]["-100"].notified_event_count == 2
  assert _latest_log(repo).status == BroadcastLogStatusEnum.DELIVERED


async def test_a_notice_that_timed_out_is_not_posted_again():
  """The request broke on the wire, so the notice is probably in the chat.
  Counting it as announced is what stops the next pass posting a second copy —
  the same trade-off a new send's UNKNOWN already takes."""
  writer, repo = _notice_writer()
  channel = FakeTelegram(reply_outcome=SendOutcome.UNKNOWN)
  dispatcher, _ = _dispatcher(repo, telegram=channel)

  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)

  # Both events counted as announced, and each notice was attempted once.
  assert repo.chats[cycle.id]["-100"].notified_event_count == 2
  assert len(channel.replied) == 1


async def test_a_chat_from_before_notices_existed_is_caught_up_silently():
  """A row with no count cannot know what it announced; replaying the whole
  trade into the channel would be worse than staying quiet once."""
  writer, repo = _notice_writer()
  dispatcher, channel = _dispatcher(repo)

  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)
  repo.chats[cycle.id]["-100"].notified_event_count = None

  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)

  assert channel.replied == []
  assert repo.chats[cycle.id]["-100"].notified_event_count == 2


async def test_reply_notify_disabled_for_private_skips_only_that_audience():
  """Turning the private toggle off silences its reply; public is unaffected,
  and the message body itself is still edited for both."""
  writer, repo = _notice_writer()
  dispatcher, channel = _dispatcher(
    repo,
    private=("-100",),
    public="-300",
    settings_values={PRIVATE_REPLY_NOTIFY_KEY: "0"},
  )

  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)

  assert [chat_id for chat_id, _, _ in channel.replied] == ["-300"]
  assert {chat_id for chat_id, _, _ in channel.edited} == {"-100", "-300"}
  # The skipped notice is still tracked as delivered, so re-enabling later
  # does not replay the trade's backlog into the chat.
  assert repo.chats[cycle.id]["-100"].notified_event_count == 2


async def test_reply_notify_disabled_for_public_skips_only_that_audience():
  writer, repo = _notice_writer()
  dispatcher, channel = _dispatcher(
    repo,
    private=("-100",),
    public="-300",
    settings_values={PUBLIC_REPLY_NOTIFY_KEY: "0"},
  )

  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)

  assert [chat_id for chat_id, _, _ in channel.replied] == ["-100"]
  assert repo.chats[cycle.id]["-300"].notified_event_count == 2


async def test_a_failed_edit_announces_nothing():
  """The message the notice points at was not updated — do not advertise it."""
  writer, repo = _notice_writer()
  channel = FakeTelegram()
  dispatcher, _ = _dispatcher(repo, telegram=channel)

  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)
  channel.edit_outcome = EditOutcome.FAILED
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)

  assert channel.replied == []


async def test_edited_body_accumulates_the_whole_cycle():
  writer, repo = _writer()
  dispatcher, channel = _dispatcher(repo)

  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)

  _, _, text = channel.edited[-1]
  assert "LONG XAUUSD" in text
  assert f"{em.TP1} TP1" in text


async def test_closing_action_flips_the_cycle_to_closed():
  writer, repo = _writer()
  dispatcher, channel = _dispatcher(repo)

  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.TP2))
  await dispatcher.dispatch(cycle.id)

  assert cycle.status == BroadcastStatusEnum.CLOSED
  assert channel.edited[-1][2].startswith(f"{em.LONG}{em.TP2} LONG XAUUSD · H1 · TP2")


async def test_tp1_gives_the_cycle_its_own_status():
  """A partial take-profit is neither RUNNING nor CLOSED: part of the position
  is out and the rest is still live, which is what the TP1 status says."""
  writer, repo = _writer()
  await writer.broadcast(_payload())
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  assert _cycle_of(repo).status == BroadcastStatusEnum.TP1


# ── Dispatcher: the private execution table ─────────────────────────


async def test_private_body_carries_the_worker_table():
  writer, repo = _writer()
  await writer.broadcast(_payload())
  await writer.record_execution(_trade_event())
  await writer.record_execution(
    _trade_event(
      gateway="CTRADER", account_name="Private account", account_balance=98765
    )
  )

  dispatcher, channel = _dispatcher(repo, private=("-100",), public="-300")
  await dispatcher.dispatch(_cycle_of(repo).id)

  bodies = {chat_id: text for chat_id, text in channel.sent}
  assert "Workers (2)" in bodies["-100"]
  assert "MT5 ****5678" in bodies["-100"]
  assert "CTRADER ****5678" in bodies["-100"]
  assert "OPENED" in bodies["-100"]
  assert "Strategy:" in bodies["-100"]
  # The public copy stays the bare cycle body.
  assert "Workers" not in bodies["-300"]
  assert "Strategy:" not in bodies["-300"]
  assert "CTRADER" not in bodies["-300"]
  assert "****5678" not in bodies["-300"]
  for body in bodies.values():
    assert "12345678" not in body
    assert "Private account" not in body
    assert "98765" not in body


async def test_worker_status_change_edits_the_private_message():
  """The worker table only lives in the private copy, so that is what a
  worker-status-only change (no new signal) needs to re-edit."""
  writer, repo = _writer()
  dispatcher, channel = _dispatcher(repo, private=("-100",), public="")

  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await writer.record_execution(_trade_event())
  await dispatcher.dispatch(cycle.id)
  await writer.record_execution(_trade_event(status="TP2", event="UPDATED"))
  await dispatcher.dispatch(cycle.id)

  assert len(channel.sent) == 1
  assert "CLOSED" in channel.edited[-1][2]


async def test_repeated_worker_status_does_not_touch_telegram():
  writer, repo = _writer()
  dispatcher, channel = _dispatcher(repo, private=("-100",), public="")

  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await writer.record_execution(_trade_event())
  await dispatcher.dispatch(cycle.id)
  await writer.record_execution(_trade_event())  # same status again
  await dispatcher.dispatch(cycle.id)

  assert channel.edited == []


# ── Dispatcher: sequencing and failure handling ─────────────────────


async def test_a_chat_already_at_this_sequence_is_skipped():
  """The guard that makes an out-of-order delivery harmless."""
  repo, _, cycle = await _run(_payload())
  repo.logs[0].status = BroadcastLogStatusEnum.PENDING  # replay the same entry

  dispatcher, channel = _dispatcher(repo)
  await dispatcher.dispatch(cycle.id)

  assert channel.edited == []
  assert channel.sent == []


async def test_a_deleted_message_is_resent():
  repo, _, cycle = await _run(_payload())
  writer, _ = _writer(repo)
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))

  dispatcher, channel = _dispatcher(
    repo, telegram=FakeTelegram(edit_outcome=EditOutcome.MISSING)
  )
  await dispatcher.dispatch(cycle.id)

  assert len(channel.edited) == 1
  assert len(channel.sent) == 1
  assert repo.chats[cycle.id]["-100"].message_id == "101"


async def test_a_transient_edit_failure_keeps_the_id_and_the_log_entry():
  """Re-sending on a rate limit would duplicate the cycle in the chat, so the
  entry stays pending and the next pass edits again."""
  repo, _, cycle = await _run(_payload())
  writer, _ = _writer(repo)
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))

  dispatcher, channel = _dispatcher(
    repo, telegram=FakeTelegram(edit_outcome=EditOutcome.FAILED)
  )
  await dispatcher.dispatch(cycle.id)

  assert channel.sent == []  # no duplicate message
  chat = repo.chats[cycle.id]["-100"]
  assert chat.message_id == "101"
  assert chat.last_error == "edit failed"
  assert repo.logs[-1].status == BroadcastLogStatusEnum.PENDING


async def test_a_failed_send_leaves_the_entry_pending_for_the_next_pass():
  writer, repo = _writer()
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)

  dispatcher, _ = _dispatcher(repo, telegram=FakeTelegram(send_ok=False))
  await dispatcher.dispatch(cycle.id)

  chat = repo.chats[cycle.id]["-100"]
  assert chat.message_id is None
  assert chat.last_error == "send failed"
  assert repo.logs[0].status == BroadcastLogStatusEnum.PENDING

  # Telegram recovers: the same entry is retried as a fresh send.
  dispatcher2, healthy = _dispatcher(repo)
  await dispatcher2.dispatch(cycle.id)
  assert len(healthy.sent) == 1
  assert repo.logs[0].status == BroadcastLogStatusEnum.DELIVERED


async def test_an_entry_that_used_up_its_attempts_is_failed():
  writer, repo = _writer()
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)

  dispatcher, _ = _dispatcher(repo, telegram=FakeTelegram(send_ok=False))
  for _ in range(dispatcher._max_attempts):
    await dispatcher.dispatch(cycle.id)

  assert repo.logs[0].status == BroadcastLogStatusEnum.FAILED


async def test_a_missing_cycle_clears_its_log_entries():
  writer, repo = _writer()
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  repo.by_id.pop(cycle.id)

  dispatcher, channel = _dispatcher(repo)
  await dispatcher.dispatch(cycle.id)

  assert channel.sent == []
  assert repo.logs[0].status == BroadcastLogStatusEnum.DELIVERED


async def test_a_write_that_does_not_land_raises_instead_of_being_swallowed():
  """This write is the durable record: the Telegram body is re-rendered from
  the stored events on every later edit, so a lost write left the message
  wrong for the rest of the trade with nothing to replay it from. The signal
  path lets it propagate and leans on JetStream redelivery."""
  repo = FakeBroadcastRepository()
  repo.fail_record = True
  writer, _ = _writer(repo)

  with pytest.raises(BroadcastRecordError):
    await writer.broadcast(_payload())

  assert repo.logs == []


# ── Dispatcher: CDC plumbing ────────────────────────────────────────


async def test_a_change_notification_dispatches_that_cycle():
  writer, repo = _writer()
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)

  dispatcher, channel = _dispatcher(repo)
  await dispatcher._on_change({"broadcast_message_id": str(cycle.id), "seq": 1})

  assert len(channel.sent) == 1


async def test_an_unusable_notification_payload_is_ignored():
  writer, repo = _writer()
  await writer.broadcast(_payload())
  dispatcher, channel = _dispatcher(repo)

  await dispatcher._on_change({"broadcast_message_id": "not-a-uuid"})
  await dispatcher._on_change({})

  assert channel.sent == []


async def test_the_sweeper_delivers_what_no_notification_reached():
  """``NOTIFY`` is fire-and-forget: anything appended while the broker was down
  is only ever found by re-reading the log."""
  writer, repo = _writer()
  await writer.broadcast(_payload())

  dispatcher, channel = _dispatcher(repo)
  swept = await dispatcher.sweep()

  assert swept == 1
  assert len(channel.sent) == 1


async def test_start_and_stop_drive_the_listener():
  _, repo = _writer()
  listener = FakeListener()
  dispatcher = BroadcastDispatcher(
    repository=repo,
    setting_repository=FakeSettingRepository(),
    notifier=FakeTelegram(),
    listener=listener,
    private_chat_ids=["-100"],
  )
  await dispatcher.start()
  assert listener.started is True
  await dispatcher.stop()
  assert listener.stopped is True


async def test_per_cycle_locks_do_not_accumulate():
  repo, _, cycle = await _run(_payload())
  dispatcher, _ = _dispatcher(repo)
  await dispatcher.dispatch(cycle.id)
  assert dispatcher._locks == {}


async def test_a_cycle_is_never_dispatched_twice_at_once():
  # A holds the lock, B waits on it, and C arrives in the gap after A releases
  # but before B wakes. Reading ``Lock.locked()`` there used to drop the lock
  # and hand C a fresh one, so B and C delivered the same cycle concurrently.
  repo, _, cycle = await _run(_payload())
  dispatcher, _ = _dispatcher(repo)
  running = 0
  peak = 0

  async def slow_dispatch(cycle_id):
    nonlocal running, peak
    running += 1
    peak = max(peak, running)
    await asyncio.sleep(0.01)
    running -= 1

  dispatcher._dispatch_locked = slow_dispatch
  first = asyncio.create_task(dispatcher.dispatch(cycle.id))
  await asyncio.sleep(0)
  second = asyncio.create_task(dispatcher.dispatch(cycle.id))
  await asyncio.sleep(0)
  await asyncio.sleep(0.011)
  third = asyncio.create_task(dispatcher.dispatch(cycle.id))
  await asyncio.gather(first, second, third)

  assert peak == 1
  assert dispatcher._locks == {}


# ── Dispatcher: broker settings ─────────────────────────────────────


async def test_silent_signal_records_the_cycle_but_sends_nothing():
  repo, channel, _ = await _run(_payload(), settings_values={SILENT_SIGNAL: "1"})

  assert channel.sent == []
  # The cycle is still tracked, so the next visible signal shows full history.
  assert _cycle_of(repo).events


async def test_silent_signal_drops_the_log_of_a_cycle_no_chat_has_seen():
  """Nothing is owed: no chat holds a message for this trade."""
  repo, _, cycle = await _run(_payload(), settings_values={SILENT_SIGNAL: "1"})

  assert [entry.status for entry in repo.logs] == [BroadcastLogStatusEnum.DELIVERED]
  assert repo.chats[cycle.id] == {}


async def test_silencing_mid_trade_defers_the_edit_a_posted_message_is_owed():
  """The chat already shows this trade running; an edit is the only way its
  reader learns it closed, so the entry waits instead of being dropped."""
  writer, repo = _notice_writer()
  dispatcher, channel = _dispatcher(repo)

  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)

  silenced, _ = _dispatcher(
    repo, telegram=channel, settings_values={SILENT_SIGNAL: "1"}
  )
  await writer.broadcast(_payload(action=SignalActionEnum.FLAT))
  await silenced.dispatch(cycle.id)

  assert len(channel.edited) == 0
  pending = [
    entry for entry in repo.logs if entry.status == BroadcastLogStatusEnum.PENDING
  ]
  assert len(pending) == 1
  assert pending[0].attempts == 0  # a deferral does not spend an attempt


async def test_the_deferred_edit_lands_once_broadcasting_is_back_on():
  """Un-silencing re-renders the whole cycle into the message that went stale."""
  writer, repo = _notice_writer()
  dispatcher, channel = _dispatcher(repo)

  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)

  silenced, _ = _dispatcher(
    repo, telegram=channel, settings_values={SILENT_SIGNAL: "1"}
  )
  await writer.broadcast(_payload(action=SignalActionEnum.FLAT))
  await silenced.dispatch(cycle.id)

  resumed, _ = _dispatcher(repo, telegram=channel)
  assert await resumed.sweep() == 1

  assert [chat_id for chat_id, _, _ in channel.edited] == ["-100"]
  assert "FLAT" in channel.edited[-1][2]
  assert all(entry.status == BroadcastLogStatusEnum.DELIVERED for entry in repo.logs)


async def test_a_parked_cycle_catches_up_on_notices_without_replaying_them():
  """The deferred edit is one quiet correction; the events it covers must not
  come back as a burst of replies once broadcasting resumes."""
  writer, repo = _notice_writer()
  dispatcher, channel = _dispatcher(repo)

  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)

  silenced, _ = _dispatcher(
    repo, telegram=channel, settings_values={SILENT_SIGNAL: "1"}
  )
  for action in (SignalActionEnum.TP1, SignalActionEnum.TP2, SignalActionEnum.FLAT):
    await writer.broadcast(_payload(action=action))
    await silenced.dispatch(cycle.id)

  resumed, _ = _dispatcher(repo, telegram=channel)
  await resumed.sweep()

  # The body caught up on all four events ...
  assert "FLAT" in channel.edited[-1][2]
  # ... and the three parked events were caught up on silently.
  assert channel.replied == []
  assert repo.chats[cycle.id]["-100"].notified_event_count == 4


async def test_removing_every_chat_mid_trade_defers_the_owed_edit_too():
  """Same hazard through the other switch: both audiences emptied."""
  writer, repo = _notice_writer()
  dispatcher, channel = _dispatcher(repo)

  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)

  disabled, _ = _dispatcher(repo, private=(), public="", telegram=channel)
  await writer.broadcast(_payload(action=SignalActionEnum.FLAT))
  await disabled.dispatch(cycle.id)

  assert len(channel.edited) == 0
  assert [entry.status for entry in repo.logs][-1] == BroadcastLogStatusEnum.PENDING

  resumed, _ = _dispatcher(repo, telegram=channel)
  await resumed.sweep()
  assert "FLAT" in channel.edited[-1][2]


async def test_public_chats_come_from_the_broker_setting():
  _, channel, _ = await _run(_payload(), private=(), public="-300,-400")
  assert [chat_id for chat_id, _ in channel.sent] == ["-300", "-400"]


async def test_notification_timezone_setting_is_applied():
  writer, repo = _writer()
  dispatcher, channel = _dispatcher(
    repo, settings_values={NOTIFICATION_TIMEZONE_KEY: "0"}
  )

  await writer.broadcast(_payload())
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(_cycle_of(repo).id)

  assert "2026-01-01 00:00:00 (UTC+0)" in channel.sent[0][1]


async def test_include_signal_raw_reaches_the_private_copy_only():
  """Strategy internals are an operator's business, not a public channel's."""
  writer, repo = _writer()
  await writer.broadcast(
    _payload(indicators=IndicatorsSchema(wt1=1.5), inputs=InputsSchema(bb_len=20))
  )

  dispatcher, channel = _dispatcher(
    repo,
    private=("-100",),
    public="-300",
    settings_values={NOTIFICATION_INCLUDE_SIGNAL_RAW: "1"},
  )
  await dispatcher.dispatch(_cycle_of(repo).id)

  bodies = {chat_id: text for chat_id, text in channel.sent}
  assert "wt1: 1.5" in bodies["-100"]
  assert "wt1: 1.5" not in bodies["-300"]


# ── Event building ──────────────────────────────────────────────────


def test_event_captures_levels_flags_and_attempt():
  event = build_broadcast_event(
    _payload(
      position=PositionSchema(
        action=SignalActionEnum.LONG,
        price=100.0,
        quantity=2.0,
        sl=95.0,
        tp1=110.0,
        tp2=120.0,
        risk_percent=1.5,
        tp1_percent=50.0,
        move_sl_to_be=True,
        is_running=True,
        is_scale_position=False,
      )
    ),
    attempt_number=2,
  )

  assert event["action"] == "LONG"
  assert event["price"] == 100.0
  assert event["risk_percent"] == 1.5
  assert event["tp1_percent"] == 50.0
  assert event["move_sl_to_be"] is True
  assert event["attempt"] == 2
  assert event["timestamp"] == "2026-01-01T00:00:00+00:00"


def test_event_risk_percent_falls_back_to_inputs():
  event = build_broadcast_event(_payload(inputs=InputsSchema(risk_percent=3.0)))
  assert event["risk_percent"] == 3.0


def test_market_of_reads_the_event_then_the_trade():
  assert bs._market_of(_trade_event(), None) == MarketTypeEnum.FOREX
  assert bs._market_of(_trade_event(market="CRYPTO"), None) == MarketTypeEnum.CRYPTO


# ── Cycle status rules ──────────────────────────────────────────────


def test_only_terminal_actions_close_a_cycle():
  running = [SignalActionEnum.LONG, SignalActionEnum.SHORT]
  closing = [
    SignalActionEnum.TP2,
    SignalActionEnum.SL,
    SignalActionEnum.R_SL,
    SignalActionEnum.FLAT,
  ]
  assert all(status_for_action(a) == BroadcastStatusEnum.RUNNING for a in running)
  assert all(status_for_action(a) == BroadcastStatusEnum.CLOSED for a in closing)


def test_tp1_gets_its_own_status_without_closing_the_cycle():
  """A partial take-profit leaves the rest of the position open, so it is not
  a close — but it is not RUNNING either, which would hide the fill."""
  assert status_for_action(SignalActionEnum.TP1) == BroadcastStatusEnum.TP1


def test_closed_is_terminal():
  assert (
    merge_status(BroadcastStatusEnum.CLOSED, BroadcastStatusEnum.RUNNING)
    == BroadcastStatusEnum.CLOSED
  )
  assert (
    merge_status(BroadcastStatusEnum.RUNNING, BroadcastStatusEnum.CLOSED)
    == BroadcastStatusEnum.CLOSED
  )
  assert (
    merge_status(BroadcastStatusEnum.CLOSED, BroadcastStatusEnum.TP1)
    == BroadcastStatusEnum.CLOSED
  )


def test_tp1_does_not_fall_back_to_running():
  """A scale-in entry arriving after the partial fill must not take the header
  back to RUNNING, which reads as a trade that has given nothing back."""
  assert (
    merge_status(BroadcastStatusEnum.TP1, BroadcastStatusEnum.RUNNING)
    == BroadcastStatusEnum.TP1
  )
  assert (
    merge_status(BroadcastStatusEnum.RUNNING, BroadcastStatusEnum.TP1)
    == BroadcastStatusEnum.TP1
  )
  assert (
    merge_status(BroadcastStatusEnum.TP1, BroadcastStatusEnum.CLOSED)
    == BroadcastStatusEnum.CLOSED
  )


def test_an_unrecognised_stored_status_is_read_as_running():
  """A bare string from a fake or a partially loaded row still merges."""
  assert merge_status("MYSTERY", BroadcastStatusEnum.TP1) == BroadcastStatusEnum.TP1
  assert merge_status("TP1", BroadcastStatusEnum.RUNNING) == BroadcastStatusEnum.TP1


# ── Writer: operator FLAT ───────────────────────────────────────────

_FLATTED_AT = datetime(2026, 1, 2, 3, 4, tzinfo=timezone.utc)


async def _two_cycles_one_executed(writer):
  """Two open cycles; only the first was executed by account ``12345678``."""
  await writer.broadcast(_payload(uxid="AAAA000000000001"))
  await writer.broadcast(_payload(uxid="BBBB000000000002", symbol="US30"))
  await writer.record_execution(_trade_event())


async def test_admin_flat_closes_every_open_cycle_in_scope():
  writer, repo = _writer(
    signals=FakeSignalRepository({"sig-1": _signal_row(uxid="AAAA000000000001")})
  )
  await _two_cycles_one_executed(writer)

  closed = await writer.record_admin_flat(timestamp=_FLATTED_AT)

  assert closed == 2
  for cycle in repo.cycles.values():
    assert cycle.status == BroadcastStatusEnum.CLOSED
    flat = cycle.events[-1]
    assert flat["action"] == "FLAT"
    assert flat["source"] == bs.ADMIN_FLAT_SOURCE
    assert flat["timestamp"] == _FLATTED_AT.isoformat()
    assert flat["signal_id"] is None


async def test_admin_flat_for_an_account_closes_only_cycles_it_executed():
  writer, repo = _writer(
    signals=FakeSignalRepository({"sig-1": _signal_row(uxid="AAAA000000000001")})
  )
  await _two_cycles_one_executed(writer)

  closed = await writer.record_admin_flat(timestamp=_FLATTED_AT, account_id="12345678")

  assert closed == 1
  assert _cycle_of(repo, uxid="AAAA000000000001").status == BroadcastStatusEnum.CLOSED
  untouched = _cycle_of(repo, uxid="BBBB000000000002", symbol="US30")
  assert untouched.status == BroadcastStatusEnum.RUNNING
  assert [e["action"] for e in untouched.events] == ["LONG"]


async def test_admin_flat_narrows_by_strategy_and_symbol():
  writer, repo = _writer()
  await writer.broadcast(_payload(uxid="AAAA000000000001"))
  await writer.broadcast(_payload(uxid="BBBB000000000002", symbol="US30"))

  closed = await writer.record_admin_flat(
    timestamp=_FLATTED_AT, strategy="strat", symbol="US30"
  )

  assert closed == 1
  assert repo.close_calls[-1]["strategy"] == "strat"
  assert repo.close_calls[-1]["symbol"] == "US30"
  assert _cycle_of(repo, uxid="AAAA000000000001").status == BroadcastStatusEnum.RUNNING


async def test_admin_flat_leaves_a_closed_cycle_alone():
  """A second FLAT, or one after the strategy's own exit, adds no line."""
  writer, repo = _writer()
  await writer.broadcast(_payload())
  await writer.broadcast(_payload(action=SignalActionEnum.SL))
  cycle = _cycle_of(repo)
  events_before = list(cycle.events)

  assert await writer.record_admin_flat(timestamp=_FLATTED_AT) == 0
  assert cycle.events == events_before


async def test_admin_flat_closes_a_cycle_past_tp1():
  writer, repo = _writer()
  await writer.broadcast(_payload())
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))

  assert await writer.record_admin_flat(timestamp=_FLATTED_AT) == 1
  assert _cycle_of(repo).status == BroadcastStatusEnum.CLOSED


async def test_admin_flat_records_nothing_while_telegram_is_off(monkeypatch):
  writer, repo = _writer()
  await writer.broadcast(_payload())
  monkeypatch.setattr(bs.settings.telegram, "ENABLED", False)

  assert await writer.record_admin_flat(timestamp=_FLATTED_AT) == 0
  assert repo.close_calls == []


async def test_admin_flat_swallows_a_repository_failure():
  """The FLAT already reached the workers; the operator must not see a 500."""
  writer, repo = _writer()
  repo.fail_close = True

  assert await writer.record_admin_flat(timestamp=_FLATTED_AT) == 0


async def test_signals_without_workers_are_counted_in_scope():
  writer, repo = _writer()
  repo.count_open_cycles_without_workers = AsyncMock(return_value=2)

  assert await writer.count_signals_without_workers(strategy="s", symbol="X") == 2
  repo.count_open_cycles_without_workers.assert_awaited_once_with(
    strategy="s", symbol="X"
  )


async def test_a_failed_count_of_signals_is_unknown_not_an_error():
  writer, repo = _writer()
  repo.count_open_cycles_without_workers = AsyncMock(side_effect=RuntimeError("down"))

  assert await writer.count_signals_without_workers() is None


async def test_signals_are_not_counted_while_telegram_is_off(monkeypatch):
  writer, repo = _writer()
  repo.count_open_cycles_without_workers = AsyncMock(return_value=2)
  monkeypatch.setattr(bs.settings.telegram, "ENABLED", False)

  assert await writer.count_signals_without_workers() is None
  repo.count_open_cycles_without_workers.assert_not_awaited()


async def test_admin_flat_edits_the_header_and_announces_the_close():
  writer, repo = _notice_writer()
  dispatcher, channel = _dispatcher(repo, private=("-100",), public="-300")
  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  await dispatcher.dispatch(cycle.id)

  await writer.record_admin_flat(timestamp=_FLATTED_AT)
  await dispatcher.dispatch(cycle.id)

  # Both audiences: the public header is the same cycle status.
  assert {chat_id for chat_id, _, _ in channel.edited} == {"-100", "-300"}
  for _, _, body in channel.edited:
    assert is_closed_body(body)
    assert em.CYCLE_RUNNING not in body.splitlines()[0]
  assert sorted(chat_id for chat_id, _, _ in channel.replied) == ["-100", "-300"]
  assert all("FLAT" in body for _, _, body in channel.replied)


def _uxid_signals(**uxid_by_signal_id):
  """Signal rows resolving each ``signal_id`` to its own cycle."""
  return FakeSignalRepository(
    {
      signal_id: _signal_row(uxid=uxid, symbol=symbol)
      for signal_id, (uxid, symbol) in uxid_by_signal_id.items()
    }
  )


async def test_admin_flat_skips_a_cycle_the_account_only_rejected():
  """A REJECTED worker never held the position, so its FLAT closes nothing."""
  writer, repo = _writer()
  await writer.broadcast(_payload())
  await writer.record_execution(_trade_event(status="REJECTED"))

  assert (
    await writer.record_admin_flat(timestamp=_FLATTED_AT, account_id="12345678") == 0
  )
  assert _cycle_of(repo).status == BroadcastStatusEnum.RUNNING


async def test_admin_flat_skips_a_cycle_another_account_still_holds():
  """One subscriber's /flat must not close a header everyone reads."""
  writer, repo = _writer()
  await writer.broadcast(_payload())
  await writer.record_execution(_trade_event())
  await writer.record_execution(_trade_event(account_id="87654321", ref_id="r2"))

  assert (
    await writer.record_admin_flat(timestamp=_FLATTED_AT, account_id="12345678") == 0
  )
  assert _cycle_of(repo).status == BroadcastStatusEnum.RUNNING

  # Once the other account is out too, the same FLAT closes it.
  await writer.record_execution(
    _trade_event(account_id="87654321", ref_id="r2", status="TERMINAL_CLOSED")
  )
  assert (
    await writer.record_admin_flat(timestamp=_FLATTED_AT, account_id="12345678") == 1
  )


async def test_admin_flat_matches_the_account_on_its_gateway():
  """An account id reused on another gateway is a different account."""
  writer, repo = _writer()
  await writer.broadcast(_payload())
  await writer.record_execution(_trade_event())  # FOREX / MT5

  assert (
    await writer.record_admin_flat(
      timestamp=_FLATTED_AT,
      account_id="12345678",
      market=MarketTypeEnum.CRYPTO,
      gateway="BINANCE",
    )
    == 0
  )
  assert (
    await writer.record_admin_flat(
      timestamp=_FLATTED_AT,
      account_id="12345678",
      market=MarketTypeEnum.FOREX,
      gateway="MT5",
    )
    == 1
  )


async def test_single_cycle_flat_closes_nothing_when_the_cycle_is_ambiguous():
  """Exit closes one position; with two live cycles it cannot tell which."""
  writer, repo = _writer(
    signals=_uxid_signals(
      **{
        "sig-1": ("AAAA000000000001", "XAUUSD"),
        "sig-2": ("BBBB000000000002", "XAUUSD"),
      }
    )
  )
  await writer.broadcast(_payload(uxid="AAAA000000000001"))
  await writer.broadcast(_payload(uxid="BBBB000000000002"))
  await writer.record_execution(_trade_event())
  await writer.record_execution(_trade_event(signal_id="sig-2", ref_id="r2"))

  closed = await writer.record_admin_flat(
    timestamp=_FLATTED_AT,
    strategy="strat",
    symbol="XAUUSD",
    account_id="12345678",
    single_cycle=True,
  )

  assert closed == 0
  assert all(c.status == BroadcastStatusEnum.RUNNING for c in repo.cycles.values())


async def test_single_cycle_flat_closes_the_only_matching_cycle():
  writer, repo = _writer()
  await writer.broadcast(_payload())
  await writer.record_execution(_trade_event())

  closed = await writer.record_admin_flat(
    timestamp=_FLATTED_AT,
    strategy="strat",
    symbol="XAUUSD",
    account_id="12345678",
    single_cycle=True,
  )

  assert closed == 1
  assert repo.close_calls[-1]["single_cycle"] is True


# ── Writer: a lost worker write is a retry, not an ack ─────────────


async def test_record_execution_reads_the_signal_strictly():
  signals = FakeSignalRepository({"sig-1": _signal_row()})
  writer, repo = _writer(signals=signals)
  await writer.broadcast(_payload())

  await writer.record_execution(_trade_event())

  # "Could not look" must not read as "no such signal": that is how a closing
  # report used to be dropped with the account left showing OPENED.
  assert signals.raise_on_error == [True]


async def test_record_execution_raises_when_the_signal_lookup_fails():
  writer, _ = _writer(signals=FakeSignalRepository(fail=True))

  with pytest.raises(BroadcastRecordError):
    await writer.record_execution(_trade_event())


async def test_record_execution_raises_when_the_worker_write_fails():
  writer, repo = _writer()
  await writer.broadcast(_payload())
  repo.fail_worker = True

  with pytest.raises(BroadcastRecordError):
    await writer.record_execution(_trade_event(status="TERMINAL_CLOSED"))


async def test_record_execution_passes_the_close_price_through():
  writer, repo = _writer()
  await writer.broadcast(_payload())

  await writer.record_execution(
    _trade_event(status="SL", event="UPDATED", closed_price=95.5)
  )

  assert repo.closed_prices == [95.5]


# ── Dispatcher: Telegram rate limits ───────────────────────────────


class CoolingTelegram(FakeTelegram):
  """A notifier with per-chat 429 windows, like the real one.

  ``rate_limit_on_edit`` names the chats whose first edit opens a window;
  inside a window every edit is refused without being recorded as sent.
  """

  def __init__(
    self,
    *,
    rate_limit_on_edit=(),
    cooling=(),
    edit_outcome: EditOutcome = EditOutcome.OK,
  ):
    super().__init__(edit_outcome=edit_outcome)
    self.rate_limit_on_edit = set(rate_limit_on_edit)
    self.cooling = set(cooling)
    self.calls: list[str] = []

  def cooldown_remaining(self, chat):
    return 15.0 if chat.chat_id in self.cooling else 0.0

  async def edit_message(self, chat, message_id, text):
    self.calls.append(chat.chat_id)
    if chat.chat_id in self.cooling:
      return EditOutcome.FAILED
    if chat.chat_id in self.rate_limit_on_edit:
      self.cooling.add(chat.chat_id)
      return EditOutcome.FAILED
    return await super().edit_message(chat, message_id, text)


async def _cycle_with_messages(chats=("-100", "-200")):
  """A recorded cycle already posted to *chats*, with one pending change."""
  writer, repo = _writer()
  await writer.broadcast(_payload())
  cycle = _only_cycle(repo)
  dispatcher, _ = _dispatcher(repo, private=chats)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  return repo, cycle


def _latest_log(repo):
  return max(repo.logs, key=lambda entry: entry.seq)


async def test_a_rate_limited_pass_spends_no_attempt():
  repo, cycle = await _cycle_with_messages()
  telegram = CoolingTelegram(rate_limit_on_edit={"-100"})
  dispatcher, _ = _dispatcher(repo, private=("-100", "-200"), telegram=telegram)

  await dispatcher.dispatch(cycle.id)

  # The 429 on -100 is Telegram saying "later": the entry goes back to
  # PENDING with its attempt rolled back, while -200 was delivered.
  latest = _latest_log(repo)
  assert latest.status == BroadcastLogStatusEnum.PENDING
  assert latest.attempts == 0
  assert latest.last_error == "rate limited"
  assert [chat for chat, _, _ in telegram.edited] == ["-200"]


async def test_a_429_in_one_chat_does_not_hold_back_the_others():
  repo, cycle = await _cycle_with_messages()
  telegram = CoolingTelegram(cooling={"-100"})
  dispatcher, _ = _dispatcher(repo, private=("-100", "-200"), telegram=telegram)

  await dispatcher.dispatch(cycle.id)

  assert [chat for chat, _, _ in telegram.edited] == ["-200"]
  assert repo.chats[cycle.id]["-200"].delivered_seq == cycle.last_seq
  assert repo.chats[cycle.id]["-100"].delivered_seq < cycle.last_seq


async def test_a_rate_limit_does_not_hide_a_real_failure():
  """A chat that fails for another reason (the bot was removed from it) must
  still spend the attempt, or the entry is retried for ever and never FAILED."""
  repo, cycle = await _cycle_with_messages()
  telegram = CoolingTelegram(cooling={"-100"}, edit_outcome=EditOutcome.FAILED)
  dispatcher, _ = _dispatcher(repo, private=("-100", "-200"), telegram=telegram)

  await dispatcher.dispatch(cycle.id)

  latest = _latest_log(repo)
  assert latest.attempts == 1
  assert latest.last_error == "delivery failed"


async def test_a_failure_without_a_rate_limit_still_spends_the_attempt():
  repo, cycle = await _cycle_with_messages()
  telegram = CoolingTelegram(edit_outcome=EditOutcome.FAILED)
  dispatcher, _ = _dispatcher(repo, private=("-100", "-200"), telegram=telegram)

  await dispatcher.dispatch(cycle.id)

  latest = _latest_log(repo)
  assert latest.status == BroadcastLogStatusEnum.PENDING
  assert latest.attempts == 1
  assert latest.last_error == "delivery failed"


async def test_a_chat_inside_its_window_logs_its_misses_at_debug(monkeypatch):
  """The notifier refuses a cooling chat without reaching Telegram, so each
  refused call is expected: a WARNING per call and per pass buried the real
  failures in production."""
  repo, cycle = await _cycle_with_messages()
  telegram = CoolingTelegram(cooling={"-100"})
  dispatcher, _ = _dispatcher(repo, private=("-100", "-200"), telegram=telegram)
  levels: list[tuple[int, str]] = []
  monkeypatch.setattr(
    bd.log, "log", lambda level, message, *args: levels.append((level, message))
  )

  await dispatcher.dispatch(cycle.id)

  assert levels and all(level == bd.logging.DEBUG for level, _ in levels)


async def test_a_real_miss_is_still_a_warning(monkeypatch):
  repo, cycle = await _cycle_with_messages()
  telegram = CoolingTelegram(edit_outcome=EditOutcome.FAILED)
  dispatcher, _ = _dispatcher(repo, private=("-100",), telegram=telegram)
  levels: list[int] = []
  monkeypatch.setattr(bd.log, "log", lambda level, *args: levels.append(level))

  await dispatcher.dispatch(cycle.id)

  assert levels == [bd.logging.WARNING]


def test_the_dispatcher_gives_an_event_ten_attempts():
  dispatcher, _ = _dispatcher(FakeBroadcastRepository())
  assert dispatcher._max_attempts == 10
