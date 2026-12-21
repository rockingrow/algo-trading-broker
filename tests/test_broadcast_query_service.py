"""Reader lookups: what the consumer answers, and what it refuses to read.

The scoping tests are the ones that matter. A reader in a channel may be shown
what that channel was sent and nothing else, so every lookup goes through a
chat-scoped repository call and the body is rendered without worker rows.
"""

from __future__ import annotations

import asyncio
import json
import types
import uuid
from datetime import datetime, timedelta, timezone


from broker.constants import BROADCAST_QUERY_TTL_SECONDS
from broker.db.models import BroadcastMessage
from broker.interfaces.db_protocol import BroadcastCycleView
from broker.schemas.broadcast_query_schema import BroadcastQuery
from broker.schemas.core import BroadcastStatusEnum, SignalActionEnum
from broker.services import broadcast_query_service
from broker.services.broadcast_query_service import BroadcastQueryConsumer
from broker.services.notification_service import SendOutcome, SendResult

NOW = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)


def _cycle(signal_uxid="4330216F2E02A8B9", symbol="XAUUSD") -> BroadcastMessage:
  record = BroadcastMessage(
    id=uuid.uuid4(),
    strategy="MT5_GOLD_M5_V1",
    signal_uxid=signal_uxid,
    symbol=symbol,
    timeframe="M15",
    actions="LONG",
    latest_action=SignalActionEnum.LONG,
    status=BroadcastStatusEnum.RUNNING,
    events=[
      {
        "action": "LONG",
        "price": 2650.5,
        "tp1": 2660.0,
        "tp2": 2670.0,
        "sl": 2640.0,
        "timestamp": NOW.isoformat(),
      }
    ],
    last_seq=1,
  )
  record.createdAt = NOW
  return record


class FakeRepository:
  def __init__(self, cycles=None, scoped=None):
    self.cycles = cycles or []
    self.scoped = scoped
    self.list_calls: list[dict] = []
    self.find_calls: list[tuple[str, str]] = []

  async def list_cycles_for_chat(self, chat_id, *, symbol=None, limit=10, offset=0):
    self.list_calls.append(
      {"chat_id": chat_id, "symbol": symbol, "limit": limit, "offset": offset}
    )
    return self.cycles[offset : offset + limit], len(self.cycles)

  async def find_cycle_for_chat(self, chat_id, signal_uxid):
    self.find_calls.append((chat_id, signal_uxid))
    if self.scoped is None:
      return None
    return BroadcastCycleView(message=self.scoped, chats=[], workers=[])


class FakeSettings:
  async def get_many(self, keys):
    return {}


class FakeNotifier:
  def __init__(self):
    self.replies: list[tuple] = []
    self.rich: list[tuple] = []
    self.edits: list[tuple] = []
    self.deleted: list[tuple] = []
    self.plain: list[tuple] = []
    self.plain_rich: list[tuple] = []
    self.rich_outcome = SendResult(SendOutcome.OK, "900")

  async def send_reply(self, target, reply_to, text, reply_markup=None):
    self.replies.append((target, reply_to, text, reply_markup))
    return SendResult(SendOutcome.OK, "777")

  async def send_rich_reply(self, target, reply_to, image_png, text):
    self.rich.append((target, reply_to, image_png, text))
    return self.rich_outcome

  async def edit_message(self, target, message_id, text, reply_markup=None):
    self.edits.append((target, message_id, text, reply_markup))
    return None

  async def send_message(self, target, text, reply_markup=None):
    self.plain.append((target, text, reply_markup))
    return SendResult(SendOutcome.OK, "778")

  async def send_rich_message(self, target, image_png, text):
    self.plain_rich.append((target, image_png, text))
    return SendResult(SendOutcome.OK, "779")

  async def delete_message(self, target, message_id):
    self.deleted.append((target, message_id))
    return True


class FakeCharts:
  def __init__(self, png: bytes | None = b"\x89PNG-bytes"):
    self.png = png

  def latest(self, symbol, strategy, signal_uxid):
    if self.png is None:
      return None
    return types.SimpleNamespace(name="chart.png", png=self.png)


def _consumer(repository, notifier, charts=None) -> BroadcastQueryConsumer:
  return BroadcastQueryConsumer(
    repository=repository,
    setting_repository=FakeSettings(),
    notifier=notifier,
    charts=charts,
    connection=types.SimpleNamespace(),
  )


def _msg(query: BroadcastQuery):
  return types.SimpleNamespace(
    subject="BROADCAST_QUERY.-1001111",
    data=query.model_dump_json(exclude_none=True).encode(),
  )


#: A fixed moment the clock in the deadline tests is wound from.
_ASKED = datetime(2026, 12, 18, 10, 0, 0, tzinfo=timezone.utc)


def _query(**kwargs) -> BroadcastQuery:
  payload = {
    "kind": "signals",
    "broadcast_chat_id": "-1001111",
    "reply_chat_id": "-1002222",
    "reply_to_message_id": 55,
    "telegram_user_id": 42,
    "asked_at": datetime.now(timezone.utc),
  }
  payload.update(kwargs)
  return BroadcastQuery(**payload)


# ── Scoping ─────────────────────────────────────────────────────────


async def test_the_list_is_read_for_the_broadcast_chat_not_the_reply_chat():
  # A channel's discussion group asks; the answer is about the channel.
  repository = FakeRepository(cycles=[_cycle()])
  notifier = FakeNotifier()
  await _consumer(repository, notifier).handle_query(_msg(_query()))
  assert repository.list_calls[0]["chat_id"] == "-1001111"


async def test_a_trade_is_looked_up_scoped_to_the_chat():
  repository = FakeRepository(scoped=_cycle())
  notifier = FakeNotifier()
  await _consumer(repository, notifier).handle_query(
    _msg(_query(kind="signal", signal_uxid="4330216F2E02A8B9"))
  )
  assert repository.find_calls == [("-1001111", "4330216F2E02A8B9")]


async def test_a_trade_this_chat_was_never_sent_reads_as_absent():
  # The same answer either way: which ids exist elsewhere is not something this
  # tells a reader it will not answer for.
  repository = FakeRepository(scoped=None)
  notifier = FakeNotifier()
  await _consumer(repository, notifier).handle_query(
    _msg(_query(kind="signal", signal_uxid="4330216F2E02A8B9"))
  )
  assert "No broadcast in this channel" in notifier.replies[0][2]


async def test_the_answer_never_carries_a_worker_table():
  repository = FakeRepository(scoped=_cycle())
  notifier = FakeNotifier()
  await _consumer(repository, notifier, FakeCharts()).handle_query(
    _msg(_query(kind="signal", signal_uxid="4330216F2E02A8B9"))
  )
  body = notifier.rich[0][3]
  assert "Workers" not in body
  assert "MT5_GOLD_M5_V1" not in body


# ── Shedding ────────────────────────────────────────────────────────


async def test_a_question_older_than_its_deadline_is_dropped():
  # A queue drained late must not answer somebody who stopped waiting.
  stale = _query(
    asked_at=datetime.now(timezone.utc)
    - timedelta(seconds=BROADCAST_QUERY_TTL_SECONDS + 1)
  )
  repository = FakeRepository(cycles=[_cycle()])
  notifier = FakeNotifier()
  await _consumer(repository, notifier).handle_query(_msg(stale))
  assert repository.list_calls == []
  assert notifier.replies == []


async def test_malformed_json_is_logged_and_dropped():
  notifier = FakeNotifier()
  bad = types.SimpleNamespace(subject="BROADCAST_QUERY.x", data=b"{not json")
  await _consumer(FakeRepository(), notifier).handle_query(bad)
  assert notifier.replies == []


async def test_an_envelope_that_fails_validation_is_dropped():
  notifier = FakeNotifier()
  bad = types.SimpleNamespace(
    subject="BROADCAST_QUERY.x", data=json.dumps({"kind": "nope"}).encode()
  )
  await _consumer(FakeRepository(), notifier).handle_query(bad)
  assert notifier.replies == []


async def test_a_failing_lookup_never_raises_into_nats():
  # Raising would take the subscription down, and with it every other reader.
  class Broken(FakeRepository):
    async def list_cycles_for_chat(self, *args, **kwargs):
      raise RuntimeError("database down")

  notifier = FakeNotifier()
  await _consumer(Broken(), notifier).handle_query(_msg(_query()))
  assert notifier.replies == []


# ── Answering ───────────────────────────────────────────────────────


async def test_a_trade_with_a_chart_goes_out_as_one_rich_message():
  repository = FakeRepository(scoped=_cycle())
  notifier = FakeNotifier()
  await _consumer(repository, notifier, FakeCharts()).handle_query(
    _msg(_query(kind="signal", signal_uxid="4330216F2E02A8B9"))
  )
  assert notifier.rich and not notifier.replies


async def test_a_trade_without_a_chart_still_answers_with_its_body():
  repository = FakeRepository(scoped=_cycle())
  notifier = FakeNotifier()
  await _consumer(repository, notifier, FakeCharts(png=None)).handle_query(
    _msg(_query(kind="signal", signal_uxid="4330216F2E02A8B9"))
  )
  assert notifier.replies and not notifier.rich


async def test_a_refused_rich_message_falls_back_to_the_body():
  repository = FakeRepository(scoped=_cycle())
  notifier = FakeNotifier()
  notifier.rich_outcome = SendResult(SendOutcome.FAILED, None)
  await _consumer(repository, notifier, FakeCharts()).handle_query(
    _msg(_query(kind="signal", signal_uxid="4330216F2E02A8B9"))
  )
  assert notifier.replies


async def test_an_unanswered_rich_message_is_not_sent_again_as_text():
  # It may well be in the chat; posting the body too would show it twice.
  repository = FakeRepository(scoped=_cycle())
  notifier = FakeNotifier()
  notifier.rich_outcome = SendResult(SendOutcome.UNKNOWN, None)
  await _consumer(repository, notifier, FakeCharts()).handle_query(
    _msg(_query(kind="signal", signal_uxid="4330216F2E02A8B9"))
  )
  assert notifier.replies == []


async def test_turning_a_page_rewrites_the_message_instead_of_posting_one():
  repository = FakeRepository(cycles=[_cycle(), _cycle("AA30216F2E02A8B9")])
  notifier = FakeNotifier()
  await _consumer(repository, notifier).handle_query(
    _msg(_query(offset=0, edit_message_id=123))
  )
  assert notifier.edits and not notifier.replies
  assert notifier.edits[0][1] == "123"


async def test_the_symbol_filter_is_passed_through():
  repository = FakeRepository(cycles=[_cycle()])
  notifier = FakeNotifier()
  await _consumer(repository, notifier).handle_query(_msg(_query(symbol="xauusd")))
  assert repository.list_calls[0]["symbol"] == "XAUUSD"


# ── Taking the answer back down ──────────────────────────────────────


async def test_an_answer_is_deleted_once_its_time_is_up(monkeypatch):
  repository = FakeRepository(cycles=[_cycle()])
  notifier = FakeNotifier()
  consumer = _consumer(repository, notifier)

  slept: list[float] = []

  async def fake_sleep(seconds):
    slept.append(seconds)

  monkeypatch.setattr(asyncio, "sleep", fake_sleep)
  await consumer.handle_query(_msg(_query()))
  await asyncio.gather(*list(consumer._deletions))

  assert slept == [900]
  assert notifier.deleted == [(("-1002222", None), "777")]


async def test_stopping_cancels_a_deletion_still_pending():
  repository = FakeRepository(cycles=[_cycle()])
  notifier = FakeNotifier()
  consumer = _consumer(repository, notifier)
  await consumer.handle_query(_msg(_query()))
  assert consumer._deletions
  await consumer.stop()
  assert consumer._deletions == set()
  assert notifier.deleted == []


async def test_a_trade_read_back_is_boxed_like_the_channels_own_copy():
  # The notifier formats nothing for these answers, so the boxing has to happen
  # here — an unboxed body would render as prose and lose the column alignment.
  repository = FakeRepository(scoped=_cycle())
  notifier = FakeNotifier()
  await _consumer(repository, notifier).handle_query(
    _msg(_query(kind="signal", signal_uxid="4330216F2E02A8B9"))
  )
  assert notifier.replies[0][2].startswith("<pre>")


async def test_the_list_is_not_boxed_twice():
  # The table brings its own <pre>; a second one around it is invalid HTML.
  repository = FakeRepository(cycles=[_cycle()])
  notifier = FakeNotifier()
  await _consumer(repository, notifier).handle_query(_msg(_query()))
  text = notifier.replies[0][2]
  assert not text.startswith("<pre>")
  assert text.count("<pre>") == 1


# ── Threading under the question ─────────────────────────────────────


async def test_a_looked_up_trade_replies_to_the_mention():
  repository = FakeRepository(scoped=_cycle())
  notifier = FakeNotifier()
  await _consumer(repository, notifier, FakeCharts()).handle_query(
    _msg(
      _query(kind="signal", signal_uxid="4330216F2E02A8B9", reply_to_message_id=48211)
    )
  )
  assert notifier.rich[0][1] == "48211"


async def test_the_list_replies_to_the_mention():
  repository = FakeRepository(cycles=[_cycle()])
  notifier = FakeNotifier()
  await _consumer(repository, notifier).handle_query(
    _msg(_query(reply_to_message_id=48213))
  )
  assert notifier.replies[0][1] == "48213"


async def test_the_not_found_answer_replies_to_the_mention():
  repository = FakeRepository(scoped=None)
  notifier = FakeNotifier()
  await _consumer(repository, notifier).handle_query(
    _msg(
      _query(kind="signal", signal_uxid="4330216F2E02A8B9", reply_to_message_id=48215)
    )
  )
  assert notifier.replies[0][1] == "48215"


async def test_the_body_fallback_still_replies_to_the_mention():
  # The chart was refused; the body that follows must still thread under the
  # question rather than landing loose in the channel.
  repository = FakeRepository(scoped=_cycle())
  notifier = FakeNotifier()
  notifier.rich_outcome = SendResult(SendOutcome.FAILED, None)
  await _consumer(repository, notifier, FakeCharts()).handle_query(
    _msg(
      _query(kind="signal", signal_uxid="4330216F2E02A8B9", reply_to_message_id=48217)
    )
  )
  assert notifier.replies[0][1] == "48217"


async def test_a_question_with_nothing_to_reply_to_is_posted_plainly():
  # Telegram rejects an empty reply_to_message_id outright, so a missing thread
  # must not become a missing answer.
  repository = FakeRepository(cycles=[_cycle()])
  notifier = FakeNotifier()
  query = _query()
  query = query.model_copy(update={"reply_to_message_id": None})
  await _consumer(repository, notifier).handle_query(_msg(query))
  assert notifier.plain and not notifier.replies


async def test_a_chart_with_nothing_to_reply_to_is_posted_plainly():
  repository = FakeRepository(scoped=_cycle())
  notifier = FakeNotifier()
  query = _query(kind="signal", signal_uxid="4330216F2E02A8B9").model_copy(
    update={"reply_to_message_id": None}
  )
  await _consumer(repository, notifier, FakeCharts()).handle_query(_msg(query))
  assert notifier.plain_rich and not notifier.rich


# ── The deadline, measured where it matters ─────────────────────────


async def test_a_question_that_waited_behind_others_is_shed(monkeypatch):
  """The check after the lock is the one that does the work.

  The question is fresh when it arrives and stale by the time the lock frees up
  — exactly what a burst produces, and what a single arrival-time check misses.
  """
  clock = {"now": _ASKED}
  monkeypatch.setattr(
    broadcast_query_service, "utcnow", lambda: clock["now"], raising=True
  )
  repository = FakeRepository(cycles=[_cycle()])
  notifier = FakeNotifier()
  consumer = _consumer(repository, notifier)

  # Hold the lock, as a longer answer ahead of this one would.
  await consumer._lock.acquire()
  pending = asyncio.create_task(consumer.handle_query(_msg(_query(asked_at=_ASKED))))
  await asyncio.sleep(0)
  # Time passes while it waits its turn.
  clock["now"] = _ASKED + timedelta(seconds=BROADCAST_QUERY_TTL_SECONDS + 1)
  consumer._lock.release()
  await pending

  assert not notifier.replies
  assert not repository.list_calls


async def test_a_question_that_waited_a_little_is_still_answered(monkeypatch):
  clock = {"now": _ASKED}
  monkeypatch.setattr(
    broadcast_query_service, "utcnow", lambda: clock["now"], raising=True
  )
  repository = FakeRepository(cycles=[_cycle()])
  notifier = FakeNotifier()
  consumer = _consumer(repository, notifier)

  await consumer._lock.acquire()
  pending = asyncio.create_task(consumer.handle_query(_msg(_query(asked_at=_ASKED))))
  await asyncio.sleep(0)
  clock["now"] = _ASKED + timedelta(seconds=5)
  consumer._lock.release()
  await pending

  assert notifier.replies
