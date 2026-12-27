"""
tests/test_chart_service.py — QTE's position charts, inside the broadcast message.

What is pinned:
- the envelope is validated before anything touches disk or Telegram;
- the picture lands in the chart folder under its cycle name;
- rich blocks carry the chart on first send, later attachment and updates;
- a plain edit removes the blocks on public expiry or manual cleanup;
- legacy photos keep their caption limit and media replacement flow.

Telegram and Postgres are replaced by recorders, the same ones the dispatcher
tests use.
"""

from __future__ import annotations

import asyncio
import base64
import json
from datetime import datetime, timedelta, timezone
from email import policy
from email.parser import BytesParser
from types import SimpleNamespace

import httpx
import pytest

from broker.constants import (
  CLOSED_MESSAGE_EXPIRY_KEY,
  NOTIFICATION_INCLUDE_SIGNAL_RAW,
  PUBLIC_BROADCAST_CHAT_IDS_KEY,
  SILENT_SIGNAL,
)
from broker.helpers import emoji_constants as em
from broker.helpers.closed_body import is_closed_body
from broker.helpers.message_formatter import (
  TELEGRAM_CAPTION_LIMIT,
  format_broadcast_caption,
  format_broadcast_message,
  visible_length,
)
from broker.nats import CHART_SUBJECT_FILTER, CHART_SUBJECT_PREFIX
from broker.schemas.chart_schema import ChartRedraw, PNG_SIGNATURE, PositionChartMessage
from broker.schemas.core import (
  BroadcastCleanScopeEnum,
  BroadcastStatusEnum,
  BroadcastTelegramStateEnum,
  SignalActionEnum,
)
from broker.services import broadcast_dispatcher as bs
from broker.services.broadcast_dispatcher import BroadcastDispatcher
from broker.services.chart_service import (
  UNKNOWN_ATTACHMENT,
  ChartStore,
  PositionChartConsumer,
)
from broker.services.notification_service import (
  BroadcastNotifier,
  ChatTarget,
  EditOutcome,
  SendOutcome,
  SendResult,
)
from tests.fake_nats_server import NewClientHooks
from tests.test_broadcast_service import (
  FakeBroadcastRepository,
  FakeListener,
  FakeSettingRepository,
  FakeTelegram,
  _cycle_of,
  _payload,
  _writer,
)

CYCLE_UXID = "9F2C4B7E18A3D605"
ENTRY_IMAGE = PNG_SIGNATURE + b"entry chart"
EXIT_IMAGE = PNG_SIGNATURE + b"exit chart"


@pytest.fixture(autouse=True)
def charts_on(monkeypatch):
  monkeypatch.setattr(bs.settings.telegram, "ENABLED", True)
  monkeypatch.setattr(bs.settings.chart, "ENABLED", True)
  monkeypatch.setattr(bs.settings.chart, "CAPTION_LIMIT", 1024)


def _envelope(kind: str = "entry", **overrides) -> dict:
  envelope = {
    "schema_version": 1,
    "strategy": "strat",
    "symbol": "XAUUSD",
    "timeframe": "M15",
    "signal_uxid": CYCLE_UXID.lower(),
    "kind": kind,
    "action": "LONG" if kind == "entry" else "TP2",
    "created_at": "2026-12-05T10:15:00+00:00"
    if kind == "entry"
    else "2026-12-05T18:30:00+00:00",
    "caption": "ignored by the broker",
    "demo": False,
    "image_png": base64.b64encode(
      ENTRY_IMAGE if kind == "entry" else EXIT_IMAGE
    ).decode(),
  }
  envelope.update(overrides)
  return envelope


def _chart(kind: str = "entry", **overrides) -> PositionChartMessage:
  return PositionChartMessage.model_validate(_envelope(kind, **overrides))


class ChartRepository(FakeBroadcastRepository):
  async def find_cycle_id(self, *, symbol, strategy, signal_uxid):
    cycle = self.cycles.get((symbol, strategy, signal_uxid))
    return None if cycle is None else cycle.id


class ChartTelegram(FakeTelegram):
  """Record rich, text and legacy edits separately."""

  def __init__(self, *, rich_outcome=EditOutcome.OK, text_outcome=None, **keywords):
    super().__init__(**keywords)
    self.rich_sent: list[tuple[str, bytes, str]] = []
    self.legacy_edits: list[tuple[str, str, bytes, str]] = []
    self.rich_edits: list[tuple[str, str, bytes, str]] = []
    self.caption_edits: list[tuple[str, str, str]] = []
    self.rich_outcome = rich_outcome
    self.text_outcome = text_outcome
    self.rich_send_fails = False
    self.caption_outcome = EditOutcome.OK

  async def edit_message(self, chat, message_id, text, *, image_png=None):
    if image_png is not None:
      self.rich_edits.append((chat.chat_id, message_id, image_png, text))
      return self.text_outcome or self.rich_outcome
    self.edited.append((chat.chat_id, message_id, text))
    return self.text_outcome or self.edit_outcome

  async def send_rich_message(self, chat, image_png, text):
    self.rich_sent.append((chat.chat_id, image_png, text))
    if self.rich_send_fails:
      return SendResult(SendOutcome.FAILED, None)
    self._next_id += 1
    return SendResult(SendOutcome.OK, str(self._next_id))

  async def edit_photo(self, chat, message_id, image_png, caption):
    self.legacy_edits.append((chat.chat_id, message_id, image_png, caption))
    return self.rich_outcome

  async def edit_caption(self, chat, message_id, caption):
    self.caption_edits.append((chat.chat_id, message_id, caption))
    return self.caption_outcome


def _setup(tmp_path, *, telegram=None, settings_values=None, public=""):
  writer, repo = _writer(ChartRepository())
  store = ChartStore(tmp_path)
  channel = telegram or ChartTelegram()
  values = dict(settings_values or {})
  values.setdefault(PUBLIC_BROADCAST_CHAT_IDS_KEY, public)
  dispatcher = BroadcastDispatcher(
    repository=repo,
    setting_repository=FakeSettingRepository(**values),
    notifier=channel,
    listener=FakeListener(),
    private_chat_ids=["-100"],
    charts=store,
  )
  return writer, repo, store, dispatcher, channel


async def _attach(dispatcher) -> bool:
  return await dispatcher.attach_chart(
    symbol="XAUUSD", strategy="strat", signal_uxid=CYCLE_UXID
  )


# ── Envelope ───────────────────────────────────────────────────────────────


def test_envelope_normalises_the_uxid_and_decodes_the_png():
  chart = _chart()
  assert chart.signal_uxid == CYCLE_UXID
  assert chart.image_bytes(10_000) == ENTRY_IMAGE


@pytest.mark.parametrize(
  "overrides",
  [
    {"signal_uxid": "not-a-uxid"},
    {"symbol": "../../etc"},
    {"timeframe": "M15/x"},
    {"schema_version": 2},
    {"kind": "tp1"},
  ],
)
def test_envelope_refuses_what_could_misfile_a_chart(overrides):
  with pytest.raises(ValueError):
    PositionChartMessage.model_validate(_envelope(**overrides))


def test_image_must_be_a_png_within_the_limit():
  not_png = _chart(image_png=base64.b64encode(b"GIF89a").decode())
  with pytest.raises(ValueError):
    not_png.image_bytes(10_000)
  with pytest.raises(ValueError):
    _chart().image_bytes(4)


# ── Store ──────────────────────────────────────────────────────────────────


def test_store_names_the_png_by_cycle_and_tracks_the_latest(tmp_path):
  store = ChartStore(tmp_path)
  path = store.save(_chart(), ENTRY_IMAGE)

  assert path.name == f"XAUUSD_M15_{CYCLE_UXID}_20261205T101500Z.png"
  assert path.read_bytes() == ENTRY_IMAGE
  latest = store.latest("XAUUSD", "strat", CYCLE_UXID)
  assert latest.name == path.name and latest.png == ENTRY_IMAGE

  store.mark_attached("XAUUSD", "strat", CYCLE_UXID, "-100", path.name)
  assert store.attached("XAUUSD", "strat", CYCLE_UXID) == {"-100": path.name}
  # Another strategy's cycle with the same uxid is not this one.
  assert store.latest("XAUUSD", "other", CYCLE_UXID) is None


def test_a_late_entry_chart_does_not_replace_the_exit(tmp_path):
  store = ChartStore(tmp_path)
  exit_path = store.save(_chart("exit"), EXIT_IMAGE)
  store.save(_chart(), ENTRY_IMAGE)

  assert store.latest("XAUUSD", "strat", CYCLE_UXID).name == exit_path.name


@pytest.mark.parametrize("exit_first", [False, True])
def test_same_second_charts_keep_both_pictures(tmp_path, exit_first):
  store = ChartStore(tmp_path)
  entry = _chart()
  closing = _chart("exit", created_at=entry.created_at)
  pictures = [(entry, ENTRY_IMAGE), (closing, EXIT_IMAGE)]
  if exit_first:
    pictures.reverse()
  for chart, image in pictures:
    store.save(chart, image)

  running = store.latest("XAUUSD", "strat", CYCLE_UXID, closed=False)
  closed = store.latest("XAUUSD", "strat", CYCLE_UXID)
  assert running.name != closed.name
  assert running.png == ENTRY_IMAGE and closed.png == EXIT_IMAGE


# ── Consumer ───────────────────────────────────────────────────────────────


class FakeMsg:
  def __init__(self, envelope: dict):
    self.data = json.dumps(envelope).encode()
    self.subject = f"{CHART_SUBJECT_PREFIX}.strat"


class FakeNC:
  def __init__(self):
    self.subscribed: list[str] = []

  async def subscribe(self, subject, cb=None):
    self.subscribed.append(subject)

    async def _unsubscribe():
      return None

    return SimpleNamespace(unsubscribe=_unsubscribe)


class FakeConn(NewClientHooks):
  def __init__(self):
    self.nc = FakeNC()


class FakeAttacher:
  def set_chart_retry(self, callback):
    self.retry = callback

  def __init__(self, answers=(True,)):
    self.answers = list(answers)
    self.calls: list[tuple[str, str, str]] = []

  async def attach_chart(self, *, symbol, strategy, signal_uxid):
    self.calls.append((symbol, strategy, signal_uxid))
    return self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]


def _consumer(tmp_path, attacher, **keywords):
  return PositionChartConsumer(
    attacher=attacher,
    store=ChartStore(tmp_path),
    connection=FakeConn(),
    retry_delays=(0.01,),
    retry_seconds=keywords.pop("retry_seconds", 5.0),
  )


async def _drain(consumer: PositionChartConsumer) -> None:
  await asyncio.wait_for(asyncio.gather(*consumer._tasks.values()), 2)


async def test_a_chart_is_stored_then_handed_to_the_dispatcher(tmp_path):
  attacher = FakeAttacher()
  consumer = _consumer(tmp_path, attacher)

  await consumer.handle_chart(FakeMsg(_envelope()))
  await _drain(consumer)

  assert attacher.calls == [("XAUUSD", "strat", CYCLE_UXID)]
  assert list(tmp_path.glob("*.png"))


async def test_a_refused_envelope_reaches_neither_disk_nor_telegram(tmp_path):
  attacher = FakeAttacher()
  consumer = _consumer(tmp_path, attacher)

  await consumer.handle_chart(FakeMsg(_envelope(symbol="../x")))

  assert attacher.calls == []
  assert not list(tmp_path.iterdir())


async def test_a_refused_attach_is_retried_until_it_lands(tmp_path):
  attacher = FakeAttacher(answers=(False, False, True))
  consumer = _consumer(tmp_path, attacher)

  await consumer.handle_chart(FakeMsg(_envelope()))
  await _drain(consumer)

  assert len(attacher.calls) == 3


async def test_a_refused_attach_gives_up_after_the_retry_window(tmp_path):
  attacher = FakeAttacher(answers=(False,))
  consumer = _consumer(tmp_path, attacher, retry_seconds=0.05)

  await consumer.handle_chart(FakeMsg(_envelope()))
  await _drain(consumer)

  assert consumer._tasks == {}
  assert len(attacher.calls) >= 2


async def test_a_chart_arriving_mid_attach_gets_one_more_pass(tmp_path):
  release = asyncio.Event()
  calls: list[int] = []

  class SlowAttacher(FakeAttacher):
    async def attach_chart(self, **_):
      calls.append(1)
      if len(calls) == 1:
        await release.wait()
      return True

  consumer = _consumer(tmp_path, SlowAttacher())
  await consumer.handle_chart(FakeMsg(_envelope()))
  await asyncio.sleep(0.01)
  await consumer.handle_chart(FakeMsg(_envelope("exit")))
  release.set()
  await _drain(consumer)

  assert len(calls) == 2


async def test_start_subscribes_to_the_chart_subject(tmp_path):
  consumer = _consumer(tmp_path, FakeAttacher())
  await consumer.start()
  assert consumer._conn.nc.subscribed == [CHART_SUBJECT_FILTER]
  await consumer.stop()


# ── Dispatcher: the message carries the chart ──────────────────────────────


async def test_a_chart_that_came_first_is_posted_as_the_message(tmp_path):
  writer, repo, store, dispatcher, channel = _setup(tmp_path)
  path = store.save(_chart(), ENTRY_IMAGE)

  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)

  assert channel.sent == []
  [(chat_id, image, caption)] = channel.rich_sent
  assert (chat_id, image) == ("-100", ENTRY_IMAGE)
  assert "LONG XAUUSD" in caption
  assert repo.chats[cycle.id]["-100"].message == caption
  assert store.attached("XAUUSD", "strat", CYCLE_UXID) == {"-100": f"rich:{path.name}"}


async def test_a_late_chart_turns_the_text_message_into_a_rich_message(tmp_path):
  writer, repo, store, dispatcher, channel = _setup(tmp_path)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  chat = repo.chats[cycle.id]["-100"]
  seq_before = chat.delivered_seq

  path = store.save(_chart(), ENTRY_IMAGE)
  assert await _attach(dispatcher) is True

  [(chat_id, message_id, image, caption)] = channel.rich_edits
  assert (chat_id, message_id, image) == ("-100", chat.message_id, ENTRY_IMAGE)
  assert "LONG XAUUSD" in caption
  assert chat.message == caption
  # The body is not newer, only its picture: the write log is not involved.
  assert chat.delivered_seq == seq_before
  assert store.attached("XAUUSD", "strat", CYCLE_UXID) == {"-100": f"rich:{path.name}"}
  # Nothing left to attach: a second call touches nothing.
  assert await _attach(dispatcher) is True
  assert len(channel.rich_edits) == 1


async def test_a_rich_update_keeps_the_entry_chart(tmp_path):
  writer, repo, store, dispatcher, channel = _setup(tmp_path)
  store.save(_chart(), ENTRY_IMAGE)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)

  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)

  assert channel.edited == []
  [(chat_id, _, image, caption)] = channel.rich_edits
  assert image == ENTRY_IMAGE and not channel.caption_edits
  assert chat_id == "-100"
  assert "TP1" in caption
  # The edit still gets its reply notice, under the same message.
  assert channel.replied


async def test_the_exit_chart_replaces_the_picture_with_the_latest_body(tmp_path):
  writer, repo, store, dispatcher, channel = _setup(tmp_path)
  store.save(_chart(), ENTRY_IMAGE)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.TP2))
  await dispatcher.dispatch(cycle.id)

  exit_path = store.save(_chart("exit"), EXIT_IMAGE)
  assert await _attach(dispatcher) is True

  [entry_update, (_, _, image, caption)] = channel.rich_edits
  assert entry_update[2] == ENTRY_IMAGE
  assert image == EXIT_IMAGE
  assert "TP2" in caption
  assert (
    store.attached("XAUUSD", "strat", CYCLE_UXID)["-100"] == f"rich:{exit_path.name}"
  )


async def test_an_early_exit_waits_for_closed_in_private_and_public_chats(tmp_path):
  writer, repo, store, dispatcher, channel = _setup(tmp_path, public="-200")
  store.save(_chart(), ENTRY_IMAGE)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  assert len(channel.rich_sent) == 2
  original_ids = {chat: row.message_id for chat, row in repo.chats[cycle.id].items()}

  store.save(_chart("exit", action="R_SL"), EXIT_IMAGE)
  assert await _attach(dispatcher) is True
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)
  assert [edit[2] for edit in channel.rich_edits] == [ENTRY_IMAGE, ENTRY_IMAGE]
  assert not channel.caption_edits
  channel.rich_edits.clear()

  await writer.broadcast(_payload(action=SignalActionEnum.R_SL))
  await dispatcher.dispatch(cycle.id)
  assert await _attach(dispatcher) is True
  assert len(channel.rich_edits) == 2
  for chat, message_id, picture, caption in channel.rich_edits:
    assert message_id == original_ids[chat]
    assert picture == EXIT_IMAGE
    assert is_closed_body(caption) and "R_SL" in caption
  assert len(channel.rich_sent) == 2


async def test_exit_before_first_message_does_not_advertise_an_open_trade_as_closed(
  tmp_path,
):
  writer, repo, store, dispatcher, channel = _setup(tmp_path)
  store.save(_chart("exit"), EXIT_IMAGE)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  assert not channel.rich_sent
  assert not channel.rich_edits

  await writer.broadcast(_payload(action=SignalActionEnum.TP2))
  await dispatcher.dispatch(cycle.id)
  [(_, _, image, caption)] = channel.rich_edits
  assert image == EXIT_IMAGE and is_closed_body(caption)


@pytest.mark.parametrize("early", [True, False])
@pytest.mark.parametrize(
  ("inferred", "actual"),
  [("R_SL", "SL"), ("SL", "SL"), ("TP2", "FLAT"), (None, "TP")],
)
async def test_worker_close_uses_its_own_action_time_and_price(
  tmp_path, early, inferred, actual
):
  writer, repo, store, dispatcher, channel = _setup(tmp_path, public="-200")
  consumer = _consumer(tmp_path, dispatcher)
  await consumer.start()
  store.save(_chart(), ENTRY_IMAGE)
  await writer.broadcast(_payload(timeframe="15"))
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  corrected = EXIT_IMAGE + b" worker"
  requests = []

  async def request(subject, body, timeout):
    assert subject == "CHART_REDRAW"
    redraw = ChartRedraw.model_validate_json(body)
    requests.append(redraw)
    return FakeMsg(
      _envelope(
        "exit",
        action=redraw.action,
        exit_at=redraw.exit_at.isoformat(),
        exit_price=redraw.exit_price,
        image_png=base64.b64encode(corrected).decode(),
      )
    )

  consumer._conn.nc.request = request
  stale = FakeMsg(
    _envelope(
      "exit", action=inferred or "TP", exit_at="2026-12-15T07:30:00Z", exit_price=100.0
    )
  )
  if early and inferred:
    await consumer.handle_chart(stale)
    await _drain(consumer)
    assert not channel.rich_edits and not requests

  closed = datetime(2026, 12, 17, 9, 27, tzinfo=timezone.utc)
  await writer.broadcast(_payload(action=SignalActionEnum(actual), timestamp=closed))
  cycle.events[-1].update(source="WORKERS", price=95.25)
  await dispatcher.dispatch(cycle.id)
  await _drain(consumer)
  if inferred:
    # A delayed inference, even after a restart, cannot replace the redraw.
    await consumer.handle_chart(stale)
    await _drain(consumer)
  assert len(requests) == 1
  assert requests[0].action == actual and requests[0].exit_at == closed
  assert requests[0].exit_price == 95.25
  assert len(channel.rich_sent) == 2
  assert [edit[2] for edit in channel.rich_edits] == [ENTRY_IMAGE] * 2 + [corrected] * 2
  for _, _, image, caption in channel.rich_edits[-2:]:
    assert image == corrected
    assert is_closed_body(caption) and actual in caption
  await consumer.stop()


@pytest.mark.parametrize(
  "mismatch",
  [
    {"symbol": "XAGUSD"},
    {"signal_uxid": "1" * 16},
    {"action": "TP2"},
    {"exit_at": "2026-12-15T07:30:00Z"},
    {"exit_price": 120.0},
    {"demo": True},
  ],
)
async def test_refuse_incorrect_redraw_and_keep_closed_caption(tmp_path, mismatch):
  writer, repo, store, dispatcher, channel = _setup(tmp_path)
  consumer = _consumer(tmp_path, dispatcher, retry_seconds=0)
  await consumer.start()
  store.save(_chart(), ENTRY_IMAGE)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  store.save(_chart("exit", action="R_SL"), EXIT_IMAGE)
  replies = []

  async def request(subject, body, timeout):
    envelope = _envelope(
      "exit", action="SL", exit_price=100.0, exit_at="2026-01-01T00:00:00Z"
    )
    envelope.update(mismatch)
    replies.append(envelope)
    return FakeMsg(envelope)

  consumer._conn.nc.request = request
  await writer.broadcast(_payload(action=SignalActionEnum.SL))
  await dispatcher.dispatch(cycle.id)
  await _drain(consumer)
  assert len(replies) == 1
  assert [edit[2] for edit in channel.rich_edits] == [ENTRY_IMAGE]
  assert is_closed_body(channel.rich_edits[-1][-1])
  assert len(list(tmp_path.glob("*.png"))) == 2
  await consumer.stop()


async def test_missing_worker_price_never_substitutes_an_inferred_result(tmp_path):
  writer, repo, store, dispatcher, channel = _setup(tmp_path)
  store.save(_chart(), ENTRY_IMAGE)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  store.save(_chart("exit", action="TP2"), EXIT_IMAGE)
  await writer.broadcast(_payload(action=SignalActionEnum.FLAT))
  cycle.events[-1].update(source="WORKERS", price=None)
  await dispatcher.dispatch(cycle.id)
  assert await _attach(dispatcher) is True
  assert [edit[2] for edit in channel.rich_edits] == [ENTRY_IMAGE]
  assert is_closed_body(channel.rich_edits[-1][-1])


async def test_timed_out_redraw_rechecks_the_close_before_retry(tmp_path):
  writer, repo, store, dispatcher, channel = _setup(tmp_path)
  consumer = _consumer(tmp_path, dispatcher)
  await consumer.start()
  store.save(_chart(), ENTRY_IMAGE)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.SL))
  cycle.events[-1].update(source="WORKERS")
  requests = []

  async def request(subject, body, timeout):
    requests.append(subject)
    if len(requests) == 1:
      raise TimeoutError
    return FakeMsg(
      _envelope("exit", action="SL", exit_price=100.0, exit_at="2026-01-01T00:00:00Z")
    )

  consumer._conn.nc.request = request
  await dispatcher.dispatch(cycle.id)
  await _drain(consumer)
  assert requests == ["CHART_REDRAW", "CHART_REDRAW"]
  assert [edit[2] for edit in channel.rich_edits] == [ENTRY_IMAGE, EXIT_IMAGE]
  await consumer.stop()


async def test_refused_early_chart_retries_only_the_failed_chat_without_notices(
  tmp_path,
):
  writer, repo, store, dispatcher, channel = _setup(tmp_path, public="-200")
  consumer = _consumer(tmp_path, dispatcher)
  await consumer.start()
  store.save(_chart(), ENTRY_IMAGE)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  await consumer.handle_chart(FakeMsg(_envelope("exit")))
  await _drain(consumer)
  assert not channel.rich_edits and not consumer._tasks
  original = channel.edit_message

  async def refuse_first(*arguments, **kwargs):
    outcome = await original(*arguments, **kwargs)
    if kwargs.get("image_png") and len(channel.rich_edits) == 1:
      return EditOutcome.FAILED
    return outcome

  channel.edit_message = refuse_first
  await writer.broadcast(_payload(action=SignalActionEnum.TP2))
  await dispatcher.dispatch(cycle.id)
  notices = list(channel.replied)
  await _drain(consumer)
  await dispatcher.dispatch(cycle.id)
  first, second, retry = channel.rich_edits
  assert first == retry and first[0] != second[0]
  assert len(channel.rich_sent) == 2 and channel.replied == notices
  assert len(set(store.attached("XAUUSD", "strat", CYCLE_UXID).values())) == 1
  assert not consumer._tasks
  await consumer.stop()


async def test_a_refused_rich_message_still_posts_the_cycle_as_text(tmp_path):
  writer, repo, store, dispatcher, channel = _setup(tmp_path)
  channel.rich_send_fails = True
  store.save(_chart(), ENTRY_IMAGE)

  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)

  assert len(channel.rich_sent) == 1
  assert len(channel.sent) == 1
  assert repo.chats[cycle.id]["-100"].message_id
  assert store.attached("XAUUSD", "strat", CYCLE_UXID) == {}
  # The next attach restores the chart in the same message.
  assert await _attach(dispatcher) is True
  assert len(channel.rich_edits) == 1


async def test_a_deleted_rich_message_resent_as_text_is_edited_as_text(tmp_path):
  writer, repo, store, dispatcher, channel = _setup(tmp_path)
  path = store.save(_chart(), ENTRY_IMAGE)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  # The PNG is gone from disk and the photo from the chat.
  path.unlink()
  channel.edit_outcome = EditOutcome.MISSING

  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)

  assert len(channel.sent) == 1
  assert store.attached("XAUUSD", "strat", CYCLE_UXID) == {}


async def test_a_chart_before_its_cycle_waits_for_the_first_send(tmp_path):
  _, _, store, dispatcher, channel = _setup(tmp_path)
  store.save(_chart(), ENTRY_IMAGE)

  # Not recorded yet: nothing to attach to, and nothing to retry either.
  assert await _attach(dispatcher) is True
  assert channel.rich_edits == [] and channel.rich_sent == []


@pytest.mark.parametrize("scope", list(BroadcastCleanScopeEnum))
async def test_a_late_chart_retry_cannot_restore_an_admin_cleaned_copy(tmp_path, scope):
  writer, repo, store, dispatcher, channel = _setup(tmp_path, public="-200")
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  if scope == BroadcastCleanScopeEnum.CLOSED:
    await writer.broadcast(_payload(action=SignalActionEnum.TP2))
    cycle.expires_at = datetime.now(timezone.utc) + timedelta(days=3)
    await dispatcher.dispatch(cycle.id)
    store.save(_chart("exit"), EXIT_IMAGE)
  else:
    store.save(_chart(), ENTRY_IMAGE)

  channel.rich_outcome = EditOutcome.FAILED
  assert await _attach(dispatcher) is False
  await dispatcher.clean_cycle(cycle.id, scope=scope)
  channel.rich_edits.clear()
  channel.rich_outcome = EditOutcome.OK
  assert await _attach(dispatcher) is True
  assert channel.rich_edits == []
  public = repo.chats[cycle.id]["-200"]
  assert public.message == f"[CLOSED]Signal: {CYCLE_UXID}"
  assert public.telegram_state is BroadcastTelegramStateEnum.CLEANED


async def test_disabling_expiry_does_not_restore_a_collapsed_caption(tmp_path):
  writer, repo, store, dispatcher, channel = _setup(tmp_path, public="-200")
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.TP2))
  cycle.expires_at = datetime.now(timezone.utc) - timedelta(hours=1)
  await dispatcher.collapse_expired_cycle(cycle.id)
  dispatcher._settings.values[CLOSED_MESSAGE_EXPIRY_KEY] = "0"
  store.save(_chart("exit"), EXIT_IMAGE)

  assert await _attach(dispatcher) is True
  assert [edit[0] for edit in channel.rich_edits] == ["-100"]
  assert repo.chats[cycle.id]["-200"].message == f"[CLOSED]Signal: {CYCLE_UXID}"


async def test_a_refused_media_edit_asks_for_a_retry(tmp_path):
  telegram = ChartTelegram(rich_outcome=EditOutcome.FAILED)
  writer, repo, store, dispatcher, _ = _setup(tmp_path, telegram=telegram)
  await writer.broadcast(_payload())
  await dispatcher.dispatch(_cycle_of(repo).id)
  store.save(_chart(), ENTRY_IMAGE)

  assert await _attach(dispatcher) is False
  assert store.attached("XAUUSD", "strat", CYCLE_UXID) == {}


async def test_a_refused_picture_still_lets_the_body_through(tmp_path):
  telegram = ChartTelegram(rich_outcome=EditOutcome.FAILED)
  writer, repo, store, dispatcher, channel = _setup(tmp_path, telegram=telegram)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  store.save(_chart(), ENTRY_IMAGE)

  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)

  assert len(channel.rich_edits) == 1
  # Still a text message: the TP1 body goes out as a text edit.
  assert "TP1" in channel.edited[-1][2]
  assert repo.chats[cycle.id]["-100"].delivered_seq == cycle.last_seq
  assert store.attached("XAUUSD", "strat", CYCLE_UXID) == {}


async def test_a_text_message_the_index_calls_a_photo_is_edited_as_text(tmp_path):
  writer, repo, store, dispatcher, channel = _setup(tmp_path)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  store.mark_attached("XAUUSD", "strat", CYCLE_UXID, "-100", UNKNOWN_ATTACHMENT)
  channel.caption_outcome = EditOutcome.NOT_CAPTION

  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)

  assert len(channel.caption_edits) == 1
  assert "TP1" in channel.edited[-1][2]
  assert repo.chats[cycle.id]["-100"].delivered_seq == cycle.last_seq
  assert store.attached("XAUUSD", "strat", CYCLE_UXID) == {}


def test_two_strategies_on_one_symbol_and_uxid_keep_separate_indexes(tmp_path):
  store = ChartStore(tmp_path)
  store.save(_chart(), ENTRY_IMAGE)
  store.mark_attached("XAUUSD", "strat", CYCLE_UXID, "-100", "a.png")
  store.save(_chart(strategy="other"), ENTRY_IMAGE)

  assert store.attached("XAUUSD", "strat", CYCLE_UXID) == {"-100": "a.png"}
  assert store.latest("XAUUSD", "other", CYCLE_UXID) is not None


async def test_a_deleted_message_is_left_to_the_next_pass(tmp_path):
  telegram = ChartTelegram(rich_outcome=EditOutcome.MISSING)
  writer, repo, store, dispatcher, _ = _setup(tmp_path, telegram=telegram)
  await writer.broadcast(_payload())
  await dispatcher.dispatch(_cycle_of(repo).id)
  store.save(_chart(), ENTRY_IMAGE)

  assert await _attach(dispatcher) is True


async def test_silenced_broadcasting_attaches_nothing(tmp_path):
  writer, repo, store, dispatcher, channel = _setup(tmp_path)
  await writer.broadcast(_payload())
  await dispatcher.dispatch(_cycle_of(repo).id)
  dispatcher._settings.values[SILENT_SIGNAL] = "1"
  store.save(_chart(), ENTRY_IMAGE)

  assert await _attach(dispatcher) is True
  assert channel.rich_edits == []


async def test_charts_off_keeps_the_text_message(tmp_path, monkeypatch):
  monkeypatch.setattr(bs.settings.chart, "ENABLED", False)
  writer, repo, store, dispatcher, channel = _setup(tmp_path)
  store.save(_chart(), ENTRY_IMAGE)

  await writer.broadcast(_payload())
  await dispatcher.dispatch(_cycle_of(repo).id)

  assert channel.rich_sent == []
  assert len(channel.sent) == 1
  assert await _attach(dispatcher) is True
  assert channel.rich_edits == []


async def test_a_photo_the_index_forgot_is_edited_through_its_caption(tmp_path):
  telegram = ChartTelegram(text_outcome=EditOutcome.NOT_TEXT)
  writer, repo, store, dispatcher, channel = _setup(tmp_path, telegram=telegram)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)

  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)

  assert len(channel.caption_edits) == 1
  assert repo.chats[cycle.id]["-100"].delivered_seq == cycle.last_seq
  assert store.attached("XAUUSD", "strat", CYCLE_UXID) == {"-100": UNKNOWN_ATTACHMENT}
  # A chart arriving afterwards is still attached.
  store.save(_chart(), ENTRY_IMAGE)
  assert await _attach(dispatcher) is True
  assert len(channel.legacy_edits) == 1


async def test_attaching_waits_for_a_dispatch_of_the_same_cycle(tmp_path):
  writer, repo, store, dispatcher, channel = _setup(tmp_path)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))

  # Hold the dispatch inside the lock on a slow edit.
  release = asyncio.Event()
  original_edit = channel.edit_message

  async def slow_edit(chat, message_id, text, **kwargs):
    await release.wait()
    return await original_edit(chat, message_id, text, **kwargs)

  channel.edit_message = slow_edit
  dispatch = asyncio.create_task(dispatcher.dispatch(cycle.id))
  await asyncio.sleep(0.01)
  store.save(_chart(), ENTRY_IMAGE)
  attach = asyncio.create_task(_attach(dispatcher))
  await asyncio.sleep(0.01)

  assert channel.rich_edits == []
  release.set()
  await asyncio.wait_for(asyncio.gather(dispatch, attach), 2)
  # The media edit came after the TP1 body, and carries it.
  [(_, _, _, caption)] = channel.rich_edits
  assert "TP1" in caption


# ── Caption budget ─────────────────────────────────────────────────────────


def _long_cycle(action_count: int):
  start = datetime(2026, 12, 5, 9, tzinfo=timezone.utc)
  events = [
    {
      "action": "LONG",
      "price": 2345.1,
      "quantity": 0.05,
      "sl": 2338.0,
      "tp1": 2352.0,
      "tp2": 2360.0,
      "timestamp": start.isoformat(),
      "indicators": {f"indicator_{index}": index * 1.5 for index in range(40)},
      "inputs": {f"input_{index}": "value" for index in range(20)},
    }
  ]
  for index in range(action_count):
    events.append(
      {
        "action": "R_SL",
        "price": 2345.1 + index,
        "sl": 2340.0 + index,
        "timestamp": (start + timedelta(minutes=15 * index)).isoformat(),
      }
    )
  return SimpleNamespace(
    symbol="XAUUSD",
    strategy="strat",
    signal_uxid=CYCLE_UXID,
    timeframe="15",
    status="RUNNING",
    events=events,
  )


def test_a_caption_that_fits_is_the_full_body():
  record = _long_cycle(1)
  assert format_broadcast_caption(record) == format_broadcast_message(record)


def test_a_long_cycle_is_cut_to_the_caption_limit_keeping_the_newest_action():
  record = _long_cycle(30)
  full = format_broadcast_message(record, include_raw=True, include_meta=True)
  assert visible_length(full) > TELEGRAM_CAPTION_LIMIT

  caption = format_broadcast_caption(record, include_raw=True, include_meta=True)

  assert visible_length(caption) <= TELEGRAM_CAPTION_LIMIT
  assert "indicator_0" not in caption
  assert "earlier action(s) not shown" in caption
  assert "2374.1" in caption  # the newest R_SL's price
  assert caption.count("<pre>") == caption.count("</pre>")


def test_a_limit_above_telegrams_is_clamped():
  record = _long_cycle(30)
  caption = format_broadcast_caption(record, include_meta=True, limit=5000)
  assert visible_length(caption) <= TELEGRAM_CAPTION_LIMIT


def test_a_tiny_limit_is_raised_so_the_position_box_still_fits():
  record = _long_cycle(30)
  caption = format_broadcast_caption(record, include_meta=True, limit=50)
  assert visible_length(caption) <= 300
  assert "XAUUSD" in caption


def test_visible_length_ignores_tags_and_counts_entities_once():
  assert visible_length("<b>a&lt;b</b>") == 3


async def test_rich_private_body_keeps_all_boxes_with_raw_on(tmp_path):
  values = {NOTIFICATION_INCLUDE_SIGNAL_RAW: "1"}
  writer, repo, store, dispatcher, channel = _setup(tmp_path, settings_values=values)
  store.save(_chart(), ENTRY_IMAGE)
  await writer.broadcast(_payload())
  await dispatcher.dispatch(_cycle_of(repo).id)

  [(_, _, body)] = channel.rich_sent
  assert body == format_broadcast_message(
    _cycle_of(repo), include_raw=True, include_meta=True
  )


# ── Bot API calls ──────────────────────────────────────────────────────────


@pytest.fixture
def telegram_requests(monkeypatch):
  requests: list[httpx.Request] = []
  answers: list[httpx.Response | httpx.RequestError] = []

  def answer(request: httpx.Request) -> httpx.Response:
    requests.append(request)
    if answers:
      response = answers.pop(0)
      if isinstance(response, httpx.RequestError):
        raise response
      return response
    return httpx.Response(200, json={"ok": True, "result": {"message_id": 901}})

  real_client = httpx.AsyncClient

  def client_factory(*arguments, **keywords):
    keywords["transport"] = httpx.MockTransport(answer)
    return real_client(*arguments, **keywords)

  monkeypatch.setattr(httpx, "AsyncClient", client_factory)
  return requests, answers


def _notifier() -> BroadcastNotifier:
  notifier = BroadcastNotifier(bot_token="123:ABC")
  notifier.enabled = True
  return notifier


def _uploaded_blocks(request: httpx.Request, image: bytes) -> list[dict]:
  """Read exactly the multipart form that would reach the Bot API."""
  content_type = request.headers["content-type"]
  message = BytesParser(policy=policy.default).parsebytes(
    f"Content-Type: {content_type}\r\n\r\n".encode() + request.content
  )
  fields = {
    part.get_param("name", header="content-disposition"): part.get_payload(decode=True)
    for part in message.iter_parts()
  }
  assert fields["chart"] == image
  assert not {"text", "caption", "parse_mode", "media"}.intersection(fields)
  if request.url.path.endswith("/editMessageText"):
    assert fields["message_id"] == b"901"
  rich = json.loads(fields["rich_message"])
  assert rich["skip_entity_detection"]
  photo, *body = rich["blocks"]
  assert photo == {
    "type": "photo",
    "photo": {"type": "photo", "media": "attach://chart"},
  }
  return body


async def test_rich_blocks_preserve_boxes_and_show_literal_data(telegram_requests):
  requests, _ = telegram_requests
  notifier = _notifier()
  target = ChatTarget("-100", 7)
  text = "A &amp; B\n</pre>\n<pre>Worker  &lt;one&gt;\n" + "x" * 1050
  await notifier.send_rich_message(target, ENTRY_IMAGE, text)
  await notifier.edit_message(
    target,
    "901",
    f"{em.LONG}{em.TP2} LONG <code>A.b</code> &amp; B · M15 · TP2\nEntry 42.407\nSignal: 9F2C",
    image_png=EXIT_IMAGE,
  )
  sent, edited = requests
  assert sent.url.path.endswith("/sendRichMessage")
  assert b'name="message_thread_id"\r\n\r\n7' in sent.content
  assert _uploaded_blocks(sent, ENTRY_IMAGE) == [
    {"type": "pre", "text": "A & B"},
    {"type": "pre", "text": "Worker  <one>\n" + "x" * 1050},
  ]
  assert edited.url.path.endswith("/editMessageText")
  # One block per line, and the <code> that guards a domain-like symbol from
  # link detection is gone: the text is literal here.
  assert _uploaded_blocks(edited, EXIT_IMAGE) == [
    {"type": "paragraph", "text": f"{em.LONG}{em.TP2} LONG A.b & B · M15 · TP2"},
    {"type": "paragraph", "text": "Entry 42.407"},
    {"type": "paragraph", "text": "Signal: 9F2C"},
  ]


@pytest.mark.parametrize("late", [False, True])
@pytest.mark.parametrize("trigger", ["midnight", "admin", "delivery"])
async def test_rich_chart_collapses_to_plain_text_in_place(
  tmp_path, telegram_requests, late, trigger
):
  requests, _ = telegram_requests
  writer, repo, store, dispatcher, _ = _setup(
    tmp_path, telegram=_notifier(), public="-200"
  )
  if not late:
    store.save(_chart(), ENTRY_IMAGE)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  public = repo.chats[cycle.id]["-200"]
  assert requests[-1].url.path.endswith("/sendMessage" if late else "/sendRichMessage")
  if late:
    store.save(_chart(), ENTRY_IMAGE)
    assert await _attach(dispatcher) is True
    assert requests[-1].url.path.endswith("/editMessageText")
  body = _uploaded_blocks(requests[-1], ENTRY_IMAGE)
  assert all("Signal info:" not in block["text"] for block in body)
  await writer.broadcast(_payload(action=SignalActionEnum.TP2))
  store.save(_chart("exit"), EXIT_IMAGE)
  cycle.expires_at = datetime.now(timezone.utc) - timedelta(days=4)
  requests.clear()
  if trigger == "midnight":
    await dispatcher.collapse_expired_cycle(cycle.id)
  elif trigger == "admin":
    await dispatcher.clean_cycle(cycle.id, scope=BroadcastCleanScopeEnum.CLOSED)
  else:
    await dispatcher.dispatch(cycle.id)
  [edit] = [
    request
    for request in requests
    if request.headers["content-type"] == "application/json"
  ]
  assert edit.url.path.endswith("/editMessageText")
  payload = json.loads(edit.content)
  assert "rich_message" not in payload and "media" not in payload
  assert payload["text"] == public.message == f"[CLOSED]Signal: {CYCLE_UXID}"
  assert payload["message_id"] == public.message_id == "901"
  assert payload["chat_id"] == "-200"
  attachments = store.attached("XAUUSD", "strat", CYCLE_UXID)
  assert "-200" not in attachments and attachments["-100"].startswith("rich:")
  assert public.telegram_state == (
    BroadcastTelegramStateEnum.CLEANED
    if trigger == "admin"
    else BroadcastTelegramStateEnum.EXPIRED
  )
  requests.clear()
  assert await _attach(dispatcher) is True
  assert not requests


async def test_reopened_cycle_restores_chart_under_original_message_id(tmp_path):
  writer, repo, store, dispatcher, channel = _setup(tmp_path, public="-200")
  entry = store.save(_chart(), ENTRY_IMAGE)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  message_id = repo.chats[cycle.id]["-200"].message_id
  await writer.broadcast(_payload(action=SignalActionEnum.TP2))
  cycle.expires_at = datetime.now(timezone.utc) - timedelta(days=1)
  await dispatcher.collapse_expired_cycle(cycle.id)
  assert "-200" not in store.attached("XAUUSD", "strat", CYCLE_UXID)
  cycle.events.append(
    {"action": "LONG", "source": "WORKERS", "reopen": True, "status": "RUNNING"}
  )
  cycle.status = BroadcastStatusEnum.RUNNING
  cycle.expires_at = None
  repo._append_log(cycle, "SIGNAL", {})
  await dispatcher.dispatch(cycle.id)
  [restored] = [edit for edit in channel.rich_edits if edit[0] == "-200"]
  assert restored[1:3] == (message_id, ENTRY_IMAGE)
  assert "LONG" in restored[3]
  assert store.attached("XAUUSD", "strat", CYCLE_UXID)["-200"] == f"rich:{entry.name}"


async def test_rich_edit_refusal_retries_same_chart_after_text_fallback(tmp_path):
  writer, repo, store, dispatcher, channel = _setup(tmp_path)
  entry = store.save(_chart(), ENTRY_IMAGE)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  message_id = repo.chats[cycle.id]["-100"].message_id
  retries = []
  dispatcher.set_chart_retry(retries.append)
  channel.rich_outcome = EditOutcome.FAILED
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)
  assert retries == [("XAUUSD", "strat", CYCLE_UXID)]
  assert store.attached("XAUUSD", "strat", CYCLE_UXID) == {}
  assert channel.edited[0][1] == message_id
  assert "TP1" in channel.edited[0][2]
  assert not channel.legacy_edits
  channel.rich_outcome = EditOutcome.OK
  assert await _attach(dispatcher) is True
  assert channel.rich_edits[0] == channel.rich_edits[1]
  assert store.attached("XAUUSD", "strat", CYCLE_UXID) == {"-100": f"rich:{entry.name}"}


async def test_admin_clean_all_removes_open_rich_chart_but_keeps_legacy_photo(tmp_path):
  writer, repo, store, dispatcher, channel = _setup(tmp_path, public="-200,-300")
  entry = store.save(_chart(), ENTRY_IMAGE)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  store.mark_attached("XAUUSD", "strat", CYCLE_UXID, "-300", entry.name)
  await dispatcher.clean_cycle(cycle.id, scope=BroadcastCleanScopeEnum.ALL)
  assert [edit[0] for edit in channel.edited] == ["-200"]
  assert [edit[0] for edit in channel.caption_edits] == ["-300"]
  assert (
    channel.edited[0][2]
    == channel.caption_edits[0][2]
    == f"[CLOSED]Signal: {CYCLE_UXID}"
  )
  assert store.attached("XAUUSD", "strat", CYCLE_UXID) == {
    "-100": f"rich:{entry.name}",
    "-300": entry.name,
  }


async def test_missing_index_discovers_legacy_photo_and_replaces_only_its_media(
  tmp_path, telegram_requests
):
  requests, answers = telegram_requests
  writer, repo, store, dispatcher, _ = _setup(tmp_path, telegram=_notifier())
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  entry = store.save(_chart(), ENTRY_IMAGE)
  answers.append(
    httpx.Response(400, json={"description": "there is no text in the message to edit"})
  )
  assert await _attach(dispatcher) is True
  assert requests[-2].url.path.endswith("/editMessageText")
  assert requests[-1].url.path.endswith("/editMessageMedia")
  assert store.attached("XAUUSD", "strat", CYCLE_UXID) == {"-100": entry.name}
  await writer.broadcast(_payload(action=SignalActionEnum.TP1))
  await dispatcher.dispatch(cycle.id)
  assert any(request.url.path.endswith("/editMessageCaption") for request in requests)


@pytest.mark.parametrize("failure", ["timeout", "missing_id", "gateway"])
async def test_unconfirmed_rich_send_never_posts_duplicate_text(
  tmp_path, telegram_requests, failure
):
  requests, answers = telegram_requests
  if failure == "missing_id":
    answers.append(httpx.Response(200, json={"ok": True, "result": {}}))
  elif failure == "gateway":
    answers.append(httpx.Response(502))
  else:
    answers.append(httpx.ReadTimeout("No response"))
  writer, repo, store, dispatcher, _ = _setup(tmp_path, telegram=_notifier())
  store.save(_chart(), ENTRY_IMAGE)
  await writer.broadcast(_payload())
  cycle = _cycle_of(repo)
  await dispatcher.dispatch(cycle.id)
  await dispatcher.dispatch(cycle.id)
  assert len(requests) == 1 and requests[0].url.path.endswith("/sendRichMessage")
  assert (
    repo.chats[cycle.id]["-100"].telegram_state
    is BroadcastTelegramStateEnum.UNCONFIRMED
  )


async def test_notifier_posts_rich_blocks_and_can_still_replace_legacy_media(
  telegram_requests,
):
  requests, _ = telegram_requests
  notifier = _notifier()
  target = ChatTarget("-1002173777783", 924584)

  sent = await notifier.send_rich_message(target, ENTRY_IMAGE, "body")
  edited = await notifier.edit_photo(target, "901", EXIT_IMAGE, "closed")

  assert sent == SendResult(SendOutcome.OK, "901")
  assert edited is EditOutcome.OK
  assert requests[0].url.path.endswith("/sendRichMessage")
  assert b"reply_parameters" not in requests[0].content
  assert b"924584" in requests[0].content
  assert requests[1].url.path.endswith("/editMessageMedia")
  assert b"attach://chart" in requests[1].content
  assert b"attach://chart" in requests[0].content
  assert b"<pre>closed</pre>" in requests[1].content


@pytest.mark.parametrize(
  ("reason", "expected"),
  [
    ("message can't be edited", EditOutcome.FAILED),
    ("message to edit not found", EditOutcome.MISSING),
  ],
)
async def test_a_refused_edit_is_distinct_from_a_missing_message(
  telegram_requests, reason, expected
):
  _, answers = telegram_requests
  answers.extend(
    httpx.Response(400, json={"ok": False, "description": reason}) for _ in range(3)
  )
  notifier = _notifier()
  target = ChatTarget("-100")
  assert await notifier.edit_message(target, "901", "body") is expected
  assert await notifier.edit_caption(target, "901", "caption") is expected
  assert await notifier.edit_photo(target, "901", EXIT_IMAGE, "body") is expected


async def test_notifier_edits_a_caption(telegram_requests):
  requests, answers = telegram_requests
  notifier = _notifier()
  target = ChatTarget("-100")

  assert await notifier.edit_caption(target, "901", "<b>x</b>") is EditOutcome.OK
  assert requests[0].url.path.endswith("/editMessageCaption")
  sent = json.loads(requests[0].content)
  assert sent["parse_mode"] == "HTML"
  # Boxed like the text body: the formatter's pre-box seams need the
  # outer pair, or Telegram refuses the caption ("Unexpected end tag").
  assert sent["caption"] == "<pre><b>x</b></pre>"

  answers.append(
    httpx.Response(400, json={"ok": False, "description": "message is not modified"})
  )
  assert await notifier.edit_caption(target, "901", "<b>x</b>") is EditOutcome.OK

  answers.append(
    httpx.Response(
      400,
      json={
        "ok": False,
        "description": "Bad Request: there is no caption in the message to edit",
      },
    )
  )
  outcome = await notifier.edit_caption(target, "901", "<b>x</b>")
  assert outcome is EditOutcome.NOT_CAPTION


async def test_a_text_edit_of_a_photo_reports_not_text(telegram_requests):
  _, answers = telegram_requests
  answers.append(
    httpx.Response(
      400,
      json={
        "ok": False,
        "description": "Bad Request: there is no text in the message to edit",
      },
    )
  )
  outcome = await _notifier().edit_message(ChatTarget("-100"), "901", "body")
  assert outcome is EditOutcome.NOT_TEXT
