"""Mentions in a broadcast channel: what the bot parses, refuses and forwards.

The bot answers none of these questions itself — the broker queues them and
posts the answers — so what is pinned here is the parsing, the silences, and
the in-process gate that keeps a flood from reaching the broker at all.
"""

from __future__ import annotations

from typing import Any, Optional

from aiogram.types import MessageEntity

from app import constants
from app.handlers import broadcast_reply
from app.services.broker_client import QueuedQuery
from app.utils.burst import BurstLimiter


class FakeMe:
  id = 7
  username = "broker_bot"


class FakeBot:
  async def me(self):
    return FakeMe()


def _utf16_len(text: str) -> int:
  """How long *text* is in the units Telegram counts entity offsets in.

  Telegram measures an offset in UTF-16 code units, not code points. The fakes
  here compute offsets the same way the real API does, so a message with an
  emoji in front of the mention reproduces the drift instead of hiding it — the
  whole reason this helper exists rather than ``str.find``.
  """
  return len(text.encode("utf-16-le")) // 2


def _mention_entity(text: str, needle: str) -> MessageEntity | None:
  """A real :class:`MessageEntity` for *needle*, offset as Telegram would."""
  index = text.find(needle)
  if index < 0:
    return None
  return MessageEntity(
    type="mention",
    offset=_utf16_len(text[:index]),
    length=_utf16_len(needle),
  )


class FakeChat:
  def __init__(self, chat_id: int = -1002222, type_: str = "supergroup"):
    self.id = chat_id
    self.type = type_


class FakeUser:
  def __init__(self, user_id: int = 42):
    self.id = user_id


class FakeReply:
  def __init__(self):
    self.deleted = False

  async def delete(self):
    self.deleted = True


class FakeMessage:
  def __init__(
    self,
    text: str,
    *,
    mention: bool = True,
    chat_id: int = -1002222,
    thread_id: Optional[int] = None,
    message_id: int = 55,
  ):
    self.text = text
    self.caption = None
    self.caption_entities = None
    self.chat = FakeChat(chat_id)
    self.from_user = FakeUser()
    self.message_id = message_id
    self.message_thread_id = thread_id
    self.bot = FakeBot()
    self.replies: list[str] = []
    entity = _mention_entity(text, "@broker_bot") if mention else None
    self.entities = [entity] if entity is not None else []

  async def reply(self, text: str, **kwargs: Any):
    self.replies.append(text)
    return FakeReply()


class FakeBroker:
  def __init__(self, result: Optional[QueuedQuery] = None):
    self.result = result or QueuedQuery(reachable=True, queued=True)
    self.payloads: list[dict[str, Any]] = []

  async def queue_broadcast_query(self, payload: dict[str, Any]) -> QueuedQuery:
    self.payloads.append(payload)
    return self.result


def _fresh_limiter(monkeypatch):
  """A limiter of its own per test: the module's is process-wide state."""
  monkeypatch.setattr(
    broadcast_reply,
    "_limiter",
    BurstLimiter(
      allowance=constants.BROADCAST_QUERY_BURST,
      window_seconds=constants.BROADCAST_QUERY_BURST_WINDOW_SECONDS,
    ),
  )


# ── Parsing ─────────────────────────────────────────────────────────


async def test_a_signal_mention_is_forwarded_with_its_id(monkeypatch):
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  message = FakeMessage("@broker_bot signal 4330216F2E02A8B9")
  await broadcast_reply.on_mention(message, broker)
  assert broker.payloads == [
    {
      "telegram_user_id": 42,
      "reply_chat_id": "-1002222",
      "reply_to_message_id": 55,
      "kind": "signal",
      "signal_uxid": "4330216F2E02A8B9",
    }
  ]


async def test_a_lower_case_id_is_upper_cased(monkeypatch):
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  await broadcast_reply.on_mention(
    FakeMessage("@broker_bot signal 4330216f2e02a8b9"), broker
  )
  assert broker.payloads[0]["signal_uxid"] == "4330216F2E02A8B9"


async def test_the_list_mention_carries_no_symbol(monkeypatch):
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  await broadcast_reply.on_mention(FakeMessage("@broker_bot signals"), broker)
  assert broker.payloads[0]["kind"] == "signals"
  assert "symbol" not in broker.payloads[0]


async def test_a_symbol_narrows_the_list(monkeypatch):
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  await broadcast_reply.on_mention(FakeMessage("@broker_bot signals xauusd"), broker)
  assert broker.payloads[0]["symbol"] == "XAUUSD"


async def test_the_mention_may_come_after_the_command(monkeypatch):
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  await broadcast_reply.on_mention(FakeMessage("signals @broker_bot"), broker)
  assert broker.payloads[0]["kind"] == "signals"


async def test_a_topic_is_carried_so_the_answer_lands_in_it(monkeypatch):
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  await broadcast_reply.on_mention(
    FakeMessage("@broker_bot signals", thread_id=924584), broker
  )
  assert broker.payloads[0]["reply_thread_id"] == 924584


async def test_an_id_that_is_not_one_is_explained(monkeypatch):
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  message = FakeMessage("@broker_bot signal nope")
  await broadcast_reply.on_mention(message, broker)
  assert broker.payloads == []
  assert "16-character" in message.replies[0]


# ── Silences ────────────────────────────────────────────────────────


async def test_a_message_without_a_mention_is_ignored(monkeypatch):
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  message = FakeMessage("signals please", mention=False)
  await broadcast_reply.on_mention(message, broker)
  assert broker.payloads == []
  assert message.replies == []


async def test_a_mention_that_is_not_a_command_says_nothing(monkeypatch):
  # The bot is mentioned in a busy channel for all sorts of reasons.
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  message = FakeMessage("@broker_bot are you there?")
  await broadcast_reply.on_mention(message, broker)
  assert broker.payloads == []
  assert message.replies == []


async def test_a_chat_outside_the_allow_list_hears_nothing(monkeypatch):
  # Saying "you may not ask here" to every mention would be noise in somebody
  # else's group.
  _fresh_limiter(monkeypatch)
  broker = FakeBroker(QueuedQuery(reachable=True, permitted=False))
  message = FakeMessage("@broker_bot signals")
  await broadcast_reply.on_mention(message, broker)
  assert message.replies == []


async def test_a_muted_reader_is_told_once(monkeypatch):
  _fresh_limiter(monkeypatch)
  broker = FakeBroker(QueuedQuery(reachable=True, allowed=False, level=2, notify=True))
  message = FakeMessage("@broker_bot signals")
  await broadcast_reply.on_mention(message, broker)
  assert "an hour" in message.replies[0]


async def test_a_muted_reader_already_warned_hears_nothing(monkeypatch):
  _fresh_limiter(monkeypatch)
  broker = FakeBroker(QueuedQuery(reachable=True, allowed=False, notify=False))
  message = FakeMessage("@broker_bot signals")
  await broadcast_reply.on_mention(message, broker)
  assert message.replies == []


async def test_an_unreachable_broker_is_apologised_for(monkeypatch):
  _fresh_limiter(monkeypatch)
  broker = FakeBroker(QueuedQuery(reachable=False))
  message = FakeMessage("@broker_bot signals")
  await broadcast_reply.on_mention(message, broker)
  assert "Couldn't reach the broker" in message.replies[0]


async def test_a_queued_question_gets_no_acknowledgement(monkeypatch):
  # The answer is posted by the broker; a "working on it" would double it.
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  message = FakeMessage("@broker_bot signals")
  await broadcast_reply.on_mention(message, broker)
  assert message.replies == []


# ── The in-process gate ─────────────────────────────────────────────


async def test_a_burst_never_reaches_the_broker(monkeypatch):
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  for _ in range(constants.BROADCAST_QUERY_BURST + 4):
    await broadcast_reply.on_mention(FakeMessage("@broker_bot signals"), broker)
  assert len(broker.payloads) == constants.BROADCAST_QUERY_BURST


async def test_the_gate_is_per_user(monkeypatch):
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  for _ in range(constants.BROADCAST_QUERY_BURST):
    await broadcast_reply.on_mention(FakeMessage("@broker_bot signals"), broker)
  other = FakeMessage("@broker_bot signals")
  other.from_user = FakeUser(99)
  await broadcast_reply.on_mention(other, broker)
  assert len(broker.payloads) == constants.BROADCAST_QUERY_BURST + 1


async def test_going_over_the_gate_says_nothing(monkeypatch):
  # A flood is exactly where posting "slow down" per message is wrong.
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  messages = [
    FakeMessage("@broker_bot signals")
    for _ in range(constants.BROADCAST_QUERY_BURST + 2)
  ]
  for message in messages:
    await broadcast_reply.on_mention(message, broker)
  assert messages[-1].replies == []


def test_the_limiter_forgets_a_window_that_has_passed(monkeypatch):
  import app.utils.burst as burst

  times = iter([0.0, 0.0, 100.0])
  monkeypatch.setattr(burst.time, "monotonic", lambda: next(times))
  limiter = BurstLimiter(allowance=1, window_seconds=20.0)
  assert limiter.allow(-1, 1) is True
  assert limiter.allow(-1, 1) is False
  # The window has moved past the first question, so the allowance is back.
  assert limiter.allow(-1, 1) is True


# ── Threading ───────────────────────────────────────────────────────


async def test_every_question_carries_the_message_to_reply_to(monkeypatch):
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  await broadcast_reply.on_mention(
    FakeMessage("@broker_bot signals", message_id=48213), broker
  )
  assert broker.payloads[0]["reply_to_message_id"] == 48213


async def test_a_view_tap_threads_under_the_list_it_was_tapped_on(monkeypatch):
  # There is no mention behind a tap; the list is what the reader is looking at,
  # and the list is itself a reply to the mention, so the thread chains back.
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()

  class FakeCall:
    data = "bqv:4330216F2E02A8B9"
    from_user = FakeUser()

    def __init__(self):
      self.message = FakeMessage("list", mention=False, message_id=48214)
      self.answers: list = []

    async def answer(self, text: str = "", show_alert: bool = False):
      self.answers.append(text)

  call = FakeCall()
  await broadcast_reply.cb_view_signal(call, broker)
  assert broker.payloads[0]["reply_to_message_id"] == 48214
  assert broker.payloads[0]["signal_uxid"] == "4330216F2E02A8B9"


async def test_a_refusal_is_a_reply_too(monkeypatch):
  _fresh_limiter(monkeypatch)
  broker = FakeBroker(QueuedQuery(reachable=False))
  message = FakeMessage("@broker_bot signals")
  await broadcast_reply.on_mention(message, broker)
  # FakeMessage.reply records it: the bot never answers with a loose message.
  assert message.replies


# ── UTF-16 entity offsets ───────────────────────────────────────────


async def test_an_emoji_before_the_mention_does_not_hide_it(monkeypatch):
  # Telegram counts the offset in UTF-16 units: the rocket is two of them and
  # one Python character, so slicing the text by index misses the "@" and the
  # question is dropped in silence. Emoji lead these messages constantly.
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  await broadcast_reply.on_mention(
    FakeMessage("\U0001f680 @broker_bot signals"), broker
  )
  assert broker.payloads and broker.payloads[0]["kind"] == "signals"


async def test_several_non_bmp_characters_before_the_mention(monkeypatch):
  # The drift is one unit per character outside the BMP, so it compounds.
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  await broadcast_reply.on_mention(
    FakeMessage(
      "\U0001f680\U0001f4c8\U0001f1fb\U0001f1f3 @broker_bot signal 4330216F2E02A8B9"
    ),
    broker,
  )
  assert broker.payloads[0]["signal_uxid"] == "4330216F2E02A8B9"


async def test_an_emoji_after_the_mention_is_fine_too(monkeypatch):
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  await broadcast_reply.on_mention(
    FakeMessage("@broker_bot signals \U0001f680", mention=True), broker
  )
  # The trailing emoji is an argument, not a symbol we know; it still parses as
  # a "signals" question rather than being dropped.
  assert broker.payloads[0]["kind"] == "signals"


async def test_decoration_is_stripped_but_a_sentence_is_still_refused(monkeypatch):
  # The point of stripping leading decoration is emoji, not prose: a sentence
  # that merely contains the word stays unanswered.
  _fresh_limiter(monkeypatch)
  broker = FakeBroker()
  await broadcast_reply.on_mention(
    FakeMessage("\U0001f680 @broker_bot what about signals"), broker
  )
  assert not broker.payloads
