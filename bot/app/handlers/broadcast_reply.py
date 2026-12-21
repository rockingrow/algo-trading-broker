"""
app/handlers/broadcast_reply.py — reading a broadcast back, from inside the channel.

A reader who mentions the bot under a broadcast asks one of two things:

* ``@bot signal <id>`` — that trade in full, chart and all, however long ago it
  closed and whatever its message in the channel has been cut down to;
* ``@bot signals [SYMBOL]`` — the trades this channel was sent, as a table, a
  page at a time.

**This router answers neither.** It parses the mention, refuses what should be
refused, and hands the question to the broker, which queues it on NATS and posts
the answer itself with this same bot's token — see
``broker/services/broadcast_query_service.py`` for why the work is queued rather
than done in the request. So the handlers here are short on purpose: everything
expensive happens somewhere a burst cannot reach the webhook path.

**No AuthMiddleware** (see ``app/handlers/__init__.py``). The people in a
broadcast channel are readers, not account owners; requiring a linked account
would refuse almost all of them. What takes its place is the operator's
allow-list, checked by the broker per chat, plus a gate on how often one person
may ask.

**Permissions this needs in the channel: none.** A bot receives a message that
mentions its username even with privacy mode on, and may delete the messages it
sent itself without any admin right. Nothing here ever deletes a reader's
message, which is the one thing that would need ``can_delete_messages``.

One consequence worth knowing: a reader can only mention the bot where the bot
is. A broadcast *channel* takes no replies at all — comments go to its linked
discussion group — so that group is what goes in the allow-list, mapped to the
channel it discusses.
"""

from __future__ import annotations

import asyncio
import re
from typing import Any

from aiogram import F, Router
from aiogram.enums import ChatType
from aiogram.types import CallbackQuery, Message

from app import constants, emojis
from app.logger import get_logger
from app.services.broker_client import BrokerClientUser, QueuedQuery
from app.utils.burst import BurstLimiter
from app.utils.ephemeral import delete_after
from app.utils.signal_id import parse_signal_id

log = get_logger(__name__)

router = Router(name="broadcast_reply")

# Groups only. A mention in a private chat is somebody talking to the bot, where
# /signal already does this better and without an allow-list in the way.
router.message.filter(F.chat.type.in_({ChatType.GROUP, ChatType.SUPERGROUP}))

_limiter = BurstLimiter(
  allowance=constants.BROADCAST_QUERY_BURST,
  window_seconds=constants.BROADCAST_QUERY_BURST_WINDOW_SECONDS,
)
# Bounds how many questions are in flight towards the broker at once, across
# every chat. The broker drains them one at a time regardless; this stops the
# bot holding HTTP calls open against a pool the webhook path shares.
_in_flight = asyncio.Semaphore(constants.BROADCAST_QUERY_CONCURRENCY)

#: ``@bot signals XAUUSD`` → ("signals", "XAUUSD"). The mention itself has
#: already been stripped by :func:`_without_mention`.
_COMMAND = re.compile(r"^(signals?)(?:\s+(\S+))?\s*$", re.IGNORECASE)


async def _mentions_me(message: Message) -> bool:
  """Whether this message mentions *this* bot by username.

  Read off the entities rather than by searching the text: ``@broker_bot`` inside
  a quoted sentence is a mention, and the word "signals" next to somebody else's
  username is not a question for us.

  The slice goes through :meth:`MessageEntity.extract_from` and **never** through
  ``text[entity.offset : ...]``. Telegram counts an entity's offset in UTF-16
  code units, while a Python index counts code points, so every character
  outside the BMP before the mention — an emoji, a flag, a skin-tone modifier —
  shifts the two apart by one. Indexing raw, ``🚀 @broker_bot signals`` slices to
  ``broker_bot `` instead of ``@broker_bot``: the mention stops matching and a
  perfectly good question is dropped without a word. Emoji lead a broadcast
  channel's messages constantly, so this is the common case, not the corner.
  """
  me = await message.bot.me()
  username = (me.username or "").lower()
  if not username:
    return False
  text = message.text or message.caption or ""
  for entity in message.entities or message.caption_entities or []:
    if entity.type == "mention":
      if entity.extract_from(text).lower() == f"@{username}":
        return True
    elif entity.type == "text_mention" and entity.user and entity.user.id == me.id:
      return True
  return False


#: Decoration in front of the command: emoji, punctuation, whitespace. Stripped
#: so "🚀 @bot signals" is the same question as "@bot signals", while the
#: anchor in :data:`_COMMAND` still refuses "@bot what about signals" — a word is
#: not decoration, and that is the distinction worth keeping.
_LEADING_DECORATION = re.compile(r"^[^\w]+", re.UNICODE)


async def _without_mention(message: Message) -> str:
  """The command behind the mention: this bot's username and any decoration cut.

  Stripping the mention is not enough on its own. A reader who writes
  "🚀 @bot signals" leaves the rocket at the front, and :data:`_COMMAND` is
  anchored, so the question would not match and would be dropped without a word.
  """
  me = await message.bot.me()
  text = message.text or message.caption or ""
  cleaned = re.sub(rf"@{re.escape(me.username or '')}", " ", text, flags=re.IGNORECASE)
  return _LEADING_DECORATION.sub("", cleaned.strip()).strip()


def _reply_payload(message: Message, **extra: Any) -> dict[str, Any]:
  """The fields every question carries: who asked, where, and under what."""
  payload: dict[str, Any] = {
    "telegram_user_id": message.from_user.id,
    "reply_chat_id": str(message.chat.id),
    "reply_to_message_id": message.message_id,
  }
  if message.message_thread_id is not None:
    payload["reply_thread_id"] = message.message_thread_id
  payload.update(extra)
  return payload


async def _send(
  message: Message, broker: BrokerClientUser, payload: dict[str, Any]
) -> QueuedQuery:
  async with _in_flight:
    return await broker.queue_broadcast_query(payload)


async def _notice(message: Message, text: str) -> None:
  """Say something that is not an answer, and take it back down again.

  Refusals are as ephemeral as answers: the alternative is a channel whose
  history is mostly the bot explaining itself.
  """
  sent = await message.reply(text)
  delete_after(sent, constants.BROADCAST_NOTICE_TTL_SECONDS)


async def _handle_outcome(message: Message, result: QueuedQuery) -> None:
  """Say whatever the broker's answer leaves for the bot to say.

  Three silences, each deliberate: a chat that may not ask hears nothing, a
  reader already warned about their mute hears nothing more, and a question that
  was queued hears nothing *here* — its answer is posted by the broker.
  """
  if not result.reachable:
    await _notice(
      message, f"{emojis.CROSS} Couldn't reach the broker. Try again in a moment."
    )
    return
  if not result.permitted:
    log.debug("Mention ignored — chat_id=%s is not allowed to query", message.chat.id)
    return
  if not result.allowed:
    if result.notify:
      await _notice(message, _muted_text(result.level))
    return


def _muted_text(level: int) -> str:
  """What a muted reader is told, once per mute."""
  label = {1: "a few minutes", 2: "an hour", 3: "a day"}.get(level, "a while")
  return (
    f"{emojis.WARNING} That's a lot of questions at once. Lookups are paused for "
    f"you for <b>{label}</b> — the broadcast itself is unaffected."
  )


@router.message(F.text | F.caption)
async def on_mention(message: Message, broker: BrokerClientUser) -> None:
  """Parse a mention and queue the question behind it.

  Anything that is not one of the two commands is ignored without a word: the
  bot is mentioned in a busy channel for all sorts of reasons, and answering
  "I don't understand" to each of them would be worse than saying nothing.
  """
  if message.from_user is None or not await _mentions_me(message):
    return

  body = await _without_mention(message)
  match = _COMMAND.match(body)
  if match is None:
    return

  word, argument = match.group(1).lower(), (match.group(2) or "").strip()

  # The cheap gate first, before any round trip: a flood never reaches the
  # broker at all. Silent by design — see app/utils/burst.py.
  if not _limiter.allow(message.chat.id, message.from_user.id):
    log.info(
      "Mention dropped by the burst limiter chat_id=%s telegram_user_id=%s",
      message.chat.id,
      message.from_user.id,
    )
    return

  if word == "signal":
    signal_uxid = parse_signal_id(argument)
    if signal_uxid is None:
      await _notice(
        message,
        f"{emojis.WARNING} Send the 16-character signal id, e.g. "
        "<code>signal 4330216F2E02A8B9</code>.",
      )
      return
    payload = _reply_payload(message, kind="signal", signal_uxid=signal_uxid)
  else:
    payload = _reply_payload(message, kind="signals")
    if argument:
      payload["symbol"] = argument.upper()

  await _handle_outcome(message, await _send(message, broker, payload))


@router.callback_query(F.data.startswith(f"{constants.CB_BROADCAST_VIEW}:"))
async def cb_view_signal(call: CallbackQuery, broker: BrokerClientUser) -> None:
  """A "view" button under the signal list: open that trade as a new answer.

  A new message rather than an edit, deliberately — the reader asked to *see* a
  trade, and replacing the list they are reading with it would cost them their
  place. The answer carries its own fifteen minutes.
  """
  signal_uxid = (call.data or "").split(":", 1)[1].strip().upper()
  if not signal_uxid or call.message is None or call.from_user is None:
    await call.answer()
    return
  if not _limiter.allow(call.message.chat.id, call.from_user.id):
    await call.answer("Too many lookups. Try again shortly.", show_alert=True)
    return

  payload: dict[str, Any] = {
    "kind": "signal",
    "signal_uxid": signal_uxid,
    "telegram_user_id": call.from_user.id,
    "reply_chat_id": str(call.message.chat.id),
    "reply_to_message_id": call.message.message_id,
  }
  if call.message.message_thread_id is not None:
    payload["reply_thread_id"] = call.message.message_thread_id

  async with _in_flight:
    result = await broker.queue_broadcast_query(payload)
  await _answer_callback(call, result)


@router.callback_query(F.data.startswith(f"{constants.CB_BROADCAST_PAGE}:"))
async def cb_page_signals(call: CallbackQuery, broker: BrokerClientUser) -> None:
  """Turn a page of the signal list, rewriting the message it is on."""
  parts = (call.data or "").split(":")
  if len(parts) < 2 or call.message is None or call.from_user is None:
    await call.answer()
    return
  try:
    offset = int(parts[1])
  except ValueError:
    await call.answer()
    return
  symbol = parts[2] if len(parts) > 2 and parts[2] else None

  if not _limiter.allow(call.message.chat.id, call.from_user.id):
    await call.answer("Too many lookups. Try again shortly.", show_alert=True)
    return

  payload: dict[str, Any] = {
    "kind": "signals",
    "offset": max(0, offset),
    "telegram_user_id": call.from_user.id,
    "reply_chat_id": str(call.message.chat.id),
    # Paging rewrites the message the buttons are on, so turning five pages
    # leaves one message in the channel instead of five.
    "edit_message_id": call.message.message_id,
  }
  if symbol:
    payload["symbol"] = symbol.upper()
  if call.message.message_thread_id is not None:
    payload["reply_thread_id"] = call.message.message_thread_id

  async with _in_flight:
    result = await broker.queue_broadcast_query(payload)
  await _answer_callback(call, result)


async def _answer_callback(call: CallbackQuery, result: QueuedQuery) -> None:
  """Close the spinner on a tap, saying only what the tap itself can answer."""
  if not result.reachable:
    await call.answer("Couldn't reach the broker.", show_alert=True)
    return
  if not result.permitted:
    await call.answer()
    return
  if not result.allowed:
    await call.answer(
      "Lookups are paused for you for a while." if result.notify else "",
      show_alert=result.notify,
    )
    return
  await call.answer()


__all__ = ["router"]
