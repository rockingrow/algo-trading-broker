"""
app/handlers/prop.py — /dailyreport and /resetpropstats: the prop trading
statistics of the active account (protected router).

The numbers live in the worker only. Each command makes the broker ask it, so
the report is the state at the moment of the tap, and a worker that is off or too
old has none to give.

Deleting them takes a second tap. That one names the account the question was
about, so a ``/switch`` in between deletes nothing. Each question takes one answer:
the first tap on either button counts.

Callback-data scheme:
- prst:confirm:{uuid}   delete the statistics of that account
- prst:cancel
"""

from __future__ import annotations

import asyncio
from collections import deque
from typing import Any

from aiogram import F, Router
from aiogram.exceptions import AiogramError
from aiogram.filters import Command
from aiogram.types import (
  CallbackQuery,
  InaccessibleMessage,
  MaybeInaccessibleMessageUnion,
  Message,
)

from app import emojis
from app.keyboards import inline
from app.logger import get_logger
from app.presenters.messages import UserMessages
from app.services.broker_client import BrokerClientAdmin, BrokerClientUser
from app.utils.telegram import safe_edit_text
from app.utils.timezone import offset_hours_from_payload

log = get_logger(__name__)

router = Router(name="prop")

# The pause before each new message that stands in for a failed edit. Telegram's own
# waiting time counts when it names a longer one.
_RESULT_RETRY_SECONDS = (0, 5, 15)

# The questions already answered, as (chat, message). Two quick taps arrive as two
# updates, and the second would write "0 rows deleted", or "Cancelled", over what
# the first one did.
_answered: deque[tuple[int, int]] = deque(maxlen=256)


def _is_first_answer(call: CallbackQuery) -> bool:
  question = (call.message.chat.id, call.message.message_id)
  if question in _answered:
    return False
  _answered.append(question)
  return True


def _reason(exc: AiogramError) -> str:
  """What went wrong, without the answer that an unreadable one carries: it can hold
  the whole message, chat id included."""
  return f"{type(exc).__name__}: {getattr(exc, 'message', '')}"


async def _replace_question(
  message: MaybeInaccessibleMessageUnion, text: str
) -> float | None:
  """Write *text* over the question. ``None`` when that worked, otherwise how many
  seconds Telegram wants to be left alone first.

  Never raises for Telegram's sake: a confirmed reset must not stop halfway because
  a message could not be edited. That includes an answer that is not Telegram's JSON,
  such as a gateway's error page, which aiogram does not count as an API error."""
  if isinstance(message, InaccessibleMessage):  # too old to be edited
    return 0
  try:
    await safe_edit_text(message, text)
  except AiogramError as exc:
    log.warning("The question of a prop reset was not edited: %s", _reason(exc))
    return getattr(exc, "retry_after", 0)
  return None


async def _show_result(message: MaybeInaccessibleMessageUnion, text: str) -> None:
  """Put the outcome in place of the question, or below it.

  The question takes no second answer, and asking again after a reset would only
  count 0. So a flood limit or a lost connection must not keep the outcome from the
  owner."""
  wait = await _replace_question(message, text)
  if wait is None:
    return
  for attempt, pause in enumerate(_RESULT_RETRY_SECONDS, start=1):
    await asyncio.sleep(max(pause, wait))
    try:
      await message.answer(text)
      return
    except AiogramError as exc:
      if attempt == len(_RESULT_RETRY_SECONDS):
        raise
      log.warning(
        "The outcome of a prop reset was not sent, trying again: %s", _reason(exc)
      )
      wait = getattr(exc, "retry_after", 0)


@router.message(Command("dailyreport"))
async def cmd_daily_report(
  message: Message, broker: BrokerClientUser, broker_admin: BrokerClientAdmin
) -> None:
  answer = await broker.get_prop_stats(message.from_user.id)
  if answer.data is None:
    await message.answer(UserMessages.format_prop_error(answer.code))
    return
  tz_offset = offset_hours_from_payload(await broker_admin.get_notification_timezone())
  await message.answer(UserMessages.format_prop_report(answer.data, tz_offset))


@router.message(Command("resetpropstats"))
async def cmd_reset_prop_stats(message: Message, account: dict[str, Any]) -> None:
  await message.answer(
    UserMessages.format_prop_reset_confirm(account),
    reply_markup=inline.prop_reset_keyboard(str(account.get("id"))),
  )


@router.callback_query(F.data.startswith(f"{inline.CB_PROP_RESET}:confirm:"))
async def cb_reset_confirm(
  call: CallbackQuery, account: dict[str, Any], broker: BrokerClientUser
) -> None:
  # Answered first: Telegram drops a tap that waits as long as a worker may take.
  await call.answer()
  if not _is_first_answer(call):
    return
  confirmed_for = call.data.split(":", 2)[2]
  if confirmed_for != str(account.get("id")):
    await _show_result(
      call.message, UserMessages.format_prop_reset_error("ACCOUNT_SWITCHED")
    )
    return

  # Only a progress note: the reset goes ahead whether or not it could be shown.
  await _replace_question(
    call.message, f"{emojis.PENDING} Deleting the prop statistics…"
  )
  answer = await broker.reset_prop_stats(call.from_user.id, confirmed_for)
  await _show_result(
    call.message,
    UserMessages.format_prop_reset_error(answer.code)
    if answer.data is None
    else UserMessages.format_prop_reset_done(answer.data),
  )


@router.callback_query(F.data == f"{inline.CB_PROP_RESET}:cancel")
async def cb_reset_cancel(call: CallbackQuery) -> None:
  await call.answer()
  if _is_first_answer(call):
    await _show_result(call.message, "Cancelled. Nothing was deleted.")
