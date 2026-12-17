"""
app/handlers/signals.py — /signal: one trade back, by the id its message carries.

Every broadcast carries a ``Signal: <id>`` line, and a trade whose message has
been cut down to ``[CLOSED]Signal: <id>`` carries nothing else. This command
turns that id back into the trade: the broker re-renders the body from the
events it stored, so the position block and the whole action timeline come back
however old the trade is and whatever its message in the channel now shows.

Read-only, and not scoped to an account: the id was read off a broadcast anyone
in the channel can see, and the body answered is the public one. It still sits
on the protected router (see ``app/handlers/__init__.py``), because the broker
answers linked users only.

The id is taken from the command argument or asked for, and read leniently
(``app/utils/signal_id.py``): the line it comes from is copied whole more often
than it is retyped. The chart, where a trade had one, stays on the original
message — this answer is text.
"""

from __future__ import annotations

from aiogram import F, Router
from aiogram.filters import Command, CommandObject
from aiogram.fsm.context import FSMContext
from aiogram.types import Message

from app import emojis
from app.presenters.messages import UserMessages
from app.services.broker_client import BrokerClientUser
from app.states import FindSignal
from app.utils.signal_id import parse_signal_id

router = Router(name="signals")


async def _show_signal(message: Message, broker: BrokerClientUser, raw: str) -> bool:
  """Answer with the trade, or say why there is none. True once it is shown."""
  signal_uxid = parse_signal_id(raw)
  if signal_uxid is None:
    await message.answer(
      f"{emojis.WARNING} That is not a signal id. Send the 16-character id, or "
      "the whole <code>Signal: &lt;id&gt;</code> line it comes from."
    )
    return False

  answered, trade = await broker.find_signal(message.from_user.id, signal_uxid)
  if not answered:
    await message.answer(
      f"{emojis.CROSS} Couldn't reach the broker. Try again in a moment."
    )
    return False
  if trade is None:
    await message.answer(UserMessages.format_signal_not_found(signal_uxid))
    return False

  for part in UserMessages.format_signal(trade):
    await message.answer(part)
  return True


@router.message(Command("signal"))
async def cmd_signal(
  message: Message,
  command: CommandObject,
  state: FSMContext,
  broker: BrokerClientUser,
) -> None:
  await state.clear()
  arg = (command.args or "").strip()
  if arg:
    await _show_signal(message, broker, arg)
    return
  await state.set_state(FindSignal.waiting_for_id)
  await message.answer(UserMessages.SIGNAL_USAGE)


@router.message(FindSignal.waiting_for_id, Command("cancel"))
async def cancel_signal(message: Message, state: FSMContext) -> None:
  await state.clear()
  await message.answer("Cancelled.")


@router.message(FindSignal.waiting_for_id, F.text & ~F.text.startswith("/"))
async def receive_signal(
  message: Message, state: FSMContext, broker: BrokerClientUser
) -> None:
  # Stay in the state while the id does not resolve, so a mistyped one can be
  # corrected without running the command again.
  if await _show_signal(message, broker, message.text or ""):
    await state.clear()


@router.message(FindSignal.waiting_for_id, ~F.text)
async def prompt_signal_text(message: Message) -> None:
  await message.answer(f"{emojis.WARNING} Please send the signal id as text.")
