"""
app/utils/ephemeral.py — messages the bot takes back down again.

A reply posted into a broadcast channel is a lookup, not content: it answers one
reader and then clutters the channel for everybody else. So the bot deletes its
own notices after a while.

**Only its own.** Deleting somebody else's message in a group needs the
``can_delete_messages`` admin right; deleting one the bot sent needs nothing at
all, which is what lets this whole feature run in a channel the bot is a plain
member of. Telegram stops allowing even that 48 hours after the send, far past
any TTL here.

A restart loses the pending timers, leaving a notice in the chat. That is the
mildest failure available and not worth a store to prevent — the alternative
costs a table and a sweep to tidy up a message nobody is harmed by.
"""

from __future__ import annotations

import asyncio

from aiogram.types import Message

from app.logger import get_logger

log = get_logger(__name__)

#: Timers still pending, so shutdown can cancel them rather than leave tasks on
#: a closing loop.
_pending: set[asyncio.Task] = set()


async def _delete_later(message: Message, delay: float) -> None:
  try:
    await asyncio.sleep(delay)
    await message.delete()
  except asyncio.CancelledError:
    raise
  except Exception as exc:
    # "message to delete not found" is the ordinary case when a reader or an
    # admin got there first. Nothing to recover.
    log.debug("Could not delete message_id=%s: %s", message.message_id, exc)


def delete_after(message: Message | None, delay: float) -> None:
  """Delete *message* in *delay* seconds. Does nothing for None."""
  if message is None:
    return
  task = asyncio.create_task(_delete_later(message, delay))
  _pending.add(task)
  task.add_done_callback(_pending.discard)


def cancel_pending() -> None:
  """Drop every pending deletion. Called on shutdown."""
  for task in list(_pending):
    task.cancel()
  _pending.clear()
