"""
app/handlers/trades.py — /trades with inline pagination, and /exporttrades, the
same history as one CSV file (protected router).
"""

from __future__ import annotations

from typing import Any, Optional

from aiogram import F, Router
from aiogram.filters import Command
from aiogram.types import (
  BufferedInputFile,
  CallbackQuery,
  InlineKeyboardMarkup,
  Message,
)

from app import emojis, paged_lists
from app.presenters import messages
from app.utils.telegram import safe_edit_text
from app.utils.timezone import offset_hours_from_payload
from app.services.broker_client import BrokerClientAdmin, BrokerClientUser

router = Router(name="trades")


def _trades_keyboard(payload: dict[str, Any]) -> Optional[InlineKeyboardMarkup]:
  paged = paged_lists.TRADES
  return paged.keyboard(paged.page_from_payload(payload))


@router.message(Command("trades"))
async def cmd_trades(
  message: Message, broker: BrokerClientUser, broker_admin: BrokerClientAdmin
) -> None:
  payload = await broker.list_trades(
    message.from_user.id, limit=paged_lists.TRADES.page_size, offset=0
  )
  if payload is None:
    await message.answer(
      f"{emojis.WARNING} Failed to fetch trade data. Try again later."
    )
    return
  tz_offset = offset_hours_from_payload(await broker_admin.get_notification_timezone())
  await message.answer(
    messages.UserMessages.format_trades(payload, tz_offset),
    reply_markup=_trades_keyboard(payload),
  )


@router.message(Command("exporttrades"))
async def cmd_export_trades(message: Message, broker: BrokerClientUser) -> None:
  export = await broker.export_trades(message.from_user.id)
  if export is None:
    await message.answer(
      f"{emojis.WARNING} Failed to export your trades. Try again later."
    )
    return
  if export.count == 0:
    await message.answer(
      f"{emojis.EMPTY_MAILBOX} No trades yet, so there is nothing to export."
    )
    return
  await message.answer_document(
    BufferedInputFile(export.content, filename=export.name),
    caption=messages.UserMessages.format_export_caption(export.count),
  )


@router.callback_query(F.data.startswith("trades:"))
async def cb_trades_page(
  call: CallbackQuery, broker: BrokerClientUser, broker_admin: BrokerClientAdmin
) -> None:
  parsed = paged_lists.TRADES.parse(call.data)
  if parsed is None:
    await call.answer()
    return

  payload = await broker.list_trades(
    call.from_user.id, limit=paged_lists.TRADES.page_size, offset=parsed[1]
  )
  if payload is None:
    await call.answer("Failed to load data", show_alert=True)
    return

  tz_offset = offset_hours_from_payload(await broker_admin.get_notification_timezone())
  await safe_edit_text(
    call.message,
    messages.UserMessages.format_trades(payload, tz_offset),
    reply_markup=_trades_keyboard(payload),
  )
  await call.answer()
