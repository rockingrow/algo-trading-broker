"""
app/handlers/account.py — /status and /unlink (protected router).

Callback-data scheme:
- stpos:{offset}   /status open-positions pagination
- myacc:{offset}   /myaccounts pagination
- swpg:{offset}    /switch pagination (table + picker move together)
- swacc:{uuid}     /switch picker → make that account active
- unlink:confirm|cancel
"""

from __future__ import annotations

from typing import Any, Optional

from aiogram import F, Router
from aiogram.filters import Command
from aiogram.types import CallbackQuery, InlineKeyboardMarkup, Message

from app import emojis, paged_lists
from app.presenters import messages
from app.utils.pagination import PagedList
from app.utils.telegram import safe_edit_text
from app.utils.timezone import offset_hours_from_payload
from app.keyboards import inline
from app.services.broker_client import BrokerClientAdmin, BrokerClientUser
from app.services.menu import CommandMenu

router = Router(name="account")


def _offset_from(paged: PagedList, data: str) -> Optional[int]:
  """The offset a nav button of *paged* asks for, or None if it is malformed."""
  parsed = paged.parse(data)
  return parsed[1] if parsed else None


# ── /status ───────────────────────────────────────────────────────────


async def _status_view(
  account: dict[str, Any],
  positions: Optional[dict[str, Any]],
  broker_admin: BrokerClientAdmin,
  offset: int,
) -> tuple[str, Optional[InlineKeyboardMarkup]]:
  tz_offset = offset_hours_from_payload(await broker_admin.get_notification_timezone())
  paged = paged_lists.STATUS_POSITIONS
  page = paged.page((positions or {}).get("data") or [], offset)
  return (
    messages.UserMessages.format_status(account, positions, tz_offset, page),
    paged.keyboard(page),
  )


@router.message(Command("status"))
async def cmd_status(
  message: Message,
  account: dict[str, Any],
  broker: BrokerClientUser,
  broker_admin: BrokerClientAdmin,
) -> None:
  positions = await broker.list_open_positions(message.from_user.id)
  text, kb = await _status_view(account, positions, broker_admin, 0)
  await message.answer(text, reply_markup=kb)


@router.callback_query(F.data.startswith("stpos:"))
async def cb_status_page(
  call: CallbackQuery,
  account: dict[str, Any],
  broker: BrokerClientUser,
  broker_admin: BrokerClientAdmin,
) -> None:
  offset = _offset_from(paged_lists.STATUS_POSITIONS, call.data)
  if offset is None:
    await call.answer()
    return
  positions = await broker.list_open_positions(call.from_user.id)
  if positions is None:
    # Keep the page on screen, with its buttons, rather than overwrite it.
    await call.answer("Failed to load data", show_alert=True)
    return
  text, kb = await _status_view(account, positions, broker_admin, offset)
  await safe_edit_text(call.message, text, kb)
  await call.answer()


# ── /myaccounts — list all accounts linked to this Telegram user ──────
# The broker returns every linked account in one response, so the page is
# sliced here rather than requested.


async def _myaccounts_view(
  broker: BrokerClientUser, telegram_user_id: int, offset: int
) -> tuple[Optional[str], Optional[InlineKeyboardMarkup]]:
  accounts = await broker.list_accounts(telegram_user_id)
  if accounts is None:
    return None, None
  page = paged_lists.MY_ACCOUNTS.page(accounts, offset)
  return (
    messages.UserMessages.format_accounts_list(page, with_switch_hint=False),
    paged_lists.MY_ACCOUNTS.keyboard(page),
  )


@router.message(Command("myaccounts"))
async def cmd_myaccounts(message: Message, broker: BrokerClientUser) -> None:
  text, kb = await _myaccounts_view(broker, message.from_user.id, 0)
  if text is None:
    await message.answer(
      f"{emojis.WARNING} Failed to fetch your accounts. Try again later."
    )
    return
  await message.answer(text, reply_markup=kb)


@router.callback_query(F.data.startswith("myacc:"))
async def cb_myaccounts_page(call: CallbackQuery, broker: BrokerClientUser) -> None:
  offset = _offset_from(paged_lists.MY_ACCOUNTS, call.data)
  if offset is None:
    await call.answer()
    return
  text, kb = await _myaccounts_view(broker, call.from_user.id, offset)
  if text is None:
    await call.answer("Failed to load data", show_alert=True)
    return
  await safe_edit_text(call.message, text, kb)
  await call.answer()


# ── /switch — change which linked account is active ───────────────────
# AuthMiddleware already resolved an active account before this handler runs,
# so the caller is guaranteed to have at least one linked account.


async def _switch_view(
  broker: BrokerClientUser, telegram_user_id: int, offset: int
) -> tuple[Optional[str], Optional[InlineKeyboardMarkup]]:
  """The table and the picker are built from the same page slice, so a button
  always sits under the row it belongs to."""
  accounts = await broker.list_accounts(telegram_user_id)
  if accounts is None:
    return None, None
  page = paged_lists.SWITCH_ACCOUNTS.page(accounts, offset)
  return (
    messages.UserMessages.format_accounts_list(page),
    inline.linked_accounts_picker(page),
  )


@router.message(Command("switch"))
async def cmd_switch(message: Message, broker: BrokerClientUser) -> None:
  accounts = await broker.list_accounts(message.from_user.id)
  if accounts is None:
    await message.answer(
      f"{emojis.WARNING} Failed to fetch your accounts. Try again later."
    )
    return
  if len(accounts) <= 1:
    await message.answer(
      "You only have one linked account — nothing to switch to. Use /link to add another."
    )
    return
  text, kb = await _switch_view(broker, message.from_user.id, 0)
  if text is None:
    await message.answer(
      f"{emojis.WARNING} Failed to fetch your accounts. Try again later."
    )
    return
  await message.answer(text, reply_markup=kb)


@router.callback_query(F.data.startswith("swpg:"))
async def cb_switch_page(call: CallbackQuery, broker: BrokerClientUser) -> None:
  offset = _offset_from(paged_lists.SWITCH_ACCOUNTS, call.data)
  if offset is None:
    await call.answer()
    return
  text, kb = await _switch_view(broker, call.from_user.id, offset)
  if text is None:
    await call.answer("Failed to load data", show_alert=True)
    return
  await safe_edit_text(call.message, text, kb)
  await call.answer()


@router.callback_query(F.data.startswith("swacc:"))
async def cb_switch_account(call: CallbackQuery, broker: BrokerClientUser) -> None:
  account_id = call.data.split(":", 1)[1]
  result = await broker.switch_account(call.from_user.id, account_id)
  if result is None:
    await safe_edit_text(
      call.message, f"{emojis.CROSS} Switch failed. Try again later."
    )
    await call.answer()
    return
  await safe_edit_text(
    call.message,
    f"{emojis.CHECK} Active account switched.\n\n"
    + messages.UserMessages.format_account(result),
  )
  await call.answer()


# ── /subscribe, /unsubscribe — live trade-card opt-in ─────────────────
# A per-account preference that follows the *active* account, like /flat and
# /maxorders: /switch to B, then /subscribe, turns cards on for B only. The
# broker resolves the active account and echoes it back, and the reply names
# that account — not the one this update started with, which a concurrent
# /switch may have moved. Lives on the protected router: an unlinked user has
# no account to subscribe.


@router.message(Command("subscribe"))
async def cmd_subscribe(message: Message, broker: BrokerClientUser) -> None:
  result = await broker.subscribe_broadcast(message.from_user.id)
  if result is None:
    await message.answer(
      f"{emojis.WARNING} Failed to update subscription. Try again later."
    )
    return
  await message.answer(
    messages.UserMessages.format_broadcast_subscription(True, result)
  )


@router.message(Command("unsubscribe"))
async def cmd_unsubscribe(message: Message, broker: BrokerClientUser) -> None:
  result = await broker.unsubscribe_broadcast(message.from_user.id)
  if result is None:
    await message.answer(
      f"{emojis.WARNING} Failed to update subscription. Try again later."
    )
    return
  await message.answer(
    messages.UserMessages.format_broadcast_subscription(False, result)
  )


# /subscribeall and /unsubscribeall are the bulk form: one switch over every
# account the user holds right now, no /switch round per account. Accounts linked
# afterwards start off, as with any new link.


@router.message(Command("subscribeall"))
async def cmd_subscribe_all(message: Message, broker: BrokerClientUser) -> None:
  result = await broker.subscribe_all_broadcast(message.from_user.id)
  if result is None:
    await message.answer(
      f"{emojis.WARNING} Failed to update subscription. Try again later."
    )
    return
  await message.answer(
    messages.UserMessages.format_broadcast_subscription_all(True, result)
  )


@router.message(Command("unsubscribeall"))
async def cmd_unsubscribe_all(message: Message, broker: BrokerClientUser) -> None:
  result = await broker.unsubscribe_all_broadcast(message.from_user.id)
  if result is None:
    await message.answer(
      f"{emojis.WARNING} Failed to update subscription. Try again later."
    )
    return
  await message.answer(
    messages.UserMessages.format_broadcast_subscription_all(False, result)
  )


@router.message(Command("unlink"))
async def cmd_unlink(message: Message, account: dict[str, Any]) -> None:
  await message.answer(
    "Are you sure you want to <b>unlink</b> your active account "
    f"(<code>{account.get('account_id')}</code>) from Telegram?",
    reply_markup=inline.confirm_keyboard("unlink"),
  )


@router.callback_query(F.data == "unlink:confirm")
async def cb_unlink(
  call: CallbackQuery, broker: BrokerClientUser, menu: CommandMenu
) -> None:
  ok = await broker.unlink(call.from_user.id)
  if ok:
    # Unlinking drops the *active* account, and the user may still hold others,
    # so the broker decides whether the commands go away — not this handler.
    await menu.refresh(call.bot, broker, call.from_user.id)
  await safe_edit_text(
    call.message,
    f"{emojis.CHECK} Unlinked. Type /start to link again."
    if ok
    else f"{emojis.CROSS} Unlink failed. Try again later.",
  )
  await call.answer()


@router.callback_query(F.data == "unlink:cancel")
async def cb_unlink_cancel(call: CallbackQuery) -> None:
  await safe_edit_text(call.message, "Cancelled.")
  await call.answer()
