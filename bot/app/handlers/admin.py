"""
app/handlers/admin.py — Admin commands (protected by IsAdmin at router level).

Admins do NOT need a linked account, so this router carries no AuthMiddleware —
only the IsAdmin filter. Everything maps to existing broker management endpoints.

Callback-data scheme (all well under Telegram's 64-byte limit; account_id is
String(50) and never contains ':'):
- aacc:{offset}                /admin_accounts pagination
- asig:{signal_uxid}:{offset}  /admin_signal chat copies
- asetpg:{offset}              /admin_settings pagination
- naccids:{market}:{gateway}:{offset}  /admin_newaccount existing ids pagination
- pg:{picker}[:{arg}]:{offset} Prev/Next under any button picker (see
                                cb_picker_page and app/paged_lists.py)
- atrp:{account_id}            picker → show trades
- atr:{account_id}:{offset}    trades pagination
- aflat:confirm|cancel         target resolved server-side, kept in FSM data
                                (account_id alone can't go in callback_data —
                                the broker now requires market + gateway
                                alongside it, see admin_flat's docstring)
- aflatc:{index}               disambiguation picker → picks aflat_candidates[index]
- afls:{index|a}               /aflat scope picker → strategy (index into FSM
                                aflat_strategies, or "a" for All)
- aflm:{market|a}              /aflat scope picker → market ("a" for All)
- aflg:{gateway|a}             /aflat scope picker → gateway ("a" for All)
- aclean:pick:{scope}          /admin_clean_signals scope buttons
- aclean:confirm|cancel        picked scope kept in FSM data with the message id
- aclean:status                refresh the clean run's progress
- arotp:{account_id}           picker → rotate confirm
- arot:{account_id}:ok|no      rotate confirm
- aset:{slug}                  toggle a broker setting
- nacc:m:{market}               /newaccount → gateway picker
- nacc:g:{market}:{gateway}     gateway picker → prompt for account_id
- alink:{account_uuid}         /admin_linkaccount picker → prompt for tg id
- ainv:{account_uuid}          /admin_invite_url picker → build the invite link
                                (the row UUID, not the link token — a bearer
                                secret has no business in callback_data)
"""

from __future__ import annotations

import html
import json
import time
from typing import Awaitable, Callable, Optional

from aiogram import F, Router
from aiogram.enums import ChatType
from aiogram.filters import Command, CommandObject
from aiogram.fsm.context import FSMContext
from aiogram.types import (
  CallbackQuery,
  InlineKeyboardMarkup,
  LinkPreviewOptions,
  Message,
)
from aiogram.utils.deep_linking import create_start_link

from app import emojis, paged_lists
from app.constants import GATEWAYS_BY_MARKET, MARKETS
from app.filters.is_admin import IsAdmin
from app.presenters import messages
from app.services.menu import CommandMenu
from app.states import (
  AdminCryptoAllowedSymbol,
  AdminFindSignal,
  AdminCryptoMaxLeverage,
  AdminMaxOpenOrders,
  AdminLinkAccount,
  AdminBroadcastReplyChats,
  AdminPublicBroadcastChats,
  CreateAccount,
  SetStrategyMagicMap,
)
from app.utils.invite import to_payload
from app.utils.signal_id import parse_signal_id
from app.utils.pagination import PagedList
from app.utils.telegram import safe_edit_reply_markup, safe_edit_text
from app.utils.timezone import offset_hours_from_payload
from app.keyboards import inline
from app.services.broker_client import BrokerClientAdmin

router = Router(name="admin")
router.message.filter(IsAdmin())
router.callback_query.filter(IsAdmin())


# ── /accounts ───────────────────────────────────────────────────────
# /v1/accounts returns every account in one response, so the page is sliced
# here rather than requested.


async def _accounts_view(
  broker_admin: BrokerClientAdmin, offset: int
) -> tuple[Optional[str], Optional[InlineKeyboardMarkup]]:
  accounts = await broker_admin.admin_list_accounts()
  if accounts is None:
    return None, None
  page = paged_lists.ADMIN_ACCOUNTS.page(accounts, offset)
  return (
    messages.AdminMessages.format_accounts_admin(page),
    paged_lists.ADMIN_ACCOUNTS.keyboard(page),
  )


@router.message(Command("admin_accounts", "accounts"))
async def cmd_accounts(message: Message, broker_admin: BrokerClientAdmin) -> None:
  text, kb = await _accounts_view(broker_admin, 0)
  if text is None:
    await message.answer(f"{emojis.WARNING} Failed to fetch account list.")
    return
  await message.answer(text, reply_markup=kb)


@router.callback_query(F.data.startswith("aacc:"))
async def cb_accounts_page(
  call: CallbackQuery, broker_admin: BrokerClientAdmin
) -> None:
  raw = call.data.split(":", 1)[1]
  if not raw.isdigit():
    await call.answer()
    return
  text, kb = await _accounts_view(broker_admin, int(raw))
  if text is None:
    await call.answer("Failed to load data", show_alert=True)
    return
  await safe_edit_text(call.message, text, kb)
  await call.answer()


# ── /atrades ────────────────────────────────────────────────────────


async def _atrades_view(
  broker_admin: BrokerClientAdmin, account_id: str, offset: int
) -> tuple[Optional[str], Optional[InlineKeyboardMarkup]]:
  paged = paged_lists.ADMIN_TRADES
  payload = await broker_admin.admin_list_trades(
    account_id, limit=paged.page_size, offset=offset
  )
  if payload is None:
    return None, None
  tz_offset = offset_hours_from_payload(await broker_admin.get_notification_timezone())
  return (
    messages.AdminMessages.format_admin_trades(account_id, payload, tz_offset),
    paged.keyboard(paged.page_from_payload(payload), args=(account_id,)),
  )


@router.message(Command("admin_trades", "atrades"))
async def cmd_atrades(
  message: Message, command: CommandObject, broker_admin: BrokerClientAdmin
) -> None:
  arg = (command.args or "").strip()
  if arg:
    text, kb = await _atrades_view(broker_admin, arg, 0)
    if text is None:
      await message.answer(f"{emojis.WARNING} Failed to fetch trades for this account.")
      return
    await message.answer(text, reply_markup=kb)
    return

  accounts = await broker_admin.admin_list_accounts()
  if not accounts:
    await message.answer("No accounts.")
    return
  await message.answer(
    "Choose an account to view trades:",
    reply_markup=inline.accounts_picker(accounts, "atrp"),
  )


@router.callback_query(F.data.startswith("atrp:"))
async def cb_atrades_pick(call: CallbackQuery, broker_admin: BrokerClientAdmin) -> None:
  account_id = call.data.split(":", 1)[1]
  text, kb = await _atrades_view(broker_admin, account_id, 0)
  if text is None:
    await call.answer("Failed to load data", show_alert=True)
    return
  await safe_edit_text(call.message, text, kb)
  await call.answer()


@router.callback_query(F.data.startswith("atr:"))
async def cb_atrades_page(call: CallbackQuery, broker_admin: BrokerClientAdmin) -> None:
  parts = call.data.split(":")  # ["atr", account_id, offset]
  if len(parts) != 3 or not parts[2].isdigit():
    await call.answer()
    return
  text, kb = await _atrades_view(broker_admin, parts[1], int(parts[2]))
  if text is None:
    await call.answer("Failed to load data", show_alert=True)
    return
  await safe_edit_text(call.message, text, kb)
  await call.answer()


# ── Picker pages ────────────────────────────────────────────────────
# Turning the page of a button picker changes only its buttons, so one handler
# serves them all. Each entry rebuilds its keyboard at the requested offset, or
# returns None when what it listed is gone.

PickerBuilder = Callable[
  [FSMContext, BrokerClientAdmin, list[str], int],
  Awaitable[Optional[InlineKeyboardMarkup]],
]


async def _aflat_strategies_page(
  state: FSMContext, _: BrokerClientAdmin, args: list[str], offset: int
) -> Optional[InlineKeyboardMarkup]:
  # From FSM data, never re-fetched: the buttons address this list by index.
  strategies = (await state.get_data()).get("aflat_strategies")
  if strategies is None:
    return None
  return inline.aflat_strategy_picker(strategies, offset)


async def _aflat_candidates_page(
  state: FSMContext, _: BrokerClientAdmin, args: list[str], offset: int
) -> Optional[InlineKeyboardMarkup]:
  candidates = (await state.get_data()).get("aflat_candidates")
  if not candidates:
    return None
  return inline.aflat_candidates_picker(candidates, offset)


async def _aflat_markets_page(
  state: FSMContext, _: BrokerClientAdmin, args: list[str], offset: int
) -> Optional[InlineKeyboardMarkup]:
  if (await state.get_data()).get("aflat_scope") is None:
    return None
  return inline.aflat_market_picker(offset)


async def _aflat_gateways_page(
  state: FSMContext, _: BrokerClientAdmin, args: list[str], offset: int
) -> Optional[InlineKeyboardMarkup]:
  scope = (await state.get_data()).get("aflat_scope")
  if scope is None:
    return None
  return inline.aflat_gateway_picker(scope.get("market"), offset)


async def _new_account_markets_page(
  state: FSMContext, _: BrokerClientAdmin, args: list[str], offset: int
) -> Optional[InlineKeyboardMarkup]:
  return inline.market_picker(offset)


async def _new_account_gateways_page(
  state: FSMContext, _: BrokerClientAdmin, args: list[str], offset: int
) -> Optional[InlineKeyboardMarkup]:
  if len(args) != 1 or args[0] not in MARKETS:
    return None
  return inline.gateway_picker(args[0], offset)


def _account_picker_page(action_prefix: str) -> PickerBuilder:
  # The link and invite pickers address an account by row UUID, the others by
  # account_id — see the two builders in keyboards/inline.py.
  build = (
    inline.accounts_uuid_picker
    if action_prefix in ("alink", "ainv")
    else inline.accounts_picker
  )

  async def _page(
    state: FSMContext, broker_admin: BrokerClientAdmin, args: list[str], offset: int
  ) -> Optional[InlineKeyboardMarkup]:
    accounts = await broker_admin.admin_list_accounts()
    if not accounts:
      return None
    return build(accounts, action_prefix, offset)

  return _page


_PICKER_PAGES: dict[PagedList, PickerBuilder] = {
  paged_lists.AFLAT_STRATEGIES: _aflat_strategies_page,
  paged_lists.AFLAT_CANDIDATES: _aflat_candidates_page,
  paged_lists.AFLAT_MARKETS: _aflat_markets_page,
  paged_lists.AFLAT_GATEWAYS: _aflat_gateways_page,
  paged_lists.NEW_ACCOUNT_MARKETS: _new_account_markets_page,
  paged_lists.NEW_ACCOUNT_GATEWAYS: _new_account_gateways_page,
  **{
    paged: _account_picker_page(prefix)
    for prefix, paged in paged_lists.ACCOUNT_PICKERS.items()
  },
}


@router.callback_query(F.data.startswith("pg:"))
async def cb_picker_page(
  call: CallbackQuery, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  for paged, build in _PICKER_PAGES.items():
    parsed = paged.parse(call.data)
    if parsed is None:
      continue
    args, offset = parsed
    keyboard = await build(state, broker_admin, args, offset)
    if keyboard is None:
      await call.answer(
        f"{emojis.WARNING} Expired — run the command again.", show_alert=True
      )
      return
    await safe_edit_reply_markup(call.message, keyboard)
    break
  await call.answer()


# ── /aflat ──────────────────────────────────────────────────────────
# Two entry shapes:
#   /aflat                → sequential scope pickers (strategy → market →
#                            gateway → confirm), each carrying an "All" row so
#                            the admin can stay broad or narrow at will.
#   /aflat <account_id>   → resolve one account and confirm. account_id alone
#                            no longer identifies a single account (the broker
#                            now requires market + gateway alongside it — see
#                            FlatRequest's docstring), so the live account list
#                            is fetched first to bind market/gateway to the
#                            resolved target, and — because that target can't
#                            safely fit in callback_data — it lives in FSM
#                            data; only confirm/cancel travels on the wire.


def _aflat_scope_text(scope: dict) -> str:
  parts = []
  strat = scope.get("strategy")
  parts.append(
    f"strategy=<code>{html.escape(str(strat))}</code>"
    if strat
    else "strategy=<b>ALL</b>"
  )
  market = scope.get("market")
  parts.append(
    f"market=<b>{html.escape(str(market))}</b>" if market else "market=<b>ALL</b>"
  )
  gateway = scope.get("gateway")
  parts.append(
    f"gateway=<b>{html.escape(str(gateway))}</b>" if gateway else "gateway=<b>ALL</b>"
  )
  return " · ".join(parts)


def _aflat_target_confirm_text(account: dict) -> str:
  return (
    f"{emojis.WARNING} Confirm <b>FLAT</b> (close positions) for account "
    f"<code>{html.escape(str(account.get('account_id')))}</code> "
    f"({html.escape(str(account.get('market')))}/"
    f"{html.escape(str(account.get('gateway')))})?"
  )


def _aflat_scope_confirm_text(scope: dict) -> str:
  return (
    f"{emojis.WARNING} Confirm <b>FLAT</b> (close positions) with scope:\n"
    f"{_aflat_scope_text(scope)}"
  )


async def _aflat_start_scope_flow(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  """Kick off the strategy → market → gateway → confirm picker sequence.

  The strategy list is fetched from the broker and stashed in FSM data so the
  strategy callback can safely reference it by index (raw names would risk
  Telegram's 64-byte callback_data cap and echo user text back on the wire).
  A failed fetch degrades to an empty list; the admin can still pick "All"."""
  strategies = await broker_admin.admin_list_strategies() or []
  await state.update_data(
    aflat_target="*",
    aflat_candidates=None,
    aflat_strategies=strategies,
    aflat_scope={"strategy": None, "market": None, "gateway": None},
  )
  await message.answer(
    f"{emojis.WARNING} <b>FLAT</b> scope — pick a strategy (or All):",
    reply_markup=inline.aflat_strategy_picker(strategies),
  )


@router.message(Command("admin_flat", "aflat"))
async def cmd_aflat(
  message: Message,
  command: CommandObject,
  state: FSMContext,
  broker_admin: BrokerClientAdmin,
) -> None:
  arg = (command.args or "").strip()
  if not arg:
    await _aflat_start_scope_flow(message, state, broker_admin)
    return

  accounts = await broker_admin.admin_list_accounts() or []
  matches = [a for a in accounts if a.get("account_id") == arg]

  if not matches:
    await message.answer(
      f"{emojis.WARNING} No account found with id <code>{html.escape(arg)}</code>."
    )
    return

  if len(matches) > 1:
    await state.update_data(aflat_target=None, aflat_candidates=matches)
    await message.answer(
      f"{emojis.WARNING} <code>{html.escape(arg)}</code> matches {len(matches)} accounts "
      "on different gateways — pick the one to flat:",
      reply_markup=inline.aflat_candidates_picker(matches),
    )
    return

  account = matches[0]
  await state.update_data(aflat_target=account, aflat_candidates=None)
  await message.answer(
    _aflat_target_confirm_text(account), reply_markup=inline.confirm_keyboard("aflat")
  )


@router.callback_query(F.data.startswith("aflatc:"))
async def cb_aflat_pick(call: CallbackQuery, state: FSMContext) -> None:
  try:
    idx = int(call.data.split(":", 1)[1])
  except (IndexError, ValueError):
    await call.answer()
    return
  data = await state.get_data()
  candidates = data.get("aflat_candidates") or []
  if idx < 0 or idx >= len(candidates):
    await call.answer(f"{emojis.WARNING} Expired — run /aflat again.", show_alert=True)
    return

  account = candidates[idx]
  await state.update_data(aflat_target=account, aflat_candidates=None)
  await safe_edit_text(
    call.message, _aflat_target_confirm_text(account), inline.confirm_keyboard("aflat")
  )
  await call.answer()


@router.callback_query(F.data.startswith("afls:"))
async def cb_aflat_pick_strategy(call: CallbackQuery, state: FSMContext) -> None:
  raw = call.data.split(":", 1)[1]
  data = await state.get_data()
  strategies = data.get("aflat_strategies") or []
  scope = dict(data.get("aflat_scope") or {})

  if raw == inline.AFLAT_ALL:
    scope["strategy"] = None
  else:
    try:
      idx = int(raw)
    except ValueError:
      await call.answer()
      return
    if idx < 0 or idx >= len(strategies):
      await call.answer(
        f"{emojis.WARNING} Expired — run /aflat again.", show_alert=True
      )
      return
    scope["strategy"] = strategies[idx]

  await state.update_data(aflat_scope=scope)
  await safe_edit_text(
    call.message,
    f"{emojis.WARNING} <b>FLAT</b> scope — pick a market (or All):\n"
    f"{_aflat_scope_text(scope)}",
    inline.aflat_market_picker(),
  )
  await call.answer()


@router.callback_query(F.data.startswith("aflm:"))
async def cb_aflat_pick_market(call: CallbackQuery, state: FSMContext) -> None:
  raw = call.data.split(":", 1)[1]
  data = await state.get_data()
  scope = dict(data.get("aflat_scope") or {})

  if raw == inline.AFLAT_ALL:
    scope["market"] = None
  elif raw in MARKETS:
    scope["market"] = raw
  else:
    await call.answer()
    return

  await state.update_data(aflat_scope=scope)
  await safe_edit_text(
    call.message,
    f"{emojis.WARNING} <b>FLAT</b> scope — pick a gateway (or All):\n"
    f"{_aflat_scope_text(scope)}",
    inline.aflat_gateway_picker(scope.get("market")),
  )
  await call.answer()


@router.callback_query(F.data.startswith("aflg:"))
async def cb_aflat_pick_gateway(call: CallbackQuery, state: FSMContext) -> None:
  raw = call.data.split(":", 1)[1]
  data = await state.get_data()
  scope = dict(data.get("aflat_scope") or {})

  if raw == inline.AFLAT_ALL:
    scope["gateway"] = None
  else:
    market = scope.get("market")
    valid_gateways = (
      GATEWAYS_BY_MARKET.get(market, [])
      if market
      else [gw for lst in GATEWAYS_BY_MARKET.values() for gw in lst]
    )
    if raw not in valid_gateways:
      await call.answer()
      return
    scope["gateway"] = raw

  await state.update_data(aflat_scope=scope)
  await safe_edit_text(
    call.message,
    _aflat_scope_confirm_text(scope),
    inline.confirm_keyboard("aflat"),
  )
  await call.answer()


@router.callback_query(F.data.in_({"aflat:confirm", "aflat:cancel"}))
async def cb_aflat(
  call: CallbackQuery, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  decision = call.data.split(":", 1)[1]
  data = await state.get_data()
  target = data.get("aflat_target")
  scope = data.get("aflat_scope") or {}
  await state.update_data(
    aflat_target=None,
    aflat_candidates=None,
    aflat_strategies=None,
    aflat_scope=None,
  )

  if decision != "confirm" or target is None:
    await safe_edit_text(call.message, "Cancelled.")
    await call.answer()
    return

  if target == "*":
    result = await broker_admin.admin_flat(
      strategy=scope.get("strategy"),
      market=scope.get("market"),
      gateway=scope.get("gateway"),
    )
  else:
    result = await broker_admin.admin_flat(
      account_id=target.get("account_id"),
      market=target.get("market"),
      gateway=target.get("gateway"),
    )

  if result is None:
    await safe_edit_text(call.message, f"{emojis.CROSS} FLAT failed.")
  else:
    await safe_edit_text(call.message, messages.format_command_result(result))
  await call.answer()


# ── /rotate ─────────────────────────────────────────────────────────


def _rotate_prompt(account_id: str) -> str:
  return (
    f"{emojis.WARNING} Rotate link token for <code>{html.escape(account_id)}</code>? "
    "The old token will be revoked."
  )


@router.message(Command("admin_rotate", "rotate"))
async def cmd_rotate(
  message: Message, command: CommandObject, broker_admin: BrokerClientAdmin
) -> None:
  arg = (command.args or "").strip()
  if arg:
    await message.answer(
      _rotate_prompt(arg), reply_markup=inline.admin_confirm("arot", arg)
    )
    return
  accounts = await broker_admin.admin_list_accounts()
  if not accounts:
    await message.answer("No accounts.")
    return
  await message.answer(
    "Choose an account to rotate its token:",
    reply_markup=inline.accounts_picker(accounts, "arotp"),
  )


@router.callback_query(F.data.startswith("arotp:"))
async def cb_rotate_pick(call: CallbackQuery) -> None:
  account_id = call.data.split(":", 1)[1]
  await safe_edit_text(
    call.message, _rotate_prompt(account_id), inline.admin_confirm("arot", account_id)
  )
  await call.answer()


@router.callback_query(F.data.startswith("arot:"))
async def cb_rotate(call: CallbackQuery, broker_admin: BrokerClientAdmin) -> None:
  parts = call.data.split(":")  # ["arot", account_id, decision]
  if len(parts) != 3:
    await call.answer()
    return
  account_id, decision = parts[1], parts[2]
  if decision != "ok":
    await safe_edit_text(call.message, "Cancelled.")
    await call.answer()
    return
  result = await broker_admin.admin_rotate_token(account_id)
  if result is None:
    await safe_edit_text(call.message, f"{emojis.CROSS} Token rotation failed.")
  else:
    await safe_edit_text(
      call.message, messages.AdminMessages.format_rotate_result(result)
    )
  await call.answer()


# ── /admin_help ─────────────────────────────────────────────────────
# The menu divider between the user and admin command groups is a real
# command; running it lists the admin commands.


@router.message(Command("admin_help"))
async def cmd_admin_help(message: Message) -> None:
  await message.answer(messages.AdminMessages.ADMIN_HELP)


# ── /admin_linkaccount ──────────────────────────────────────────────
# Admin binds a Telegram user to an account directly (no invite token). Pick
# the account (resolved by its unambiguous UUID), then type the Telegram id.


@router.message(Command("admin_linkaccount", "linkaccount"))
async def cmd_admin_linkaccount(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  await state.clear()
  accounts = await broker_admin.admin_list_accounts()
  if not accounts:
    await message.answer("No accounts.")
    return
  await message.answer(
    "Choose an account to link a Telegram user to:",
    reply_markup=inline.accounts_uuid_picker(accounts, "alink"),
  )


@router.callback_query(F.data.startswith("alink:"))
async def cb_admin_linkaccount_pick(call: CallbackQuery, state: FSMContext) -> None:
  account_uuid = call.data.split(":", 1)[1]
  await state.update_data(alink_account_uuid=account_uuid)
  await state.set_state(AdminLinkAccount.waiting_for_telegram_id)
  await safe_edit_text(
    call.message,
    "Send the <b>Telegram user id</b> (numeric) to link to account "
    f"<code>{html.escape(account_uuid)}</code>:",
    None,
  )
  await call.answer()


@router.message(
  AdminLinkAccount.waiting_for_telegram_id, F.text & ~F.text.startswith("/")
)
async def receive_link_telegram_id(
  message: Message,
  state: FSMContext,
  broker_admin: BrokerClientAdmin,
  menu: CommandMenu,
) -> None:
  raw = (message.text or "").strip()
  if not raw.isdigit():
    await message.answer(f"{emojis.WARNING} Please send a numeric Telegram user id.")
    return

  data = await state.get_data()
  account_uuid = data.get("alink_account_uuid")
  if not account_uuid:
    await state.clear()
    await message.answer(
      f"{emojis.CROSS} Session expired. Run /admin_linkaccount again."
    )
    return

  account = await broker_admin.admin_link_telegram(account_uuid, int(raw))
  await state.clear()
  if account is None:
    await message.answer(
      f"{emojis.CROSS} Failed to link (account not found?). "
      "Run /admin_linkaccount to retry."
    )
    return
  # The user linked from here has been sitting on the /start-only menu; give
  # them their commands now instead of when they next message the bot.
  await menu.sync(message.bot, int(raw), linked=True)
  await message.answer(messages.AdminMessages.format_linked_account(account, int(raw)))


@router.message(AdminLinkAccount.waiting_for_telegram_id, ~F.text)
async def prompt_link_telegram_id_text(message: Message) -> None:
  await message.answer(f"{emojis.WARNING} Please send the Telegram user id as text.")


# ── /admin_invite_url ───────────────────────────────────────────────
# Turn an account's link token into a t.me deep link. Tapping it opens the bot
# with ``/start <code>``, which links the account on the spot — the end user
# never pastes a UUID (see handlers/start.py). The link is only a packaging of
# the token: it grants exactly the same access and dies with the same
# /admin_rotate, so it needs no broker-side state of its own.


async def _invite_url(bot, code: Optional[str]) -> Optional[str]:
  """Deep link for *code*, or None if it isn't a UUID. Callers that already
  hold a token (account creation) use this to offer the link inline instead of
  sending the admin back through /admin_invite_url."""
  payload = to_payload(code) if code else None
  if payload is None:
    return None
  return await create_start_link(bot, payload)


async def _answer_invite_url(
  message: Message, code: str, account: Optional[dict] = None
) -> None:
  url = await _invite_url(message.bot, code)
  if url is None:
    await message.answer(
      f"{emojis.WARNING} <code>{html.escape(code)}</code> is not a valid UUID code."
    )
    return
  await message.answer(messages.AdminMessages.format_invite_url(url, account))


@router.message(Command("admin_invite_url", "invite_url", "invite"))
async def cmd_invite_url(
  message: Message, command: CommandObject, broker_admin: BrokerClientAdmin
) -> None:
  arg = (command.args or "").strip()
  if arg:
    await _answer_invite_url(message, arg)
    return

  accounts = await broker_admin.admin_list_accounts()
  if not accounts:
    await message.answer("No accounts.")
    return
  await message.answer(
    "Choose an account to create an invite link for:",
    reply_markup=inline.accounts_uuid_picker(accounts, "ainv"),
  )


@router.callback_query(F.data.startswith("ainv:"))
async def cb_invite_url_pick(
  call: CallbackQuery, broker_admin: BrokerClientAdmin
) -> None:
  account_uuid = call.data.split(":", 1)[1]
  # The picker carries the row UUID, so the token is re-fetched here rather than
  # parked in callback_data where it would sit in the client's update history.
  accounts = await broker_admin.admin_list_accounts() or []
  account = next((a for a in accounts if str(a.get("id")) == account_uuid), None)
  if account is None or not account.get("link_token"):
    await call.answer("Account not found", show_alert=True)
    return
  await _answer_invite_url(call.message, str(account["link_token"]), account)
  await call.answer()


# ── /newaccount ─────────────────────────────────────────────────────
# Pre-register an account (market + gateway + admin-typed suffix) before it
# has traded, so a link token can be issued right away. account_id itself
# stays bare in the DB — market/gateway are separate fields; the picker just
# spares the admin from typing/misformatting the <market>-<gateway>- prefix.


@router.message(Command("admin_newaccount", "newaccount"))
async def cmd_newaccount(message: Message, state: FSMContext) -> None:
  await state.clear()
  await message.answer(
    f"{emojis.FOLDER} <b>New account</b>\n\nChoose a market:",
    reply_markup=inline.market_picker(),
  )


@router.callback_query(F.data.startswith("nacc:m:"))
async def cb_newaccount_market(call: CallbackQuery) -> None:
  market = call.data.split(":", 2)[2]
  if market not in MARKETS:
    await call.answer()
    return
  await safe_edit_text(
    call.message,
    f"Market: <b>{market}</b>\n\nChoose a gateway:",
    inline.gateway_picker(market),
  )
  await call.answer()


@router.callback_query(F.data.startswith("nacc:g:"))
async def cb_newaccount_gateway(
  call: CallbackQuery, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  parts = call.data.split(":")  # ["nacc", "g", market, gateway]
  market = parts[2] if len(parts) > 2 else ""
  gateway = parts[3] if len(parts) > 3 else ""
  if gateway not in GATEWAYS_BY_MARKET.get(market, []):
    await call.answer()
    return

  await state.update_data(market=market, gateway=gateway)
  await state.set_state(CreateAccount.waiting_for_account_id)

  text, kb = await _new_account_prompt(broker_admin, market, gateway, 0)
  await safe_edit_text(call.message, text, kb)
  await call.answer()


async def _new_account_prompt(
  broker_admin: BrokerClientAdmin, market: str, gateway: str, offset: int
) -> tuple[str, Optional[InlineKeyboardMarkup]]:
  """The account_id prompt with one page of the ids already registered."""
  accounts = await broker_admin.admin_list_accounts() or []
  paged = paged_lists.EXISTING_ACCOUNT_IDS
  page = paged.page(
    [a for a in accounts if a.get("market") == market and a.get("gateway") == gateway],
    offset,
  )
  return (
    messages.AdminMessages.format_new_account_prompt(market, gateway, page),
    paged.keyboard(page, args=(market, gateway)),
  )


@router.callback_query(F.data.startswith("naccids:"))
async def cb_newaccount_ids_page(
  call: CallbackQuery, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  parsed = paged_lists.EXISTING_ACCOUNT_IDS.parse(call.data)
  if parsed is None or len(parsed[0]) != 2:
    await call.answer()
    return
  (market, gateway), offset = parsed
  data = await state.get_data()
  # Only while the bot is still waiting for an id for this pair: otherwise the
  # edit would bring back a prompt whose answer goes nowhere.
  if (
    await state.get_state() != CreateAccount.waiting_for_account_id.state
    or data.get("market") != market
    or data.get("gateway") != gateway
  ):
    await call.answer(
      f"{emojis.WARNING} Expired — run /newaccount again.", show_alert=True
    )
    return
  text, kb = await _new_account_prompt(broker_admin, market, gateway, offset)
  await safe_edit_text(call.message, text, kb)
  await call.answer()


@router.message(CreateAccount.waiting_for_account_id, F.text & ~F.text.startswith("/"))
async def receive_new_account_id(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  raw = (message.text or "").strip()
  if not raw or len(raw) > 50 or any(ch.isspace() or ch == ":" for ch in raw):
    await message.answer(
      f"{emojis.WARNING} Invalid account_id (no ':' or spaces, max 50 chars). Please try again."
    )
    return

  data = await state.get_data()
  market, gateway = data.get("market"), data.get("gateway")
  if not market or not gateway:
    await state.clear()
    await message.answer(f"{emojis.CROSS} Session expired. Run /newaccount again.")
    return

  account = await broker_admin.admin_create_account(raw, market, gateway)
  await state.clear()
  if account is None:
    await message.answer(
      f"{emojis.CROSS} Failed to create account (it may already exist). Run /newaccount to retry."
    )
    return
  # The token is in hand, so the invite link comes free — no second command.
  url = await _invite_url(message.bot, account.get("link_token"))
  await message.answer(messages.AdminMessages.format_account_created(account, url))


@router.message(CreateAccount.waiting_for_account_id, ~F.text)
async def prompt_new_account_id_text(message: Message) -> None:
  await message.answer(f"{emojis.WARNING} Please send the account_id as text.")


# ── /settings ───────────────────────────────────────────────────────


async def _render_settings(
  broker_admin: BrokerClientAdmin, offset: int = 0, slug: Optional[str] = None
) -> tuple[Optional[str], Optional[InlineKeyboardMarkup]]:
  """One page of settings: the one at *offset*, or the one holding *slug* so a
  toggle doesn't throw the admin back to page one."""
  states = await broker_admin.admin_get_settings()
  if states is None:
    return None, None
  paged = paged_lists.SETTINGS
  if slug is not None:
    position = next(
      (i for i, s in enumerate(states) if inline.setting_slug(s) == slug), 0
    )
    offset = position - position % paged.page_size
  page = paged.page(states, offset)
  return messages.AdminMessages.format_settings(page), inline.settings_keyboard(page)


@router.message(Command("admin_settings", "settings"))
async def cmd_settings(message: Message, broker_admin: BrokerClientAdmin) -> None:
  text, kb = await _render_settings(broker_admin)
  if text is None:
    await message.answer(f"{emojis.WARNING} Failed to fetch broker settings.")
    return
  await message.answer(text, reply_markup=kb)


@router.callback_query(F.data.startswith("asetpg:"))
async def cb_settings_page(
  call: CallbackQuery, broker_admin: BrokerClientAdmin
) -> None:
  parsed = paged_lists.SETTINGS.parse(call.data)
  if parsed is None:
    await call.answer()
    return
  text, kb = await _render_settings(broker_admin, parsed[1])
  if text is None:
    await call.answer("Failed to load data", show_alert=True)
    return
  await safe_edit_text(call.message, text, kb)
  await call.answer()


@router.callback_query(F.data.startswith("aset:"))
async def cb_settings_toggle(
  call: CallbackQuery, broker_admin: BrokerClientAdmin
) -> None:
  slug = call.data.split(":", 1)[1]
  await broker_admin.admin_toggle_setting(slug)
  text, kb = await _render_settings(broker_admin, slug=slug)
  if text is None:
    await call.answer("Error", show_alert=True)
    return
  await safe_edit_text(call.message, text, kb)
  await call.answer("Updated")


# ── /admin_magicmap ─────────────────────────────────────────────────
# Edit the strategy → magic-number map (broker setting `strategy_magic_map`)
# by typing a JSON object. The broker validates + stores it; workers pick up
# the new map on their next connect. `/admin_magicmap {"X": 1}` sets it in one
# shot; bare `/admin_magicmap` shows the current value and waits for the text.


def _parse_magic_map_input(
  raw: str,
) -> tuple[Optional[dict[str, int]], Optional[str]]:
  """Parse admin-typed text into a {strategy: magic} map, or return an error
  message (the broker re-validates server-side, but parsing here gives the admin
  immediate feedback)."""
  try:
    data = json.loads(raw)
  except json.JSONDecodeError as exc:
    return None, f"Invalid JSON: {html.escape(str(exc))}"
  if not isinstance(data, dict):
    return None, 'Expected a JSON object, e.g. {"MT5_GOLD_M5_V1": 20260409}.'
  if not data:
    return None, "Provide at least one strategy → magic number entry."
  cleaned: dict[str, int] = {}
  for key, value in data.items():
    # bool is an int subclass, but a magic number is never true/false.
    if isinstance(value, bool) or not isinstance(value, int):
      return None, f"Magic number for '{html.escape(str(key))}' must be an integer."
    cleaned[str(key)] = value
  return cleaned, None


async def _apply_magic_map(
  message: Message, broker_admin: BrokerClientAdmin, raw: str
) -> bool:
  """Validate *raw* and push it to the broker. Returns True once applied, False
  if the input was rejected (an error was already sent to the admin)."""
  parsed, error = _parse_magic_map_input(raw)
  if error is not None:
    await message.answer(f"{emojis.WARNING} {error}")
    return False
  result = await broker_admin.set_strategy_magic_map(parsed)
  if result is None:
    await message.answer(
      f"{emojis.CROSS} Failed to update the strategy magic map. Please try again."
    )
    return False
  await message.answer(
    messages.AdminMessages.format_magic_map_updated(str(result.get("value")))
  )
  return True


@router.message(Command("admin_magicmap", "magicmap"))
async def cmd_magicmap(
  message: Message,
  command: CommandObject,
  state: FSMContext,
  broker_admin: BrokerClientAdmin,
) -> None:
  await state.clear()
  arg = (command.args or "").strip()
  if arg:
    await _apply_magic_map(message, broker_admin, arg)
    return
  current = await broker_admin.get_strategy_magic_map()
  value = current.get("value") if current else None
  await state.set_state(SetStrategyMagicMap.waiting_for_value)
  await message.answer(messages.AdminMessages.format_magic_map_prompt(value))


@router.message(SetStrategyMagicMap.waiting_for_value, F.text & ~F.text.startswith("/"))
async def receive_magic_map(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  applied = await _apply_magic_map(message, broker_admin, (message.text or "").strip())
  # On a parse/validation error stay in the state so the admin can correct and
  # resend; only clear once the update actually lands.
  if applied:
    await state.clear()


@router.message(SetStrategyMagicMap.waiting_for_value, ~F.text)
async def prompt_magic_map_text(message: Message) -> None:
  await message.answer(f"{emojis.WARNING} Please send the magic map as JSON text.")


# ── /admin_crypto_symbols ───────────────────────────────────────────
# Show the current CRYPTO_ALLOWED_SYMBOL_KEY value and prompt for a new one as
# a comma-separated list. Normalisation (trim/upper/dedup) lives on the broker
# side; the bot just forwards the raw split so a single validation path stays.


@router.message(Command("admin_crypto_symbols", "crypto_symbols"))
async def cmd_admin_crypto_symbols(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  await state.clear()
  current = await broker_admin.get_crypto_allowed_symbol()
  if current is None:
    await message.answer(f"{emojis.WARNING} Failed to fetch current symbols.")
    return
  await state.set_state(AdminCryptoAllowedSymbol.waiting_for_symbols)
  value = str(current.get("value") or "")
  shown = html.escape(value) if value else "<i>(unset)</i>"
  await message.answer(
    f"{emojis.GEAR} <b>Crypto allowed symbols</b>\n\n"
    f"Current: <code>{shown}</code>\n\n"
    "Send the new list, comma-separated (e.g. <code>BTC, ETH, SOL</code>). "
    "Send /cancel to abort."
  )


@router.message(AdminCryptoAllowedSymbol.waiting_for_symbols, Command("cancel"))
async def cancel_admin_crypto_symbols(message: Message, state: FSMContext) -> None:
  await state.clear()
  await message.answer("Cancelled.")


@router.message(
  AdminCryptoAllowedSymbol.waiting_for_symbols, F.text & ~F.text.startswith("/")
)
async def receive_admin_crypto_symbols(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  raw = (message.text or "").strip()
  symbols = [s.strip() for s in raw.split(",") if s.strip()]
  if not symbols:
    await message.answer(
      f"{emojis.WARNING} Send at least one symbol, comma-separated. "
      "Send /cancel to abort."
    )
    return

  result = await broker_admin.set_crypto_allowed_symbol(symbols)
  await state.clear()
  if result is None:
    await message.answer(
      f"{emojis.CROSS} Failed to update allowed symbols. Run /admin_crypto_symbols to retry."
    )
    return
  value = html.escape(str(result.get("value") or ""))
  await message.answer(
    f"{emojis.CHECK} <b>Crypto allowed symbols updated</b>\n"
    f"New value: <code>{value}</code>"
  )


@router.message(AdminCryptoAllowedSymbol.waiting_for_symbols, ~F.text)
async def prompt_admin_crypto_symbols_text(message: Message) -> None:
  await message.answer(
    f"{emojis.WARNING} Please send the symbols as text, comma-separated."
  )


# ── /admin_crypto_leverage ──────────────────────────────────────────
# Show the current CRYPTO_MAX_LEVERAGE_KEY value and prompt for a new positive
# integer. The bot validates locally so an obvious typo doesn't need a broker
# round-trip; the broker's own gt=0 check remains the source of truth.


@router.message(Command("admin_crypto_leverage", "crypto_leverage"))
async def cmd_admin_crypto_leverage(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  await state.clear()
  current = await broker_admin.get_crypto_max_leverage()
  if current is None:
    await message.answer(f"{emojis.WARNING} Failed to fetch current leverage.")
    return
  await state.set_state(AdminCryptoMaxLeverage.waiting_for_leverage)
  value = str(current.get("value") or "")
  shown = html.escape(value) if value else "<i>(unset)</i>"
  await message.answer(
    f"{emojis.GEAR} <b>Crypto max leverage</b>\n\n"
    f"Current: <code>{shown}</code>\n\n"
    "Send the new default leverage as a positive integer (e.g. <code>20</code>). "
    "Send /cancel to abort."
  )


@router.message(AdminCryptoMaxLeverage.waiting_for_leverage, Command("cancel"))
async def cancel_admin_crypto_leverage(message: Message, state: FSMContext) -> None:
  await state.clear()
  await message.answer("Cancelled.")


@router.message(
  AdminCryptoMaxLeverage.waiting_for_leverage, F.text & ~F.text.startswith("/")
)
async def receive_admin_crypto_leverage(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  raw = (message.text or "").strip()
  try:
    leverage = int(raw)
  except ValueError:
    await message.answer(
      f"{emojis.WARNING} Please send an integer (e.g. <code>20</code>). "
      "Send /cancel to abort."
    )
    return
  if leverage <= 0:
    await message.answer(
      f"{emojis.WARNING} Leverage must be a positive integer. Send /cancel to abort."
    )
    return

  result = await broker_admin.set_crypto_max_leverage(leverage)
  await state.clear()
  if result is None:
    await message.answer(
      f"{emojis.CROSS} Failed to update leverage. Run /admin_crypto_leverage to retry."
    )
    return
  value = html.escape(str(result.get("value") or ""))
  await message.answer(
    f"{emojis.CHECK} <b>Crypto max leverage updated</b>\n"
    f"New value: <code>{value}</code>"
  )


@router.message(AdminCryptoMaxLeverage.waiting_for_leverage, ~F.text)
async def prompt_admin_crypto_leverage_text(message: Message) -> None:
  await message.answer(
    f"{emojis.WARNING} Please send the leverage as a numeric text value."
  )


# ── /admin_max_orders ───────────────────────────────────────────────
# Show the broker-wide max_open_orders default and prompt for a new one. This is
# the value an account *inherits*: a user who set their own cap with /maxorders
# keeps it, so the confirmation says so rather than implying a system-wide
# change. 0 is valid here — it disables the cap for every inheriting account.


@router.message(Command("admin_max_orders", "max_orders"))
async def cmd_admin_max_orders(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  await state.clear()
  current = await broker_admin.get_max_open_orders()
  if current is None:
    await message.answer(f"{emojis.WARNING} Failed to fetch the current default.")
    return
  await state.set_state(AdminMaxOpenOrders.waiting_for_value)
  value = html.escape(str(current.get("value") or ""))
  await message.answer(
    f"{emojis.GEAR} <b>Default max open positions</b>\n\n"
    f"Current: <code>{value}</code>\n\n"
    "Every account that has not set its own limit with /maxorders inherits "
    "this one; the ones that did keep theirs.\n\n"
    "Send the new default as a whole number (<code>0</code> = no limit). "
    "Send /cancel to abort."
  )


@router.message(AdminMaxOpenOrders.waiting_for_value, Command("cancel"))
async def cancel_admin_max_orders(message: Message, state: FSMContext) -> None:
  await state.clear()
  await message.answer("Cancelled.")


@router.message(AdminMaxOpenOrders.waiting_for_value, F.text & ~F.text.startswith("/"))
async def receive_admin_max_orders(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  raw = (message.text or "").strip()
  try:
    max_open_orders = int(raw)
  except ValueError:
    await message.answer(
      f"{emojis.WARNING} Please send a whole number (e.g. <code>5</code>, or "
      "<code>0</code> for no limit). Send /cancel to abort."
    )
    return
  if max_open_orders < 0:
    await message.answer(
      f"{emojis.WARNING} The default cannot be negative. Send <code>0</code> to "
      "disable the cap. Send /cancel to abort."
    )
    return

  result = await broker_admin.set_max_open_orders(max_open_orders)
  await state.clear()
  if result is None:
    await message.answer(
      f"{emojis.CROSS} Failed to update the default. Run /admin_max_orders to retry."
    )
    return
  value = html.escape(str(result.get("value") or ""))
  await message.answer(
    f"{emojis.CHECK} <b>Default max open positions updated</b>\n"
    f"New value: <code>{value}</code>\n\n"
    "<i>Pushed to every connected worker; accounts with their own limit are "
    "unaffected.</i>"
  )


@router.message(AdminMaxOpenOrders.waiting_for_value, ~F.text)
async def prompt_admin_max_orders_text(message: Message) -> None:
  await message.answer(
    f"{emojis.WARNING} Please send the default as a numeric text value."
  )


# ── /admin_public_chats ─────────────────────────────────────────────
# Show the chats the PUBLIC signal broadcast is delivered to and prompt for a
# new comma-separated list. The private audience stays an env var (a deployment
# concern); the public one is edited here because it changes with the audience,
# not with the deployment. Sending "-" clears it, which turns the public
# broadcast off.


@router.message(Command("admin_public_chats", "public_chats"))
async def cmd_admin_public_chats(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  await state.clear()
  current = await broker_admin.get_public_broadcast_chat_ids()
  if current is None:
    await message.answer(f"{emojis.WARNING} Failed to fetch current chats.")
    return
  await state.set_state(AdminPublicBroadcastChats.waiting_for_chat_ids)
  value = str(current.get("value") or "")
  shown = html.escape(value) if value else "<i>(none — public broadcast off)</i>"
  await message.answer(
    f"{emojis.GEAR} <b>Public broadcast chats</b>\n\n"
    f"Current: <code>{shown}</code>\n\n"
    "Send the new list, comma-separated (e.g. "
    "<code>-1001234567890, @my_channel</code>).\n"
    "Send <code>-</code> to turn the public broadcast off, or /cancel to abort."
  )


@router.message(AdminPublicBroadcastChats.waiting_for_chat_ids, Command("cancel"))
async def cancel_admin_public_chats(message: Message, state: FSMContext) -> None:
  await state.clear()
  await message.answer("Cancelled.")


@router.message(
  AdminPublicBroadcastChats.waiting_for_chat_ids, F.text & ~F.text.startswith("/")
)
async def receive_admin_public_chats(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  raw = (message.text or "").strip()
  # "-" is the explicit "no public chats" answer; the broker drops it as a
  # placeholder either way, so an empty list is what gets sent.
  chat_ids = [] if raw == "-" else [c.strip() for c in raw.split(",") if c.strip()]

  result = await broker_admin.set_public_broadcast_chat_ids(chat_ids)
  await state.clear()
  if result is None:
    await message.answer(
      f"{emojis.CROSS} Failed to update public chats. Run /admin_public_chats to retry."
    )
    return
  value = str(result.get("value") or "")
  shown = html.escape(value) if value else "<i>(none — public broadcast off)</i>"
  await message.answer(
    f"{emojis.CHECK} <b>Public broadcast chats updated</b>\n"
    f"New value: <code>{shown}</code>"
  )


@router.message(AdminPublicBroadcastChats.waiting_for_chat_ids, ~F.text)
async def prompt_admin_public_chats_text(message: Message) -> None:
  await message.answer(
    f"{emojis.WARNING} Please send the chat ids as text, comma-separated."
  )


# ── /admin_broadcast_reply_chats ────────────────────────────────────
# Which chats may read the broadcast back by mentioning the bot
# (``@bot signal <id>`` / ``@bot signals [SYMBOL]``). This list is the whole
# authorisation of that feature — it is deliberately not derived from the chats
# the broker broadcasts to, because being broadcast to is not permission to
# interrogate. Sending "-" clears it, which turns the lookups off.
#
# An entry may also map one chat to another (``<reply_chat>=<broadcast_chat>``),
# which is what a channel needs: nobody can post in a channel, so a reader's
# mention arrives in its linked discussion group instead, under a different id.


@router.message(Command("admin_broadcast_reply_chats", "broadcast_reply_chats"))
async def cmd_admin_broadcast_reply_chats(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  await state.clear()
  current = await broker_admin.get_broadcast_reply_chat_ids()
  if current is None:
    await message.answer(f"{emojis.WARNING} Failed to fetch current chats.")
    return
  await state.set_state(AdminBroadcastReplyChats.waiting_for_chat_ids)
  value = str(current.get("value") or "")
  shown = html.escape(value) if value else "<i>(none — replies off)</i>"
  await message.answer(
    f"{emojis.GEAR} <b>Chats allowed to query signals</b>\n\n"
    f"Current: <code>{shown}</code>\n\n"
    "Send the new list, comma-separated. A bare id means the chat asks about "
    "its own broadcast:\n"
    "<code>-1001234567890</code>\n\n"
    "For a channel, map its discussion group to it — people cannot post in a "
    "channel, so the mention arrives in the group:\n"
    "<code>-1002222222222=-1001111111111</code>\n\n"
    "Send <code>-</code> to turn the lookups off, or /cancel to abort."
  )


@router.message(AdminBroadcastReplyChats.waiting_for_chat_ids, Command("cancel"))
async def cancel_admin_broadcast_reply_chats(
  message: Message, state: FSMContext
) -> None:
  await state.clear()
  await message.answer("Cancelled.")


@router.message(
  AdminBroadcastReplyChats.waiting_for_chat_ids, F.text & ~F.text.startswith("/")
)
async def receive_admin_broadcast_reply_chats(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  raw = (message.text or "").strip()
  chat_ids = [] if raw == "-" else [c.strip() for c in raw.split(",") if c.strip()]

  result = await broker_admin.set_broadcast_reply_chat_ids(chat_ids)
  await state.clear()
  if result is None:
    await message.answer(
      f"{emojis.CROSS} Failed to update the list. Run "
      "/admin_broadcast_reply_chats to retry."
    )
    return
  value = str(result.get("value") or "")
  shown = html.escape(value) if value else "<i>(none — replies off)</i>"
  await message.answer(
    f"{emojis.CHECK} <b>Query-allowed chats updated</b>\n"
    f"New value: <code>{shown}</code>"
  )


@router.message(AdminBroadcastReplyChats.waiting_for_chat_ids, ~F.text)
async def prompt_admin_broadcast_reply_chats_text(message: Message) -> None:
  await message.answer(
    f"{emojis.WARNING} Please send the chat ids as text, comma-separated."
  )


# ── /admin_broadcast_reply_mutes ────────────────────────────────────
# Who is currently barred from the reader lookups, and the way back.
#
# The escalation tops out at a day, which is a long time to be wrong about
# somebody: a reader who tripped the allowance pasting a list of ids, or who was
# caught by a burst that was not theirs, cannot undo it from their side. This is
# the only route back, and it is deliberately the operator's to take rather than
# anything automatic — lifting also forgives the strikes, so the next slip
# starts from a minute again instead of a day.


async def _show_broadcast_reply_mutes(
  message: Message, broker_admin: BrokerClientAdmin, offset: int = 0
) -> None:
  payload = await broker_admin.get_broadcast_reply_mutes()
  if payload is None:
    await message.answer(f"{emojis.CROSS} Couldn't reach the broker.")
    return
  tz_offset = offset_hours_from_payload(await broker_admin.get_notification_timezone())
  page = paged_lists.BROADCAST_REPLY_MUTES.page(payload.get("mutes") or [], offset)
  await message.answer(
    messages.AdminMessages.format_broadcast_reply_mutes(page, tz_offset),
    reply_markup=inline.broadcast_reply_mutes_keyboard(page),
  )


@router.message(Command("admin_broadcast_reply_mutes", "broadcast_reply_mutes"))
async def cmd_admin_broadcast_reply_mutes(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  await state.clear()
  await _show_broadcast_reply_mutes(message, broker_admin)


@router.callback_query(F.data.startswith("abrmlift:"))
async def cb_lift_broadcast_reply_mute(
  call: CallbackQuery, broker_admin: BrokerClientAdmin
) -> None:
  """Lift one mute and redraw the listing in place."""
  parts = (call.data or "").split(":")
  if len(parts) != 3 or call.message is None:
    await call.answer()
    return
  broadcast_chat_id = parts[1]
  try:
    telegram_user_id = int(parts[2])
  except ValueError:
    await call.answer()
    return

  payload = await broker_admin.lift_broadcast_reply_mute(
    broadcast_chat_id, telegram_user_id
  )
  if payload is None:
    # Either the broker is unreachable or that reader has no record — both are
    # "nothing changed", and the operator is looking at a list that may now be
    # stale either way.
    await call.answer("Could not lift that mute.", show_alert=True)
    return

  tz_offset = offset_hours_from_payload(await broker_admin.get_notification_timezone())
  page = paged_lists.BROADCAST_REPLY_MUTES.page(payload.get("mutes") or [])
  await safe_edit_text(
    call.message,
    messages.AdminMessages.format_broadcast_reply_mutes(page, tz_offset),
    inline.broadcast_reply_mutes_keyboard(page),
  )
  await call.answer("Mute lifted.")


@router.callback_query(F.data.startswith("abrm:"))
async def cb_broadcast_reply_mutes_page(
  call: CallbackQuery, broker_admin: BrokerClientAdmin
) -> None:
  paged = paged_lists.BROADCAST_REPLY_MUTES
  parsed = paged.parse(call.data)
  if parsed is None or call.message is None:
    await call.answer()
    return
  _args, offset = parsed
  payload = await broker_admin.get_broadcast_reply_mutes()
  if payload is None:
    await call.answer("Could not load the mutes.", show_alert=True)
    return
  tz_offset = offset_hours_from_payload(await broker_admin.get_notification_timezone())
  page = paged.page(payload.get("mutes") or [], offset)
  await safe_edit_text(
    call.message,
    messages.AdminMessages.format_broadcast_reply_mutes(page, tz_offset),
    inline.broadcast_reply_mutes_keyboard(page),
  )
  await call.answer()


# ── /admin_private_reply_notify, /admin_public_reply_notify ─────────
# Each audience's broadcast message is edited in place, and an edit never
# notifies Telegram users on its own — a two-line reply under the message is
# what actually does (see broker/services/broadcast_service.py's module
# docstring). These commands enable/disable that reply per audience; the
# broadcast message itself keeps being edited either way. Default is enabled.


def _parse_enable_disable(raw: str) -> Optional[bool]:
  value = raw.strip().lower()
  if value == "enable":
    return True
  if value == "disable":
    return False
  return None


async def _handle_reply_notify_command(
  message: Message,
  command: CommandObject,
  *,
  label: str,
  command_name: str,
  get: Callable[[], Awaitable[Optional[dict]]],
  setter: Callable[[bool], Awaitable[Optional[dict]]],
) -> None:
  arg = (command.args or "").strip()
  if not arg:
    current = await get()
    state = str(current.get("state")) if current else "UNKNOWN"
    await message.answer(
      f"{emojis.GEAR} <b>{label} reply notify</b>\n\n"
      f"Current: <b>{state}</b>\n\n"
      f"Usage: <code>/{command_name} enable</code> or "
      f"<code>/{command_name} disable</code>"
    )
    return

  parsed = _parse_enable_disable(arg)
  if parsed is None:
    await message.answer(
      f"{emojis.WARNING} Send <code>enable</code> or <code>disable</code>."
    )
    return

  result = await setter(parsed)
  if result is None:
    await message.answer(
      f"{emojis.CROSS} Failed to update {label.lower()} reply notify. "
      f"Run /{command_name} to retry."
    )
    return
  state = str(result.get("state"))
  await message.answer(f"{emojis.CHECK} <b>{label} reply notify</b>: <b>{state}</b>")


@router.message(Command("admin_private_reply_notify", "private_reply_notify"))
async def cmd_private_reply_notify(
  message: Message, command: CommandObject, broker_admin: BrokerClientAdmin
) -> None:
  await _handle_reply_notify_command(
    message,
    command,
    label="Private broadcast",
    command_name="admin_private_reply_notify",
    get=broker_admin.get_private_reply_notify,
    setter=broker_admin.set_private_reply_notify,
  )


@router.message(Command("admin_public_reply_notify", "public_reply_notify"))
async def cmd_public_reply_notify(
  message: Message, command: CommandObject, broker_admin: BrokerClientAdmin
) -> None:
  await _handle_reply_notify_command(
    message,
    command,
    label="Public broadcast",
    command_name="admin_public_reply_notify",
    get=broker_admin.get_public_reply_notify,
    setter=broker_admin.set_public_reply_notify,
  )


# ── /admin_closed_expiry, /admin_closed_ttl ─────────────────────────
# A trade that closes has its broadcast message cut down to three lines and, once
# its time to live has passed, edited down to a single line by a nightly job
# (see broker/services/broadcast_expiry_job.py). One command switches that on or
# off (default on), the other sets the time to live in seconds (3 days by
# default). Both take their value as the command argument and show the current
# one without it.

#: The broker's own bounds (``broker/constants.py``), repeated here so a typo is
#: answered with the range instead of a generic "failed to update".
MIN_CLOSED_TTL_SECONDS = 60
MAX_CLOSED_TTL_SECONDS = 10 * 365 * 86400


def _format_duration(seconds: int) -> str:
  """``259200`` → ``3d``; ``90061`` → ``1d 1h 1m 1s``."""
  parts: list[str] = []
  remaining = seconds
  for unit, size in (("d", 86400), ("h", 3600), ("m", 60), ("s", 1)):
    count, remaining = divmod(remaining, size)
    if count:
      parts.append(f"{count}{unit}")
  return " ".join(parts) or "0s"


@router.message(Command("admin_closed_expiry", "closed_expiry"))
async def cmd_closed_expiry(
  message: Message, command: CommandObject, broker_admin: BrokerClientAdmin
) -> None:
  arg = (command.args or "").strip()
  if not arg:
    current = await broker_admin.get_closed_message_expiry()
    state = str(current.get("state")) if current else "UNKNOWN"
    await message.answer(
      f"{emojis.GEAR} <b>Collapse closed broadcast messages</b>\n\n"
      f"Current: <b>{state}</b>\n\n"
      "While enabled, a closed trade's message is shortened and then cut down "
      "to a single line after the time set with /admin_closed_ttl.\n\n"
      "Usage: <code>/admin_closed_expiry enable</code> or "
      "<code>/admin_closed_expiry disable</code>"
    )
    return

  parsed = _parse_enable_disable(arg)
  if parsed is None:
    await message.answer(
      f"{emojis.WARNING} Send <code>enable</code> or <code>disable</code>."
    )
    return

  result = await broker_admin.set_closed_message_expiry(parsed)
  if result is None:
    await message.answer(
      f"{emojis.CROSS} Failed to update the setting. Run /admin_closed_expiry to retry."
    )
    return
  state = str(result.get("state"))
  await message.answer(
    f"{emojis.CHECK} <b>Collapse closed broadcast messages</b>: <b>{state}</b>"
  )


@router.message(Command("admin_closed_ttl", "closed_ttl"))
async def cmd_closed_ttl(
  message: Message, command: CommandObject, broker_admin: BrokerClientAdmin
) -> None:
  arg = (command.args or "").strip()
  if not arg:
    current = await broker_admin.get_closed_message_ttl()
    value = str(current.get("value", "")) if current else ""
    shown = (
      f"{value}s ({_format_duration(int(value))})" if value.isdecimal() else "UNKNOWN"
    )
    await message.answer(
      f"{emojis.GEAR} <b>Closed broadcast message lifetime</b>\n\n"
      f"Current: <b>{shown}</b>\n\n"
      "The message is cut down to a single line at the first midnight after "
      "this time has passed since the trade closed.\n\n"
      "Usage: <code>/admin_closed_ttl &lt;seconds&gt;</code>, "
      "e.g. <code>/admin_closed_ttl 259200</code> for 3 days."
    )
    return

  seconds = int(arg) if arg.isascii() and arg.isdecimal() else None
  if seconds is None or not (
    MIN_CLOSED_TTL_SECONDS <= seconds <= MAX_CLOSED_TTL_SECONDS
  ):
    await message.answer(
      f"{emojis.WARNING} Send a whole number of seconds between "
      f"<code>{MIN_CLOSED_TTL_SECONDS}</code> and "
      f"<code>{MAX_CLOSED_TTL_SECONDS}</code>."
    )
    return

  result = await broker_admin.set_closed_message_ttl(seconds)
  if result is None:
    await message.answer(
      f"{emojis.CROSS} Failed to update the lifetime. Run /admin_closed_ttl to retry."
    )
    return
  await message.answer(
    f"{emojis.CHECK} <b>Closed broadcast message lifetime</b>: "
    f"<b>{seconds}s ({_format_duration(seconds)})</b>\n"
    "Applies to trades that close from now on."
  )


# ── /admin_clean_signals ────────────────────────────────────────────
# Cuts the signal messages still in the broadcast chats down to one line, for
# running trades, closed trades or both. The broker does the editing in the
# background (see broker/services/broadcast_clean_service.py); the bot picks the
# scope, asks for a confirmation that says how much goes, and shows how far the
# run has come.
#
# The picked scope lives in FSM data together with the id of the message asking
# for the confirmation, and is spent by the first answer: a Confirm button left
# behind in an older message collapses nothing.
#
# Two more things ride along with it, because the confirmation names a number of
# messages and a collapsed body cannot be restored: when it was asked, so a stale
# screen is asked again rather than acted on, and the broker's own
# ``counted_at``, which bounds the run to the trades counted into that number.

#: How long a confirmation screen stays answerable.
CLEAN_CONFIRM_TTL_SECONDS = 300.0

_CLEAN_PENDING_CLEARED = {
  "aclean_scope": None,
  "aclean_message_id": None,
  "aclean_counted_at": None,
  "aclean_asked_at": None,
}


@router.message(Command("admin_clean_signals", "clean_signals"))
async def cmd_clean_signals(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  await state.update_data(**_CLEAN_PENDING_CLEARED)
  overview = await broker_admin.get_broadcast_messages()
  if overview is None:
    await message.answer(
      f"{emojis.CROSS} Couldn't count the signal messages. Try again in a moment."
    )
    return

  run = overview.get("run")
  if run and run.get("state") == "RUNNING":
    await message.answer(
      messages.AdminMessages.format_clean_run(run),
      reply_markup=inline.clean_refresh_keyboard(),
    )
    return

  await message.answer(
    messages.AdminMessages.format_clean_overview(overview),
    reply_markup=inline.clean_scope_keyboard(),
  )


@router.callback_query(F.data.startswith("aclean:pick:"))
async def cb_clean_pick(
  call: CallbackQuery, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  scope = call.data.split(":", 2)[2]
  if scope not in inline.CLEAN_SCOPES:
    await call.answer()
    return

  # Counted again: the numbers in the confirmation are what is agreed to.
  overview = await broker_admin.get_broadcast_messages()
  if overview is None:
    await call.answer(
      f"{emojis.CROSS} Couldn't reach the broker. Try again.", show_alert=True
    )
    return
  counts = (overview.get("scopes") or {}).get(scope) or {}
  if not counts.get("messages"):
    await call.answer(f"Nothing to collapse for {scope}.", show_alert=True)
    return

  await state.update_data(
    aclean_scope=scope,
    aclean_message_id=call.message.message_id,
    aclean_counted_at=overview.get("counted_at"),
    aclean_asked_at=time.monotonic(),
  )
  await safe_edit_text(
    call.message,
    messages.AdminMessages.format_clean_confirm(
      scope, counts, overview.get("trades_per_run", 0)
    ),
    inline.confirm_keyboard("aclean"),
  )
  await call.answer()


@router.callback_query(F.data.in_({"aclean:confirm", "aclean:cancel"}))
async def cb_clean(
  call: CallbackQuery, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  decision = call.data.split(":", 1)[1]
  data = await state.get_data()
  scope = data.get("aclean_scope")
  asked_in = data.get("aclean_message_id")
  asked_at = data.get("aclean_asked_at")

  if decision != "confirm":
    await state.update_data(**_CLEAN_PENDING_CLEARED)
    await safe_edit_text(call.message, "Cancelled.")
    await call.answer()
    return

  if scope is None or asked_in != call.message.message_id:
    await call.answer(
      f"{emojis.WARNING} Expired — run /admin_clean_signals again.", show_alert=True
    )
    return

  if asked_at is None or time.monotonic() - asked_at > CLEAN_CONFIRM_TTL_SECONDS:
    # The count on screen is old news, and so is what the operator agreed to.
    await state.update_data(**_CLEAN_PENDING_CLEARED)
    await safe_edit_text(
      call.message,
      f"{emojis.WARNING} These numbers are out of date — nothing was collapsed. "
      "Run /admin_clean_signals again.",
    )
    await call.answer()
    return

  # Spent before the request, so a double tap cannot send it twice.
  await state.update_data(**_CLEAN_PENDING_CLEARED)
  started = await broker_admin.start_broadcast_clean(
    scope, data.get("aclean_counted_at")
  )
  if started.run is not None:
    await safe_edit_text(
      call.message,
      messages.AdminMessages.format_clean_run(started.run),
      inline.clean_refresh_keyboard(),
    )
  elif started.unsure:
    # It may be editing right now: never say nothing happened.
    await safe_edit_text(
      call.message,
      f"{emojis.WARNING} Couldn't tell whether the clean started — "
      f"{html.escape(str(started.reason))}. Refresh before running it again.",
      inline.clean_refresh_keyboard(),
    )
  else:
    await safe_edit_text(
      call.message, f"{emojis.CROSS} Not started: {html.escape(str(started.reason))}"
    )
  await call.answer()


@router.callback_query(F.data == "aclean:status")
async def cb_clean_status(call: CallbackQuery, broker_admin: BrokerClientAdmin) -> None:
  overview = await broker_admin.get_broadcast_messages()
  if overview is None:
    await call.answer(
      f"{emojis.CROSS} Couldn't reach the broker. Try again.", show_alert=True
    )
    return

  run = overview.get("run")
  if not run:
    await safe_edit_text(
      call.message,
      f"{emojis.WARNING} The broker restarted and no longer has this run. "
      "Run /admin_clean_signals to see what is left.",
    )
  else:
    await safe_edit_text(
      call.message,
      messages.AdminMessages.format_clean_run(run),
      inline.clean_refresh_keyboard() if run.get("state") == "RUNNING" else None,
    )
  await call.answer()


# ── /admin_signal ───────────────────────────────────────────────────
# Shows one trade back by the signal id its message carries, with every chat it
# was broadcast to and a link straight into each. What it is for: the public
# channel keeps nothing but ``[CLOSED]Signal: <id>`` once a trade has been
# collapsed, and that id is the way back to the private copy, which still shows
# the whole trade.
#
# The id is taken from the command argument or asked for; either way it is read
# leniently (``app/utils/signal_id.py``), because the line it comes from is
# copied whole more often than it is retyped.


async def _show_admin_signal(
  message: Message, broker_admin: BrokerClientAdmin, raw: str
) -> bool:
  """Answer with the trade, or say why there is none. True once it is shown."""
  signal_uxid = parse_signal_id(raw)
  if signal_uxid is None:
    await message.answer(
      f"{emojis.WARNING} That is not a signal id. Send the 16-character id, or "
      "the whole <code>Signal: &lt;id&gt;</code> line it comes from."
    )
    return False

  answered, trade = await broker_admin.find_broadcast_signal(signal_uxid)
  if not answered:
    await message.answer(
      f"{emojis.CROSS} Couldn't reach the broker. Try again in a moment."
    )
    return False
  if trade is None:
    await message.answer(messages.UserMessages.format_signal_not_found(signal_uxid))
    return False

  page = paged_lists.SIGNAL_CHATS.page(trade.get("chats") or [])
  *details, listing = messages.AdminMessages.format_broadcast_signal(trade, page)
  for part in details:
    await message.answer(part)
  await message.answer(
    listing,
    reply_markup=inline.signal_links_keyboard(page, signal_uxid),
    link_preview_options=LinkPreviewOptions(is_disabled=True),
  )
  return True


# The router checks who asked. The chat filter also limits who sees the
# private body and the links, including replies to a prompt and page turns.
@router.message(F.chat.type == ChatType.PRIVATE, Command("admin_signal", "find_signal"))
async def cmd_admin_signal(
  message: Message,
  command: CommandObject,
  state: FSMContext,
  broker_admin: BrokerClientAdmin,
) -> None:
  await state.clear()
  arg = (command.args or "").strip()
  if arg:
    await _show_admin_signal(message, broker_admin, arg)
    return
  await state.set_state(AdminFindSignal.waiting_for_id)
  await message.answer(messages.UserMessages.SIGNAL_USAGE)


@router.message(
  F.chat.type == ChatType.PRIVATE, AdminFindSignal.waiting_for_id, Command("cancel")
)
async def cancel_admin_signal(message: Message, state: FSMContext) -> None:
  await state.clear()
  await message.answer("Cancelled.")


@router.message(
  F.chat.type == ChatType.PRIVATE,
  AdminFindSignal.waiting_for_id,
  F.text & ~F.text.startswith("/"),
)
async def receive_admin_signal(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  # Stay in the state while the id does not resolve, so a mistyped one can be
  # corrected without running the command again.
  if await _show_admin_signal(message, broker_admin, message.text or ""):
    await state.clear()


@router.message(
  F.chat.type == ChatType.PRIVATE, AdminFindSignal.waiting_for_id, ~F.text
)
async def prompt_admin_signal_text(message: Message) -> None:
  await message.answer(f"{emojis.WARNING} Please send the signal id as text.")


@router.callback_query(
  F.message.chat.type == ChatType.PRIVATE, F.data.startswith("asig:")
)
async def cb_signal_chats_page(
  call: CallbackQuery, broker_admin: BrokerClientAdmin
) -> None:
  paged = paged_lists.SIGNAL_CHATS
  parsed = paged.parse(call.data)
  if parsed is None:
    await call.answer()
    return
  args, offset = parsed
  if len(args) != 1 or parse_signal_id(args[0]) != args[0]:
    await call.answer()
    return
  signal_uxid = args[0]
  answered, trade = await broker_admin.find_broadcast_signal(signal_uxid)
  if not answered or trade is None:
    await call.answer("Could not load the signal.", show_alert=True)
    return
  page = paged.page(trade.get("chats") or [], offset)
  await safe_edit_text(
    call.message,
    messages.AdminMessages.format_signal_chats(signal_uxid, page),
    inline.signal_links_keyboard(page, signal_uxid),
    disable_link_preview=True,
  )
  await call.answer()
