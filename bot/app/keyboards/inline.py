"""
app/keyboards/inline.py — Inline keyboard builders.

Callback data convention: ``"<action>:<arg>"`` (e.g. ``"flat:confirm"``,
``"trades:10"``). Kept well under Telegram's 64-byte callback-data limit.
"""

from __future__ import annotations

from typing import Any, Optional

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from app import emojis, paged_lists
from app.constants import (
  CB_TRADE_DETAIL,
  CB_TRADE_EXIT,
  CB_TRADE_EXIT_CANCEL,
  CB_TRADE_EXIT_CONFIRM,
  CB_TRADE_SUMMARY,
  GATEWAYS_BY_MARKET,
  MARKETS,
)
from app.presenters.messages import AdminMessages
from app.utils.pagination import Page


def confirm_keyboard(action: str) -> InlineKeyboardMarkup:
  """Confirm/Cancel pair for a destructive action (flat / prevent / unlink)."""
  return InlineKeyboardMarkup(
    inline_keyboard=[
      [
        InlineKeyboardButton(
          text=f"{emojis.CHECK} Confirm", callback_data=f"{action}:confirm"
        ),
        InlineKeyboardButton(
          text=f"{emojis.CANCEL} Cancel", callback_data=f"{action}:cancel"
        ),
      ]
    ]
  )


#: Levels of ``/risk``, mirrored from the broker's ``RISK_LEVELS`` for display;
#: the broker validates. ``0`` is the default.
RISK_LEVELS = (1, 2, 3, 4, 5)
CB_RISK = "risk"


def risk_level_keyboard(current: int, account_uuid: str) -> InlineKeyboardMarkup:
  """One button per level, the current one ticked.

  Every button carries the row id of the account it was shown for: a tap may come
  long after a ``/switch``, and the broker only knows the active account."""

  def _button(level: int, label: str) -> InlineKeyboardButton:
    tick = f"{emojis.CHECK} " if level == current else ""
    return InlineKeyboardButton(
      text=f"{tick}{label}", callback_data=f"{CB_RISK}:{level}:{account_uuid}"
    )

  return InlineKeyboardMarkup(
    inline_keyboard=[
      [_button(level, str(level)) for level in RISK_LEVELS],
      [_button(0, "Default (each book's own risk)")],
    ]
  )


CB_PROP_RESET = "prst"


def prop_reset_keyboard(account_uuid: str) -> InlineKeyboardMarkup:
  """Confirm/Cancel for deleting the prop statistics of one account.

  Confirm carries the row id of the account it was shown for, like the buttons
  of ``/risk``: this cannot be undone, and a tap may come after a ``/switch``."""
  return InlineKeyboardMarkup(
    inline_keyboard=[
      [
        InlineKeyboardButton(
          text=f"{emojis.CHECK} Confirm",
          callback_data=f"{CB_PROP_RESET}:confirm:{account_uuid}",
        ),
        InlineKeyboardButton(
          text=f"{emojis.CANCEL} Cancel", callback_data=f"{CB_PROP_RESET}:cancel"
        ),
      ]
    ]
  )


#: The scopes of ``/admin_clean_signals``, as the broker names them, safest
#: first. There is none for the running trades alone — see
#: ``BroadcastCleanScopeEnum`` on the broker side.
CLEAN_SCOPES = {"CLOSED": "Only CLOSED", "ALL": "All"}


def clean_scope_keyboard() -> InlineKeyboardMarkup:
  """One button per scope → callback ``aclean:pick:{scope}``, and Cancel."""
  rows = [
    [InlineKeyboardButton(text=label, callback_data=f"aclean:pick:{scope}")]
    for scope, label in CLEAN_SCOPES.items()
  ]
  rows.append(
    [
      InlineKeyboardButton(
        text=f"{emojis.CANCEL} Cancel", callback_data="aclean:cancel"
      )
    ]
  )
  return InlineKeyboardMarkup(inline_keyboard=rows)


def clean_refresh_keyboard() -> InlineKeyboardMarkup:
  """The button under a clean run's progress → callback ``aclean:status``."""
  return InlineKeyboardMarkup(
    inline_keyboard=[
      [
        InlineKeyboardButton(
          text=f"{emojis.REFRESH} Refresh", callback_data="aclean:status"
        )
      ]
    ]
  )


def signal_links_keyboard(
  page: Page[dict[str, Any]],
  signal_uxid: str,
) -> Optional[InlineKeyboardMarkup]:
  """One URL button per chat copy of a trade that Telegram will open.

  A tap lands on the message itself, which is what ``/admin_signal`` is for:
  the public channel keeps one line, and the private copy still shows the
  trade. Chats with no link (a conversation with the bot) get no button, and a
  page with no links can still have navigation buttons.
  """
  rows = [
    [
      InlineKeyboardButton(
        text=f"{emojis.LINK} {str(chat.get('audience', '')).title()} message {index}",
        url=str(chat["link"]),
      )
    ]
    for index, chat in enumerate(page.items, page.offset + 1)
    if chat.get("link")
  ]
  nav = paged_lists.SIGNAL_CHATS.nav_row(page, signal_uxid)
  if nav:
    rows.append(nav)
  return InlineKeyboardMarkup(inline_keyboard=rows) if rows else None


def linked_accounts_picker(page: Page) -> Optional[InlineKeyboardMarkup]:
  """One button per account linked to the caller → callback ``swacc:{id}``
  (the account's row id — a UUID, well under the 64-byte callback-data limit,
  so unlike ``aflat_candidates_picker`` no FSM-index indirection is needed).
  The active account is marked with a star.

  *page* is the same page the table above is rendered from, so the two move
  together."""
  return paged_lists.SWITCH_ACCOUNTS.keyboard(
    page,
    button=lambda a, _: InlineKeyboardButton(
      text=f"{emojis.STAR + ' ' if a.get('is_active') else ''}"
      f"{a.get('market')}-{a.get('gateway') or '?'}-{a.get('account_id')}",
      callback_data=f"swacc:{a.get('id')}",
    ),
  )


# ── Live trade card ─────────────────────────────────────────────────
# The broker builds the same two keyboards as raw Bot API dicts when it posts
# and refreshes a card (``broker/helpers/trade_card.py``); these rebuild them
# with aiogram types when the bot re-renders the card after a button tap.


def trade_card(
  trade_id: str, *, detailed: bool, closed: bool
) -> Optional[InlineKeyboardMarkup]:
  """Detail/Summary + Exit for a live card, or None once the trade is over.

  Returning None is what strips the buttons: aiogram sends no ``reply_markup``,
  and the Bot API drops a message's keyboard when the field is absent."""
  if closed:
    return None
  toggle = (
    InlineKeyboardButton(
      text=f"{emojis.COLLAPSE} Summary", callback_data=f"{CB_TRADE_SUMMARY}:{trade_id}"
    )
    if detailed
    else InlineKeyboardButton(
      text=f"{emojis.DETAIL} Detail", callback_data=f"{CB_TRADE_DETAIL}:{trade_id}"
    )
  )
  return InlineKeyboardMarkup(
    inline_keyboard=[
      [
        toggle,
        InlineKeyboardButton(
          text=f"{emojis.CYCLE_CLOSED} Close",
          callback_data=f"{CB_TRADE_EXIT}:{trade_id}",
        ),
      ]
    ]
  )


def trade_exit_confirm(trade_id: str) -> InlineKeyboardMarkup:
  """Confirm/Cancel pair shown in place of a card's buttons before closing."""
  return InlineKeyboardMarkup(
    inline_keyboard=[
      [
        InlineKeyboardButton(
          text=f"{emojis.CHECK} Close it",
          callback_data=f"{CB_TRADE_EXIT_CONFIRM}:{trade_id}",
        ),
        InlineKeyboardButton(
          text=f"{emojis.CANCEL} Cancel",
          callback_data=f"{CB_TRADE_EXIT_CANCEL}:{trade_id}",
        ),
      ]
    ]
  )


# ── Admin keyboards ─────────────────────────────────────────────────


def accounts_picker(
  accounts: list[dict[str, Any]], action_prefix: str, offset: int = 0
) -> Optional[InlineKeyboardMarkup]:
  """One button per account → callback ``{action_prefix}:{account_id}``."""
  paged = paged_lists.ACCOUNT_PICKERS[action_prefix]
  return paged.keyboard(
    paged.page(accounts, offset),
    button=lambda a, _: InlineKeyboardButton(
      text=f"{a.get('account_name') or a.get('account_id')} · {a.get('account_id')}",
      callback_data=f"{action_prefix}:{a.get('account_id')}",
    ),
  )


def accounts_uuid_picker(
  accounts: list[dict[str, Any]], action_prefix: str, offset: int = 0
) -> Optional[InlineKeyboardMarkup]:
  """One button per account → callback ``{action_prefix}:{account_uuid}``.

  Uses the account's row UUID (``id``) rather than the bare ``account_id`` so
  the target is unambiguous when an id is reused across gateways — used by the
  admin link-account, invite and rotate flows. The UUID (36 chars) plus a short
  prefix stays well under Telegram's 64-byte callback-data limit."""
  paged = paged_lists.ACCOUNT_PICKERS[action_prefix]
  return paged.keyboard(
    paged.page(accounts, offset),
    button=lambda a, _: InlineKeyboardButton(
      text=f"{a.get('market')}/{a.get('gateway') or '?'} · "
      f"{a.get('account_name') or a.get('account_id')} · {a.get('account_id')}",
      callback_data=f"{action_prefix}:{a.get('id')}",
    ),
  )


def aflat_candidates_picker(
  accounts: list[dict[str, Any]], offset: int = 0
) -> Optional[InlineKeyboardMarkup]:
  """One button per account sharing a colliding account_id → callback
  ``aflatc:{index}`` (the account itself is resolved from FSM data by index,
  not from callback_data — see admin.py's /aflat docstring)."""
  paged = paged_lists.AFLAT_CANDIDATES
  return paged.keyboard(
    paged.page(accounts, offset),
    button=lambda a, i: InlineKeyboardButton(
      text=f"{a.get('market')}/{a.get('gateway')} · "
      f"{a.get('account_name') or a.get('account_id')}",
      callback_data=f"aflatc:{i}",
    ),
  )


# "All" sentinel travelling in aflm:/aflg:/afls: callbacks. One byte, keeps
# well clear of Telegram's 64-byte cap on callback_data, and out of the market
# / gateway namespaces (they only use A-Z uppercase names).
AFLAT_ALL = "a"


def aflat_strategy_picker(
  strategies: list[str], offset: int = 0
) -> Optional[InlineKeyboardMarkup]:
  """One button per known strategy (plus an "All" row on every page) →
  callback ``afls:{index}`` where ``index`` addresses the strategies list held
  in FSM data, whichever page the button is on. Strategy names are
  user-supplied and up to 50 chars — dropping them into callback_data risks the
  64-byte limit and echoes user text back through Telegram, so the index
  indirection stays for them too."""
  paged = paged_lists.AFLAT_STRATEGIES
  return paged.keyboard(
    paged.page(strategies, offset),
    pinned=[
      InlineKeyboardButton(text="All strategies", callback_data=f"afls:{AFLAT_ALL}")
    ],
    button=lambda name, i: InlineKeyboardButton(text=name, callback_data=f"afls:{i}"),
  )


def aflat_market_picker(offset: int = 0) -> Optional[InlineKeyboardMarkup]:
  """One button per market (plus an "All" row) → callback ``aflm:{market}``
  or ``aflm:a`` for All."""
  paged = paged_lists.AFLAT_MARKETS
  return paged.keyboard(
    paged.page(MARKETS, offset),
    pinned=[
      InlineKeyboardButton(text="All markets", callback_data=f"aflm:{AFLAT_ALL}")
    ],
    button=lambda market, _: InlineKeyboardButton(
      text=market, callback_data=f"aflm:{market}"
    ),
  )


def aflat_gateway_picker(
  market: Optional[str], offset: int = 0
) -> Optional[InlineKeyboardMarkup]:
  """One button per gateway valid for *market* (plus an "All" row) → callback
  ``aflg:{gateway}`` or ``aflg:a`` for All. When *market* is None (the user
  picked "All markets") the union of every configured gateway is offered so
  the admin can still narrow scope."""
  if market is None:
    gateways: list[str] = []
    for lst in GATEWAYS_BY_MARKET.values():
      for gw in lst:
        if gw not in gateways:
          gateways.append(gw)
  else:
    gateways = list(GATEWAYS_BY_MARKET.get(market, []))

  paged = paged_lists.AFLAT_GATEWAYS
  return paged.keyboard(
    paged.page(gateways, offset),
    pinned=[
      InlineKeyboardButton(text="All gateways", callback_data=f"aflg:{AFLAT_ALL}")
    ],
    button=lambda gw, _: InlineKeyboardButton(text=gw, callback_data=f"aflg:{gw}"),
  )


def setting_slug(state: dict[str, Any]) -> str:
  """The toggle endpoint slug of one setting row from the broker."""
  key = str(state.get("setting"))
  return AdminMessages.SETTING_META.get(key, (key, key))[1]


def settings_keyboard(page: Page) -> Optional[InlineKeyboardMarkup]:
  """A toggle button per setting on this page → callback ``aset:{slug}``."""

  def _toggle(state: dict[str, Any], _: int) -> InlineKeyboardButton:
    key = str(state.get("setting"))
    label = AdminMessages.SETTING_META.get(key, (key, key))[0]
    on = str(state.get("state")) == "ENABLED"
    dot = emojis.GREEN_CIRCLE if on else emojis.WHITE_CIRCLE
    return InlineKeyboardButton(
      text=f"{dot} {label}", callback_data=f"aset:{setting_slug(state)}"
    )

  return paged_lists.SETTINGS.keyboard(page, button=_toggle)


def market_picker(offset: int = 0) -> Optional[InlineKeyboardMarkup]:
  """One button per market → callback ``nacc:m:{market}``."""
  paged = paged_lists.NEW_ACCOUNT_MARKETS
  return paged.keyboard(
    paged.page(MARKETS, offset),
    button=lambda market, _: InlineKeyboardButton(
      text=market, callback_data=f"nacc:m:{market}"
    ),
  )


def gateway_picker(market: str, offset: int = 0) -> Optional[InlineKeyboardMarkup]:
  """One button per gateway valid for *market* → callback ``nacc:g:{market}:{gateway}``."""
  paged = paged_lists.NEW_ACCOUNT_GATEWAYS
  return paged.keyboard(
    paged.page(GATEWAYS_BY_MARKET.get(market, []), offset),
    args=(market,),
    button=lambda gateway, _: InlineKeyboardButton(
      text=gateway, callback_data=f"nacc:g:{market}:{gateway}"
    ),
  )


def admin_confirm(action: str, arg: str) -> InlineKeyboardMarkup:
  """Confirm/Cancel → callback ``{action}:{arg}:ok`` / ``{action}:{arg}:no``."""
  return InlineKeyboardMarkup(
    inline_keyboard=[
      [
        InlineKeyboardButton(
          text=f"{emojis.CHECK} Confirm", callback_data=f"{action}:{arg}:ok"
        ),
        InlineKeyboardButton(
          text=f"{emojis.CANCEL} Cancel", callback_data=f"{action}:{arg}:no"
        ),
      ]
    ]
  )
