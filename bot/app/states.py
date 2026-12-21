"""
app/states.py — FSM states for conversational flows.
"""

from __future__ import annotations

from aiogram.fsm.state import State, StatesGroup


class LinkAccount(StatesGroup):
  """Onboarding flow: waiting for the user to send their account UUID."""

  waiting_for_token = State()


class CreateAccount(StatesGroup):
  """Admin flow: market + gateway picked via inline keyboard, then the
  account_id suffix is typed as free text."""

  waiting_for_account_id = State()


class AdminLinkAccount(StatesGroup):
  """Admin flow: pick an account via inline keyboard, then type the Telegram
  user id to bind to it."""

  waiting_for_telegram_id = State()


class SetStrategyMagicMap(StatesGroup):
  """Admin flow: type the strategy → magic-number map as a JSON object."""

  waiting_for_value = State()


class AdminCryptoAllowedSymbol(StatesGroup):
  """Admin flow: after seeing the current allowed-symbol list, type a new one
  as a comma-separated list of symbols (e.g. ``BTC, ETH, SOL``)."""

  waiting_for_symbols = State()


class AdminCryptoMaxLeverage(StatesGroup):
  """Admin flow: after seeing the current default leverage, type a new positive
  integer."""

  waiting_for_leverage = State()


class SetMaxOpenOrders(StatesGroup):
  """User flow: after seeing the cap in force for their active account, type a
  new one (``0`` disables the cap, ``-`` clears their own and goes back to the
  broker-wide default)."""

  waiting_for_value = State()


class AdminMaxOpenOrders(StatesGroup):
  """Admin flow: after seeing the broker-wide default cap, type a new one
  (0 or more; ``0`` disables the cap for every account that inherits it)."""

  waiting_for_value = State()


class FindSignal(StatesGroup):
  """Lookup flow: type the id of the signal to show, or paste the line that
  carries it. Used by ``/signal`` and, separately, by ``/admin_signal``."""

  waiting_for_id = State()


class AdminFindSignal(StatesGroup):
  """Admin lookup flow: same prompt as :class:`FindSignal`, answered with the
  chats the trade was broadcast to and a link into each."""

  waiting_for_id = State()


class AdminBroadcastReplyChats(StatesGroup):
  """Admin flow: after seeing which chats may read the broadcast back by
  mentioning the bot, type a new comma-separated list (or ``-`` to turn the
  reader lookups off)."""

  waiting_for_chat_ids = State()


class AdminPublicBroadcastChats(StatesGroup):
  """Admin flow: after seeing the chats the public signal broadcast goes to,
  type a new comma-separated list (or ``-`` to turn the public flow off)."""

  waiting_for_chat_ids = State()
