"""
app/commands.py — Command lists + which menu a given user should see.

Three lists:
- START_ONLY_COMMANDS  → what an *unlinked* user gets: /start, nothing else.
- USER_COMMANDS        → the full enduser menu, once an account is linked.
- ADMIN_EXTRA_COMMANDS → appended for the ids in TELEGRAM_ADMIN_IDS.

``menu_for`` picks between them. Applying a menu to a chat — and keeping it in
step with the user's link status — is ``app/services/menu.py``'s job.
"""

from __future__ import annotations

from aiogram.types import BotCommand

# The only command that works without an account behind it, so the only one an
# unlinked user is shown (see ``menu_for``). Shared with USER_COMMANDS below so
# the entry can't drift between the two menus.
START_COMMAND = BotCommand(command="start", description="Link account")

START_ONLY_COMMANDS = [START_COMMAND]

USER_COMMANDS = [
  START_COMMAND,
  BotCommand(command="status", description="Account info + open positions"),
  BotCommand(command="trades", description="Recent trades"),
  BotCommand(command="exporttrades", description="All trades as a CSV file"),
  BotCommand(command="dailyreport", description="Prop report: total and today"),
  BotCommand(command="flat", description="Close all positions"),
  BotCommand(command="prevent", description="Block new orders"),
  BotCommand(command="allow", description="Allow new orders"),
  BotCommand(command="maxorders", description="Max open positions"),
  BotCommand(command="risk", description="Risk level of new entries"),
  BotCommand(command="resetpropstats", description="Delete the prop statistics"),
  BotCommand(command="signal", description="Show a signal by its id"),
  BotCommand(command="myaccounts", description="List linked accounts"),
  BotCommand(command="link", description="Add another account"),
  BotCommand(command="switch", description="Change active account"),
  BotCommand(command="unlink", description="Unlink active account"),
  BotCommand(
    command="subscribe", description="Live trade alerts for the active account"
  ),
  BotCommand(
    command="unsubscribe", description="Stop trade alerts for the active account"
  ),
  BotCommand(command="subscribeall", description="Live trade alerts for all accounts"),
  BotCommand(
    command="unsubscribeall", description="Stop trade alerts for all accounts"
  ),
  BotCommand(command="help", description="Help"),
]

# Visual separator between the user commands and the admin commands in the
# admin menu. Telegram command names may only contain [a-z0-9_] (a literal
# "-----—" divider isn't a valid command), so the divider is a real command —
# ``/admin_help``, which lists the admin commands — carrying a dashed
# description that reads as a section header in the menu.
ADMIN_DIVIDER = BotCommand(
  command="admin_help", description="───────── ADMIN ─────────"
)

# Admin commands are prefixed ``admin_`` so they group under the divider and
# read as a distinct set. The handlers also accept the legacy un-prefixed names
# (see app/handlers/admin.py) so existing muscle memory keeps working; only the
# prefixed form is advertised in the menu.
ADMIN_EXTRA_COMMANDS = [
  ADMIN_DIVIDER,
  BotCommand(command="admin_accounts", description="[ADMIN] Account list"),
  BotCommand(command="admin_newaccount", description="[ADMIN] Register a new account"),
  BotCommand(command="admin_trades", description="[ADMIN] Trades for an account"),
  BotCommand(command="admin_flat", description="[ADMIN] FLAT system-wide / account"),
  BotCommand(command="admin_rotate", description="[ADMIN] Rotate token + unlink users"),
  BotCommand(command="admin_worker_add", description="[ADMIN] New worker key"),
  BotCommand(command="admin_worker_list", description="[ADMIN] Workers and status"),
  BotCommand(
    command="admin_worker_strategies", description="[ADMIN] Strategies of a worker"
  ),
  BotCommand(
    command="admin_worker_revoke", description="[ADMIN] Revoke + disconnect workers"
  ),
  BotCommand(command="admin_settings", description="[ADMIN] Broker settings"),
  BotCommand(command="admin_magicmap", description="[ADMIN] Edit strategy magic map"),
  BotCommand(
    command="admin_crypto_symbols", description="[ADMIN] Crypto allowed symbols"
  ),
  BotCommand(
    command="admin_crypto_leverage", description="[ADMIN] Crypto max leverage"
  ),
  BotCommand(
    command="admin_max_orders", description="[ADMIN] Default max open positions"
  ),
  BotCommand(
    command="admin_public_chats", description="[ADMIN] Public broadcast chats"
  ),
  BotCommand(
    command="admin_private_reply_notify",
    description="[ADMIN] Private broadcast reply notify",
  ),
  BotCommand(
    command="admin_public_reply_notify",
    description="[ADMIN] Public broadcast reply notify",
  ),
  BotCommand(
    command="admin_public_reply_ttl",
    description="[ADMIN] Public broadcast reply lifetime",
  ),
  BotCommand(
    command="admin_closed_expiry", description="[ADMIN] Collapse closed broadcasts"
  ),
  BotCommand(
    command="admin_closed_ttl", description="[ADMIN] Closed broadcast full-body time"
  ),
  BotCommand(
    command="admin_clean_signals", description="[ADMIN] Collapse signal messages"
  ),
  BotCommand(command="admin_signal", description="[ADMIN] Find a signal's messages"),
  BotCommand(command="admin_linkaccount", description="[ADMIN] Link a Telegram user"),
  BotCommand(command="admin_invite_url", description="[ADMIN] One-tap invite link"),
]

ADMIN_COMMANDS = USER_COMMANDS + ADMIN_EXTRA_COMMANDS


def menu_for(*, linked: bool, is_admin: bool) -> list[BotCommand]:
  """The command menu a user should be seeing right now.

  Every user command needs an account behind it — an unlinked user who taps one
  only ever gets "you haven't linked an account yet", /help included, since the
  help text is a tour of commands they cannot run. So until they link, the menu
  is trimmed to the one command that gets them somewhere: /start.

  The admin extras are not trimmed: admin commands never required a linked
  account (see handlers/admin.py), so an unlinked admin keeps them and loses
  only the user half of their menu.
  """
  commands = list(USER_COMMANDS if linked else START_ONLY_COMMANDS)
  if is_admin:
    commands += ADMIN_EXTRA_COMMANDS
  return commands
