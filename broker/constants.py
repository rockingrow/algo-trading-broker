SIGNAL_BLOCKED = "signal_blocked"
SILENT_SIGNAL = "silent_signal"
NOTIFICATION_INCLUDE_SIGNAL_RAW = "notification_include_signal_raw"
NOTIFICATION_TIMEZONE_KEY = "notification_timezone"
CRYPTO_ALLOWED_SYMBOL_KEY = "crypto_allowed_symbol"
CRYPTO_MAX_LEVERAGE_KEY = "crypto_max_leverage"

# broker_settings key holding the PUBLIC signal-broadcast chat ids as a
# comma-separated list (e.g. ``-1001234567890,@my_public_channel``). Unlike the
# private broadcast chats (``TELEGRAM_PRIVATE_BROADCAST_CHAT_IDS`` env var, a deployment
# concern), the public audience is edited at runtime — from the admin API or the
# Telegram bot's /admin_public_chats — so it lives in the database, not .env.
# Empty = the public broadcast is off.
PUBLIC_BROADCAST_CHAT_IDS_KEY = "public_broadcast_chat_ids"

# broker_settings keys toggling whether the dispatcher posts a reply notice
# under a cycle's message when a new event (TP1, SL, FLAT, ...) arrives — see
# BroadcastDispatcher._notify_updates in broker/services/broadcast_service.py.
# An edit alone never notifies Telegram users, so this reply is the only thing
# that does; unset (or "1") means enabled, "0" turns it off for that audience
# only — the message itself keeps being edited in place either way. Editable
# from the admin API and the bot's /admin_private_reply_notify and
# /admin_public_reply_notify commands.
PRIVATE_REPLY_NOTIFY_KEY = "private_broadcast_reply_notify"
PUBLIC_REPLY_NOTIFY_KEY = "public_broadcast_reply_notify"

# broker_settings keys for the expiry of closed broadcast messages. A cycle that
# closes while the feature is on is stamped with ``expires_at``, its messages
# are cut down to the compact closed body, and the nightly job edits them down
# to one line once that moment has passed (see
# broker/services/broadcast_expiry_job.py). The
# switch follows the reply-notify convention: unset (or "1") means enabled, "0"
# turns it off. The TTL key holds a number of seconds as decimal text; unset
# means BROADCAST_CLOSED_MESSAGE_TTL_SECONDS. Both are editable from the admin
# API and the bot's /admin_closed_expiry and /admin_closed_ttl commands.
CLOSED_MESSAGE_EXPIRY_KEY = "broadcast_closed_message_expiry"
CLOSED_MESSAGE_TTL_KEY = "broadcast_closed_message_ttl_seconds"
# Bounds of the TTL, in seconds. The ceiling only exists to keep a typo (a
# millisecond value, say) out of the date arithmetic.
MIN_CLOSED_MESSAGE_TTL_SECONDS = 60
MAX_CLOSED_MESSAGE_TTL_SECONDS = 10 * 365 * 86400

# The most trades one clean run may be asked for (see
# broker/services/broadcast_clean_service.py, which holds the default). Cutting a
# message down is one paced Telegram call, so a run is minutes per hundred
# trades: past this it outlives the attention of whoever started it, and a
# restart would end it with nothing to show but what the next run has to redo.
MAX_BROADCAST_CLEAN_TRADES = 5000

# broker_settings key holding the strategy → magic-number map as a JSON text
# blob (e.g. ``{"MT5_GOLD_M5_V1": 20260409, ...}``). Sent to every worker in the
# ``strategy_magic_map`` block of its WORKER_CONNECTED_ACK, filtered down to the
# strategies that worker announced. Editable via
# POST /admin/settings/strategy-magic-map.
STRATEGY_MAGIC_MAP_KEY = "strategy_magic_map"

# Time window (in seconds) used by the ``retry_signals`` replay inside the
# WORKER_CONNECTED_ACK: the broker returns every signal persisted in the
# last MAX_RETRY_TIMEOUT seconds whose strategy the worker announced.
MAX_RETRY_TIMEOUT_KEY = "max_retry_timeout"
DEFAULT_MAX_RETRY_TIMEOUT_SECONDS = 60

# broker_settings key holding the account-wide cap on concurrently open
# positions a worker may hold, as decimal text. It is the *global* default:
# an account whose own ``accounts.settings`` carries no ``max_open_orders``
# inherits this value, and an unset/invalid row here falls back to
# DEFAULT_MAX_OPEN_ORDERS. Resolved per worker and sent in the ``settings``
# block of its WORKER_CONNECTED_ACK, which is what makes the broker — not the
# worker's own .env — the source of truth for the cap. Editable from the admin
# API (POST /admin/settings/max-open-orders) and the bot's /admin_max_orders.
MAX_OPEN_ORDERS_KEY = "max_open_orders"
DEFAULT_MAX_OPEN_ORDERS = 5

# ── accounts.settings keys ────────────────────────────────────────────────
# Keys inside the per-account ``accounts.settings`` JSONB blob — a different
# scope from everything above, which are broker-wide ``broker_settings`` rows.
# Each one must match a field name on
# ``broker.schemas.account_schema.AccountSettings`` (pinned by a test), which
# is what shapes the ``settings`` block of the WORKER_CONNECTED_ACK.
#
# Written by POST /v1/telegram/{id}/commands/prevent — /prevent stores True,
# /allow stores False — alongside the BLOCK_SIGNAL/ALLOW_SIGNAL admin push.
ACCOUNT_SETTING_SIGNAL_BLOCKED = "signal_blocked"

# Written by POST /v1/telegram/{id}/settings/max-open-orders (bot
# /maxorders): the owner's own cap on concurrently open positions for this
# account. Absent from the blob means "not set on this account" — the broker
# resolves the worker's value from MAX_OPEN_ORDERS_KEY instead, which is why
# the field is nullable where every other account setting has a plain default.
ACCOUNT_SETTING_MAX_OPEN_ORDERS = "max_open_orders"


# ── Broadcast reply lookups ───────────────────────────────────────────────
# broker_settings key holding the chats whose members may query the broadcast
# by mentioning the bot (``@bot signal <id>`` / ``@bot signals [SYMBOL]``), as a
# comma-separated list. Each entry is either a bare chat id — the chat the
# question is asked in is also the chat whose broadcast may be read — or
# ``<reply_chat_id>=<broadcast_chat_id>``, which is what a channel needs: people
# cannot post in a channel, so the question arrives in its linked discussion
# group while the broadcast lives in the channel, and the two carry different
# ids. Empty = nobody may query, which is the default.
#
# This list is the whole authorisation: a lookup answers for the broadcast chat
# it maps to and nothing else. It is never "every chat the broker broadcasts
# to", because being broadcast to is not the same as being allowed to ask.
BROADCAST_REPLY_CHAT_IDS_KEY = "broadcast_reply_chat_ids"

# How long one of the bot's own answers stays in the chat before it deletes it.
# Deleting an *outgoing* message needs no admin right in a group, which is why
# the bot only ever removes its own replies and never the question: taking the
# question down would need ``can_delete_messages``, and the point of this
# feature is that it costs the channel no permissions at all. Telegram stops
# allowing the delete 48 hours after the send, far past this.
BROADCAST_REPLY_TTL_SECONDS = 15 * 60

# How long a queued question stays worth answering. A lookup is interactive:
# past this the asker has moved on, and an answer that arrives later is noise
# that will be deleted before it is read. The consumer drops a question older
# than this instead of working on it, which is what keeps a burst from being
# paid for long after it ended.
BROADCAST_QUERY_TTL_SECONDS = 60

# Anti-spam, per (broadcast chat, Telegram user). A question is cheap but not
# free — it reads the cycle and re-renders its body — and the bot may only send
# about twenty messages a minute into one group, so a burst from one person
# pushes everybody else behind them. The allowance below is what a reader
# genuinely needs: enough to open a trade, page the list a few times and look at
# one more, inside a minute.
BROADCAST_REPLY_ALLOWANCE = 6
BROADCAST_REPLY_ALLOWANCE_WINDOW_SECONDS = 60

# Going over the allowance mutes the asker, for longer each time they do it
# again. Three levels, because the first is almost always a double-tap or
# somebody finding out what the commands do, and the last has to be long enough
# to outlast somebody being deliberate about it. The strike count is what
# escalates, and it is never reset by a mute expiring — only by
# BROADCAST_REPLY_STRIKE_DECAY_SECONDS of asking nothing, so a day's silence
# forgives rather than a day's waiting out of the clock.
BROADCAST_REPLY_MUTE_SECONDS = (60, 3600, 86400)
BROADCAST_REPLY_STRIKE_DECAY_SECONDS = 86400

# Rows in one page of the ``@bot signals`` table. Sized the way the bot sizes
# every other list (``bot/app/utils/pagination.py``): the table is six columns
# wide, so each row wraps to two lines on the reference phone, and the heading,
# the hint and the button rows take the rest of the screen. It lives here, not
# in the bot, because the broker is what renders this answer.
BROADCAST_QUERY_PAGE_SIZE = 8
