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
# ChatDelivery._notify_updates in broker/services/broadcast_chat_delivery.py.
# An edit alone never notifies Telegram users, so this reply is the only thing
# that does; unset (or "1") means enabled, "0" turns it off for that audience
# only — the message itself keeps being edited in place either way. Editable
# from the admin API and the bot's /admin_private_reply_notify and
# /admin_public_reply_notify commands.
PRIVATE_REPLY_NOTIFY_KEY = "private_broadcast_reply_notify"
PUBLIC_REPLY_NOTIFY_KEY = "public_broadcast_reply_notify"

# broker_settings key: seconds a reply notice stays in the public chats before
# broker/services/broadcast_notice_expiry_job.py deletes it, counted from its own
# posting. Unset means the default, "0" keeps the replies. The ceiling leaves the
# hourly job two hours before Telegram's 48-hour limit on deleting a message.
# Editable from the admin API and the bot's /admin_public_reply_ttl.
PUBLIC_REPLY_TTL_KEY = "public_broadcast_reply_ttl_seconds"
DEFAULT_PUBLIC_REPLY_TTL_SECONDS = 86400
MIN_PUBLIC_REPLY_TTL_SECONDS = 3600
MAX_PUBLIC_REPLY_TTL_SECONDS = 46 * 3600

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

# Written by POST /v1/telegram/{id}/settings/risk-level (bot /risk): the risk
# level of every new entry of this account, 1-5, or 0 for the book's default.
# There is no broker-wide counterpart, so it needs no resolving.
ACCOUNT_SETTING_RISK_LEVEL = "risk_level"
