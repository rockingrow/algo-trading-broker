from enum import Enum


class SignalActionEnum(str, Enum):
  """All possible trade actions carried by a signal: entries, partial-close targets, stop-loss, and full flatten."""

  LONG = "LONG"
  SHORT = "SHORT"
  TP1 = "TP1"
  TP2 = "TP2"
  # The one target of a single-target trade: a full close, as TP2 is. Its entry
  # carries ``tp`` instead of ``tp1``/``tp2``.
  TP = "TP"
  R_SL = "R_SL"
  SL = "SL"
  FLAT = "FLAT"


class MarketEnum(str, Enum):
  CRYPTO = "CRYPTO"
  FOREX = "FOREX"


class ForexGatewayEnum(str, Enum):
  MT5 = "MT5"
  CTRADER = "CTRADER"


class CryptoGatewayEnum(str, Enum):
  BINANCE = "BINANCE"


class BotPlatformTypeEnum(str, Enum):
  """Chat platform a bot user identity belongs to.

  Only Telegram exists today, but the account<->bot-user tables are keyed by
  ``(platform, platform_user_id)`` so adding Discord/Slack later is a new enum
  member rather than a schema migration.
  """

  TELEGRAM = "TELEGRAM"


class BroadcastAudienceEnum(str, Enum):
  """Who a signal-cycle broadcast message is aimed at.

  ``PRIVATE`` — operator-facing channel, sourced from the
  ``TELEGRAM_PRIVATE_BROADCAST_CHAT_IDS`` env var (a deployment concern). Gets
  the strategy name, signal id and worker execution table on top of the base
  body.
  ``PUBLIC`` — subscriber-facing channel, sourced from the
  ``public_broadcast_chat_ids`` broker setting (edited at runtime from the
  admin API or the bot's ``/admin_public_chats`` command). Gets only the bare
  price/level/timeline body.

  Stored per chat row rather than per message so the two audiences can be
  rendered differently later without touching the schema.
  """

  PRIVATE = "PRIVATE"
  PUBLIC = "PUBLIC"


class BroadcastStatusEnum(str, Enum):
  """Lifecycle of one broadcast signal cycle.

  ``RUNNING`` — an entry (LONG/SHORT) opened the cycle and nothing has come
  off the position yet.

  ``TP1`` — a partial take-profit filled. The cycle is still live, so this is
  not a close; it is its own status because the header names the level the
  trade reached, and ``RUNNING`` would hide it.

  ``CLOSED`` — a terminal action (TP2, TP, SL, R_SL, FLAT) ended it. The message
  keeps its history but stops advertising an open position.

  The order is the order a cycle walks: see
  ``broker/domain/broadcast_status.py``, which never lets a status move
  backwards.
  """

  RUNNING = "RUNNING"
  TP1 = "TP1"
  CLOSED = "CLOSED"


class BroadcastTelegramStateEnum(str, Enum):
  """What a cycle's message is in one chat, as far as the broker knows.

  Per chat row and independent of :class:`BroadcastStatusEnum`: a trade can be
  running while its message is gone, and closed while its message still shows
  the whole trade. Telegram tells a bot nothing about messages deleted by hand,
  so the value is as of the last time the broker touched the message.

  ``NOT_SENT`` — nothing has been posted: no send was tried yet, or none landed.

  ``ON_TELEGRAM`` — posted in full, and the row holds its ``message_id``.

  ``UNCONFIRMED`` — a send Telegram never answered. The message is probably in
  the chat, but there is no id to edit it by.

  ``GONE`` — it was posted and is not there any more, and the broker did not
  remove it: Telegram answered an edit with "message to edit not found", so
  somebody deleted it by hand. The broadcast posts a fresh one unless the trade
  is past its deadline or has been cleaned.

  ``EXPIRED`` — still in the chat, but cut down to its one line by the nightly
  job after the closed trade's time to live. A trade that goes live again has
  its full body edited back in.

  ``CLEANED`` — cut down to its one line by an operator's clean run. Final for
  the trade: nothing more is posted about it and the line stays (see
  ``BroadcastMessage.cleaned_at``, which carries that for the whole cycle).
  """

  NOT_SENT = "NOT_SENT"
  ON_TELEGRAM = "ON_TELEGRAM"
  UNCONFIRMED = "UNCONFIRMED"
  GONE = "GONE"
  EXPIRED = "EXPIRED"
  CLEANED = "CLEANED"


class BroadcastCleanScopeEnum(str, Enum):
  """Which trades' messages an operator's clean run cuts down to one line.

  ``CLOSED`` is every trade that has ended, ``ALL`` those and the ones still
  live (``RUNNING`` or ``TP1``).

  There is deliberately no scope for the live trades alone. A cleaned trade is
  silent from then on — its message stops updating and its close is never
  posted — so collapsing the live ones is not a routine tidy-up to be offered
  on its own; it happens only as part of clearing everything.
  """

  ALL = "ALL"
  CLOSED = "CLOSED"


class BroadcastCleanRunStateEnum(str, Enum):
  """Where a clean run stands.

  ``FINISHED`` went through every trade it listed, ``FAILED`` gave up before the
  end, ``STOPPED`` was cut short by the broker shutting down.
  """

  RUNNING = "RUNNING"
  FINISHED = "FINISHED"
  FAILED = "FAILED"
  STOPPED = "STOPPED"


class BroadcastLogKindEnum(str, Enum):
  """What changed on a cycle, as recorded in the broadcast write log.

  ``SIGNAL`` — a new TradingView action joined the cycle (entry, TP, SL, FLAT).
  ``EXECUTION`` — a worker reported a trade for the cycle (a TRADE event), so
  the worker/status table inside the message needs refreshing.
  """

  SIGNAL = "SIGNAL"
  EXECUTION = "EXECUTION"


class BroadcastLogStatusEnum(str, Enum):
  """Delivery state of one write-log entry.

  ``PENDING`` — appended, not yet pushed to Telegram.
  ``SENDING`` — claimed by a dispatcher; another dispatcher must leave it be.
  ``DELIVERED`` — the chats now show a body that includes this change.
  ``FAILED`` — every delivery attempt was exhausted; the sweeper stops
  re-picking it, and the next change to the cycle carries its content anyway
  because the body is always re-rendered in full.
  """

  PENDING = "PENDING"
  SENDING = "SENDING"
  DELIVERED = "DELIVERED"
  FAILED = "FAILED"


class SignalStatusEnum(str, Enum):
  """Delivery state of a persisted webhook signal.

  ``QUEUED`` — the signal was written to the DB but the background handler
  has not yet successfully fanned it out to workers. May still be retried by
  the retry job as long as ``attempts > 0``.

  ``PUBLISHED`` — the NATS server confirmed the signal. It says nothing about
  workers: one that no worker is to receive is ``PUBLISHED`` as well.

  ``FAILED`` — every attempt exhausted (``attempts`` decremented to ``0``)
  without a confirmed publish, or an entry that may no longer be sent again
  (signals blocked, too old, an exit of its cycle handled since). Terminal —
  the retry job stops re-picking it.

  ``REJECTED`` — the broker refused the signal before any attempt was made:
  an entry whose ``timestamp`` is outside ``SIGNAL_MAX_AGE_SECONDS``, or a
  close belonging to a cycle whose entry was itself rejected. Terminal, and
  distinct from ``FAILED`` on purpose: ``FAILED`` is a signal the broker meant
  to deliver and could not, ``REJECTED`` is one it decided not to deliver. The
  row exists so a refusal is auditable — a producer publishing straight onto
  ``SIGNALS.<strategy>`` is never told — and ``attempts`` is ``0``, so neither
  the retry job nor the reconnect replay ever picks it up.
  """

  QUEUED = "QUEUED"
  PUBLISHED = "PUBLISHED"
  FAILED = "FAILED"
  REJECTED = "REJECTED"
