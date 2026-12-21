import uuid
from datetime import datetime
from typing import Optional
from pydantic import BaseModel, ConfigDict, Field, model_validator

from broker.constants import (
  MAX_BROADCAST_CLEAN_TRADES,
  MAX_CLOSED_MESSAGE_TTL_SECONDS,
  MIN_CLOSED_MESSAGE_TTL_SECONDS,
)
from broker.schemas.account_schema import MarketTypeEnum
from broker.schemas.core import (
  BroadcastAudienceEnum,
  BroadcastCleanRunStateEnum,
  BroadcastCleanScopeEnum,
  BroadcastStatusEnum,
  BroadcastTelegramStateEnum,
  SignalActionEnum,
)


class SettingToggleResponse(BaseModel):
  setting: str
  value: str
  state: str


class SettingValueResponse(BaseModel):
  """Response for admin endpoints that set a setting to an explicit value
  (as opposed to toggling a boolean flag)."""

  setting: str
  value: str


class BroadcastCleanRequest(BaseModel):
  """Request body for POST /admin/broadcast-messages/clean."""

  scope: BroadcastCleanScopeEnum = Field(
    ...,
    description=(
      "Which trades' public messages to cut down to one line: CLOSED, or ALL — "
      "which reaches the running trades as well"
    ),
  )
  created_before: Optional[datetime] = Field(
    None,
    description=(
      "Only trades broadcast before this moment, normally the `counted_at` of "
      "the `GET /admin/broadcast-messages` the operator was shown. Leave it out "
      "to cover whatever is there when the run starts"
    ),
  )
  limit: Optional[int] = Field(
    None,
    ge=1,
    le=MAX_BROADCAST_CLEAN_TRADES,
    description=(
      "How many trades this run takes, the oldest first. Left out, the broker's "
      "own `trades_per_run` applies. The run answers `capped` when it left any "
      "out, so there is more to collapse"
    ),
  )


class TelegramMessageCountResponse(BaseModel):
  """What one scope of trades still shows in full in the public chats."""

  model_config = ConfigDict(from_attributes=True)

  trades: int = Field(
    ..., description="Trades with a message that still shows the whole trade"
  )
  messages: int = Field(
    ...,
    description=(
      "Such messages, over every public chat. What a clean leaves alone is not "
      "counted: the private chats and the reply notices"
    ),
  )
  unconfirmed: int = Field(
    ...,
    description=(
      "Messages probably posted but never confirmed by Telegram: there is no id to "
      "edit them by"
    ),
  )


class BroadcastCleanRunResponse(BaseModel):
  """A clean run: what it was asked for and how far it has come."""

  model_config = ConfigDict(from_attributes=True)

  scope: BroadcastCleanScopeEnum
  state: BroadcastCleanRunStateEnum
  trades: int = Field(..., description="Trades listed when the run started")
  processed: int = Field(..., description="Trades the run has been through")
  capped: bool = Field(
    False,
    description=(
      "Whether the limit left trades out. True means there is more to collapse: "
      "run the clean again, and it carries on from the oldest trade left"
    ),
  )
  collapsed: int = Field(..., description="Messages cut down to their one line")
  failed: int = Field(
    ...,
    description="Trades left showing in full because a call did not get through",
  )
  started_at: datetime
  finished_at: Optional[datetime] = None


class BroadcastMessagesResponse(BaseModel):
  """Response of GET /admin/broadcast-messages."""

  counted_at: datetime = Field(
    ...,
    description=(
      "When these counts were taken. Send it back as the clean request's "
      "`created_before` so the run covers what was counted here and nothing "
      "broadcast since"
    ),
  )
  trades_per_run: int = Field(
    ...,
    description=(
      "How many trades one clean run takes unless the request asks for another "
      "number. A scope with more than this needs several runs"
    ),
  )
  scopes: dict[BroadcastCleanScopeEnum, TelegramMessageCountResponse]
  run: Optional[BroadcastCleanRunResponse] = Field(
    None,
    description="The clean run in progress, else the last one since the broker started",
  )


class BroadcastSignalChatResponse(BaseModel):
  """One chat's copy of a trade, and the link that opens it."""

  model_config = ConfigDict(from_attributes=True)

  audience: BroadcastAudienceEnum
  chat_id: str
  message_id: Optional[str] = Field(
    None, description="Telegram's id for the message, when one was confirmed"
  )
  telegram_state: BroadcastTelegramStateEnum = Field(
    ...,
    description=(
      "What this chat's message is, as of the last time the broker touched it. "
      "`EXPIRED` and `CLEANED` are the two collapsed states: the message is "
      "there, cut down to its one line"
    ),
  )
  link: Optional[str] = Field(
    None,
    description=(
      "`t.me` link that opens the message itself. Absent when Telegram "
      "publishes no link to the chat (a conversation with the bot) or when "
      "nothing was posted there"
    ),
  )


class BroadcastSignalResponse(BaseModel):
  """Response of GET /admin/broadcast-messages/{signal_uxid}."""

  signal_uxid: str
  symbol: str
  strategy: str
  timeframe: Optional[str] = None
  status: BroadcastStatusEnum
  latest_action: SignalActionEnum
  created_at: Optional[datetime] = None
  expires_at: Optional[datetime] = Field(
    None,
    description=(
      "When the public messages of this closed trade become due to be cut down "
      "to one line. Absent while the trade is open, or if it closed with the "
      "feature off"
    ),
  )
  cleaned_at: Optional[datetime] = Field(
    None, description="When an operator asked for this trade's messages to go"
  )
  body: str = Field(
    ...,
    description=(
      "The private body, re-rendered whole from the stored events — the "
      "position block, the action timeline, the strategy and the worker table "
      "— however the trade ended and whatever its messages were cut down to"
    ),
  )
  chats: list[BroadcastSignalChatResponse] = Field(
    ..., description="Every chat the trade was broadcast to, in delivery order"
  )


class RotateTokenResponse(BaseModel):
  """Result of rotating an account's bot link token."""

  account_id: str
  link_token: uuid.UUID


class AdminResponse(BaseModel):
  action: str
  scope: str


class CreateAccountRequest(BaseModel):
  """Request body for POST /admin/accounts — manually register an account
  ahead of any trade/handshake, e.g. so an admin can hand a link token to the
  end-user before they've placed a trade. ``gateway`` must be valid for
  ``market`` per ``GATEWAYS_BY_MARKET``. ``account_id`` may not contain
  ':' or whitespace — it's embedded verbatim in Telegram callback data."""

  market: MarketTypeEnum
  gateway: str = Field(..., min_length=1, max_length=50)
  account_id: str = Field(..., min_length=1, max_length=50, pattern=r"^[^:\s]+$")
  account_name: Optional[str] = None


class AdminLinkTelegramRequest(BaseModel):
  """Request body for POST /admin/accounts/{account_uuid}/link-telegram —
  admin-bind a Telegram user to an account directly, skipping the token flow."""

  telegram_user_id: int = Field(
    ..., description="Telegram user id to bind to the account."
  )


class FlatRequest(BaseModel):
  """Request body for the POST /flat admin endpoint.

  ``account_id`` alone no longer identifies a single account (the same bare
  id can exist under a different market/gateway, see
  ``uq_accounts_market_gateway_account_id``), so ``market`` and
  ``gateway`` are REQUIRED together with it — scoping a FLAT to one account
  without them is rejected. Omit all three to flat everything (no scoping
  needed). Forwarded onto the broadcast ``AdminSignal``; see that schema's
  docstring for the residual caveat about workers that don't check them.
  """

  strategy: Optional[str] = None
  symbol: Optional[str] = None
  account_id: Optional[str] = None
  market: Optional[MarketTypeEnum] = None
  gateway: Optional[str] = None

  @model_validator(mode="after")
  def _require_market_gateway_with_account_id(self) -> "FlatRequest":
    if self.account_id is not None and (self.market is None or self.gateway is None):
      raise ValueError(
        "market and gateway are required when account_id is given "
        "(account_id alone no longer identifies a single account)"
      )
    return self


class CryptoAllowedSymbolRequest(BaseModel):
  """Request body for POST /settings/crypto-allowed-symbol."""

  symbols: list[str] = Field(
    ..., min_length=1, description="Crypto symbols to allow, e.g. ['BTC', 'ETH']."
  )


class BroadcastReplyChatIdsRequest(BaseModel):
  """Request body for POST /settings/broadcast-reply-chat-ids.

  The chats whose members may query the broadcast by mentioning the bot. Each
  entry is either a bare chat id — the chat a question is asked in is also the
  chat whose broadcast may be read — or ``<reply_chat_id>=<broadcast_chat_id>``,
  which is what a channel needs: people cannot post in a channel, so the
  mention lands in its linked discussion group, and the two carry different ids.

  An empty list is allowed and meaningful: it is how the lookups are turned off.
  """

  chat_ids: list[str] = Field(
    default_factory=list,
    description=(
      "Chats allowed to query, e.g. ['-1001234567890', "
      "'-1002222222222=-1001111111111']. Empty disables the lookups."
    ),
  )


class PublicBroadcastChatIdsRequest(BaseModel):
  """Request body for POST /settings/public-broadcast-chat-ids.

  The chats the **public** signal broadcast is delivered to. An empty list is
  allowed and meaningful — it turns the public broadcast off — which is why
  this has no ``min_length`` unlike the other list settings.
  """

  chat_ids: list[str] = Field(
    default_factory=list,
    description=(
      "Telegram chat ids (or @channel usernames) to broadcast publicly to, "
      "e.g. ['-1001234567890', '@my_public_channel']. Empty disables it."
    ),
  )


class ReplyNotifyRequest(BaseModel):
  """Request body for POST /settings/private-reply-notify and
  /settings/public-reply-notify.

  Explicit set rather than a toggle — the bot passes the admin's literal
  enable/disable input straight through.
  """

  enabled: bool = Field(
    ...,
    description=(
      "Whether a reply notice is posted under the broadcast message for each "
      "new event (entry, TP1, SL, FLAT, ...) in this audience."
    ),
  )


class ClosedMessageExpiryRequest(BaseModel):
  """Request body for POST /settings/closed-message-expiry."""

  enabled: bool = Field(
    ...,
    description=(
      "Whether the broadcast message of a closed trade is cut down to the "
      "compact closed body, and then — in the public chats — to a single line "
      "once its time to live has passed."
    ),
  )


class ClosedMessageTtlRequest(BaseModel):
  """Request body for POST /settings/closed-message-ttl."""

  seconds: int = Field(
    ...,
    ge=MIN_CLOSED_MESSAGE_TTL_SECONDS,
    le=MAX_CLOSED_MESSAGE_TTL_SECONDS,
    description=(
      "Seconds between a trade closing and its broadcast message being cut down "
      "to one line, e.g. 259200 for 3 days. Applies to trades that close from "
      "now on."
    ),
  )


class CryptoMaxLeverageRequest(BaseModel):
  """Request body for POST /settings/crypto-max-leverage."""

  default_leverage: int = Field(
    ..., gt=0, description="Default leverage pushed to crypto workers on connect."
  )


class MaxOpenOrdersRequest(BaseModel):
  """Request body for POST /settings/max-open-orders.

  ``ge=0`` rather than ``gt=0``: ``0`` is the documented way to disable the cap
  on a worker, not an invalid value.
  """

  max_open_orders: int = Field(
    ...,
    ge=0,
    description=(
      "Broker-wide default cap on concurrently open positions, inherited by "
      "every account that has not set its own. 0 disables the cap."
    ),
  )


class StrategyMagicMapRequest(BaseModel):
  """Request body for POST /settings/strategy-magic-map.

  The strategy → magic-number map, stored as JSON text and pushed to each
  worker (filtered to the strategies it announced) on connect. Values must be
  integers; at least one entry is required so an accidental empty submission
  can't wipe the configured map.
  """

  magic_map: dict[str, int] = Field(
    ...,
    min_length=1,
    description="Strategy name → magic number, e.g. {'MT5_GOLD_M5_V1': 20260409}.",
  )


class NotificationTimezoneRequest(BaseModel):
  """Request body for POST /settings/notification-timezone."""

  utc_offset_hours: float = Field(
    ...,
    ge=-12,
    le=14,
    description="UTC offset in hours applied to the 'Time:' line of Telegram "
    "notifications, e.g. 7 for UTC+7.",
  )


class BroadcastReplyMuteEntry(BaseModel):
  """One reader currently barred from the lookups, and until when."""

  broadcast_chat_id: str = Field(description="The broadcast the mute applies to.")
  telegram_user_id: int = Field(description="Who is muted.")
  level: int = Field(description="1 minutes, 2 an hour, 3 a day.")
  strikes: int = Field(description="Offences on record, which decide the level.")
  muted_until: datetime = Field(description="When the mute lifts on its own.")


class BroadcastReplyMutesResponse(BaseModel):
  """Everyone muted right now, soonest to be freed last."""

  mutes: list[BroadcastReplyMuteEntry] = Field(default_factory=list)


class BroadcastReplyUnmuteRequest(BaseModel):
  """Request body for POST /settings/broadcast-reply-mutes/lift.

  Lifting a mute forgives the strikes with it. An operator who clears a mute is
  saying the person is fine, not that they have served enough of it — leaving
  the strikes would send their next double-tap straight back to a day.
  """

  broadcast_chat_id: str = Field(
    min_length=1, max_length=64, description="The broadcast the mute is on."
  )
  telegram_user_id: int = Field(description="Who to unmute.")
