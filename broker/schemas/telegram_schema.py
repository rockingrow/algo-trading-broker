"""
broker/schemas/telegram_schema.py
─────────────────────────────────
Request/response models for the ``/v1/telegram/*`` endpoints consumed by the
Telegram bot service. These form the first slice of the future "User APIs":
the bot is a trusted internal caller (authenticated with ``X-API-KEY``) and the
end-user identity is the ``telegram_user_id`` supplied from a verified update.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Literal, Optional

from pydantic import BaseModel, Field, model_validator

from broker.schemas.account_schema import MarketTypeEnum
from broker.schemas.trade_schema import TradeResponse


class LinkRequest(BaseModel):
  """Body for ``POST /v1/telegram/link`` — claim an account with its token."""

  token: uuid.UUID = Field(..., description="An account_link_tokens.token value.")
  telegram_user_id: int = Field(..., description="Telegram user id to bind.")


class SignalResponse(BaseModel):
  """One trade, shown back to a user who asked for it by its signal id.

  The body is the **public** one: price, levels and the action timeline, the
  same content the broadcast channel was given. What only the operator's copy
  carries — the strategy name, the worker table, the raw payload, the chats the
  trade went to — stays out of it, because this endpoint answers any linked
  user.
  """

  signal_uxid: str
  symbol: str
  timeframe: Optional[str] = None
  status: str = Field(..., description="Where the trade stands: RUNNING, TP1 or CLOSED")
  latest_action: str = Field(..., description="The last action of the trade")
  body: str = Field(
    ...,
    description=(
      "The message body, re-rendered from the trade's stored events however it "
      "ended — including a trade whose broadcast was cut down to one line"
    ),
  )


class BroadcastQueryRequest(BaseModel):
  """A reader's question about a broadcast, as the bot relays it.

  The bot sends what it read off the Telegram update and nothing it decided for
  itself. ``reply_chat_id`` is the chat the mention arrived in; which broadcast
  that chat may be asked about is resolved by the broker from the operator's
  allow-list, never from this request.
  """

  kind: Literal["signal", "signals"]
  telegram_user_id: int
  reply_chat_id: str = Field(..., min_length=1, max_length=64)
  reply_thread_id: Optional[int] = Field(
    default=None, description="Forum topic the mention was posted in, if any"
  )
  reply_to_message_id: Optional[int] = Field(
    default=None, description="The mention itself, so the answer threads under it"
  )
  signal_uxid: Optional[str] = Field(
    default=None, description="`signal` only: the trade asked for"
  )
  symbol: Optional[str] = Field(
    default=None, max_length=50, description="`signals` only: narrow to one symbol"
  )
  offset: int = Field(default=0, ge=0)
  edit_message_id: Optional[int] = Field(
    default=None,
    description=(
      "Set when a page of the list is being turned: the answer rewrites that "
      "message instead of posting another one"
    ),
  )

  @model_validator(mode="after")
  def _signal_needs_an_id(self) -> "BroadcastQueryRequest":
    """Refuse ``kind="signal"`` with no trade named, with a 422.

    The same rule guards :class:`BroadcastQuery`, the envelope this becomes. It
    has to be here too: that one is built inside the handler, after both gates
    have run, so a question that only failed there would answer 500 having
    already spent the asker's allowance. Caught at the body, it costs nothing
    and says what was wrong.
    """
    if self.kind == "signal" and not (self.signal_uxid or "").strip():
      raise ValueError("signal_uxid is required when kind is 'signal'")
    return self


class BroadcastQueryResponse(BaseModel):
  """What became of the question, and what the asker should be told.

  ``queued`` is the only success. ``allowed`` false means the anti-spam gate
  refused it; ``notify`` says whether this is the first refusal under the
  current mute, which is the only one the bot answers — repeating "you are
  muted" on every further mention would hand whoever is spamming exactly what
  they are after, a bot that keeps posting.
  """

  queued: bool
  allowed: bool
  level: int = Field(default=0, description="0 not muted; 1 minutes, 2 hours, 3 a day")
  muted_until: Optional[datetime] = None
  notify: bool = False


class LinkedAccountResponse(BaseModel):
  """Account summary returned to the bot after linking / resolving a user.

  Intentionally omits the link token — the end-user never needs to see it
  again once linked — and the caller's own id, which the bot already knows and
  which would be meaningless anyway: every account in this response is by
  definition linked to the caller.
  """

  id: uuid.UUID
  account_id: str
  account_name: Optional[str] = None
  account_balance: Optional[float] = None
  market: MarketTypeEnum
  gateway: Optional[str] = None
  last_activity_at: Optional[datetime] = None
  # Whether this is the user's currently active account (the one
  # single-account commands act on). Not an ORM column — set explicitly by
  # the endpoint after resolving the caller's BotSession.
  is_active: bool = False

  model_config = {"from_attributes": True}


class SwitchAccountRequest(BaseModel):
  """Body for ``POST /v1/telegram/{telegram_user_id}/active-account``."""

  account_id: uuid.UUID = Field(..., description="Row id of the account to activate.")


class FlatCommandRequest(BaseModel):
  """Optional scoping for a FLAT command. The account is resolved server-side
  from the path ``telegram_user_id`` and always added to the scope."""

  symbol: Optional[str] = None
  strategy: Optional[str] = None


class PreventCommandRequest(BaseModel):
  """Toggle new-entry blocking for the caller's account."""

  enabled: bool = Field(
    True, description="True publishes BLOCK_SIGNAL, False publishes ALLOW_SIGNAL."
  )


class MaxOpenOrdersRequest(BaseModel):
  """Set the caller's own cap on concurrently open positions.

  ``ge=0`` rather than ``gt=0``: ``0`` is the documented way to turn the cap
  off on the worker, not an invalid value. ``null`` clears the account's own
  setting so it goes back to inheriting the broker-wide default — a distinct
  intent from "no cap", which is why the field is nullable and required.
  """

  max_open_orders: Optional[int] = Field(
    ...,
    ge=0,
    description=(
      "Maximum concurrently open positions for this account. 0 disables the "
      "cap; null clears the override and inherits the global default."
    ),
  )


class MaxOpenOrdersResponse(BaseModel):
  """The cap in force for the caller's account after a read or a write.

  ``max_open_orders`` is the *effective* value the account's worker runs on, so
  a caller can render it without knowing the two scopes exist. ``source`` says
  which of them it came from, and ``global_max_open_orders`` is the value the
  account would fall back to — together they let the bot show "5 (global
  default)" versus "3 (yours)" and offer to clear an override.
  """

  max_open_orders: int = Field(
    ..., description="Effective cap for this account's worker."
  )
  source: Literal["account", "global"] = Field(
    ...,
    description=(
      "'account' when the owner set this value, 'global' when it is inherited."
    ),
  )
  global_max_open_orders: int = Field(
    ..., description="The broker-wide default this account falls back to."
  )


class CommandResultResponse(BaseModel):
  """Result of publishing a control command on behalf of a user."""

  action: str
  scope: str
  status: str = "published"
  # The account's settings blob after the command, for commands that change one
  # (``/prevent`` and ``/allow`` write ``signal_blocked``). ``None`` for a
  # command that only publishes and stores nothing, like FLAT.
  settings: Optional[dict] = Field(
    default=None,
    description="Account settings after the command; null if it changed none.",
  )


class BroadcastSubscriptionResponse(BaseModel):
  """Whether the caller is opted in to live trade-card DMs for their *active*
  account, and which account that is.

  The opt-in is per account, so the answer is meaningless without naming the
  account it was read from or written to — and the caller may have switched
  accounts since it last resolved one, so the response is the authority."""

  subscribed: bool
  account_id: str
  market: MarketTypeEnum
  gateway: Optional[str] = None


class BroadcastBulkSubscriptionResponse(BaseModel):
  """Outcome of switching live trade-card DMs on or off for **every** account
  the caller is linked to (the bot's ``/subscribeall`` / ``/unsubscribeall``)."""

  subscribed: bool
  # How many linked accounts the switch covered — the caller's links at the
  # moment of the call; an account linked afterwards starts off.
  accounts: int


class OpenPositionsResponse(BaseModel):
  """Currently running (open) trades for the caller's linked account.

  Unpaginated — ``data`` always carries every open position, and ``count``
  is simply its length, spelled out so a caller that only needs the number
  (the ``/status`` line) doesn't have to parse the list.
  """

  count: int
  data: list[TradeResponse]
