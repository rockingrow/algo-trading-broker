"""
broker/schemas/account_schema.py
──────────────────────────────
Status enum shared by the Account ORM model and the NATS ACCOUNT handler.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Optional

from pydantic import BaseModel, ConfigDict, Field

from broker.schemas.risk_schema import RISK_LEVEL_DEFAULT, RISK_LEVELS


class MarketTypeEnum(str, Enum):
  """Market segment that a trading account operates in."""

  FOREX = "FOREX"
  CRYPTO = "CRYPTO"


# Gateways an admin may register an account under, per market. The broker is
# the source of truth for this mapping — it's mirrored (for keyboard display
# only) in the bot's app/constants.py, which never validates against it.
#
# Before giving a market a second gateway, fill in ``accounts.gateway`` where it is
# still NULL in that market. Such a row is taken to be on the market's one gateway
# (``repository._ownership.select_worker_account``); with two, nothing says which,
# and the row is no longer filled in when its worker connects.
GATEWAYS_BY_MARKET: dict[MarketTypeEnum, list[str]] = {
  MarketTypeEnum.FOREX: ["MT5"],
  MarketTypeEnum.CRYPTO: ["BINANCE"],
}


def clean_gateway(gateway: str | None) -> str | None:
  """*gateway* as a worker sent it, or ``None`` when it is missing or blank.

  A blank one kept as it came would name a gateway of its own, and the worker's
  account and trades would no longer match the rows that have none.
  """
  return gateway if gateway and gateway.strip() else None


def compose_worker_id(market: str, gateway: str, account_id: str) -> str:
  """Build the ``<market>-<gateway>-<account_id>`` worker addressing id used on
  the SYSTEM subject from an account's parts (e.g. ``CRYPTO-BINANCE-7654321``).

  ``market`` may be a :class:`MarketTypeEnum` or its string value; both
  render to the bare market name.
  """
  market = market.value if isinstance(market, MarketTypeEnum) else str(market)
  return f"{market}-{gateway}-{account_id}"


def decompose_worker_id(worker_id: str, market: str, gateway: str) -> str:
  """Inverse of :func:`compose_worker_id`: recover the bare ``account_id`` (the
  one stored in the ``accounts`` table) from a worker id.

  Workers announce themselves on the SYSTEM subject with their full worker id
  (``CRYPTO-BINANCE-7654321``), while the ``accounts`` row is keyed by the bare
  ``account_id`` (``7654321``). A worker that sends the bare id instead carries
  no prefix to strip, so it passes through unchanged.
  """
  market = market.value if isinstance(market, MarketTypeEnum) else str(market)
  return worker_id.removeprefix(f"{market}-{gateway}-")


class AccountSettings(BaseModel):
  """The settings a bot user has set on an account with a command.

  Persisted in the ``accounts.settings`` JSONB column and handed to the worker
  in the ``settings`` block of its WORKER_CONNECTED_ACK, so a worker that
  connects (or reconnects after being offline) starts from what the owner
  actually set instead of from its own defaults. The ADMIN signal each command
  publishes stays the *live* push; this is the durable copy replayed on
  connect.

  Every field has a default, so the block is always complete: a worker can read
  ``settings.signal_blocked`` unconditionally, including for an account that
  has never run a command (``{}`` in the DB).

  ``max_open_orders`` is the exception to "a default per field": its default is
  ``None``, meaning *this account has set no cap of its own*. The broker fills
  it in from the global ``max_open_orders`` BrokerSetting before the block
  leaves for a worker (see ``SystemEventConsumer._build_account_settings``), so
  what a worker receives is still always a concrete number — the ``None`` only
  ever exists on the persisted row, where it is what makes the global default
  changeable for every account that never overrode it.

  Unknown keys read back from the row are dropped by pydantic's default
  ``extra="ignore"`` — a worker only ever receives keys this broker version
  knows. They are not *erased*, though: writes go through a JSONB merge
  (``AccountRepository.update_settings``), so a key written by a newer broker
  survives a round trip through an older one.

  Adding a setting: declare a field here with its default, add its key to the
  constants block in ``broker/constants.py``, and write it from the command's
  endpoint. No migration — the column is a blob.
  """

  model_config = ConfigDict(
    json_schema_extra={
      "example": {
        "signal_blocked": False,
        "max_open_orders": 5,
        "risk_level": 0,
      }
    },
  )

  # Written by POST /v1/telegram/{id}/commands/prevent: /prevent sets it True
  # (the endpoint publishes BLOCK_SIGNAL), /allow sets it False (ALLOW_SIGNAL).
  # Null only on the wire, after a failed read of the row: "leave it as it is".
  signal_blocked: Optional[bool] = Field(
    default=False,
    description=(
      "True when the owner has blocked new entries for this account "
      "(bot /prevent); False after /allow. Null when the broker could not read "
      "the account: the worker keeps the state it has."
    ),
  )

  # Written by POST /v1/telegram/{id}/settings/max-open-orders (bot
  # /maxorders). ``ge=0`` because 0 is a meaningful value on the worker — it
  # disables the cap entirely — rather than a rejected one.
  max_open_orders: Optional[int] = Field(
    default=None,
    ge=0,
    description=(
      "Cap on concurrently open positions for this account (bot /maxorders). "
      "None on the persisted row means the account inherits the global "
      "max_open_orders setting; the broker resolves it to a number before "
      "sending the block to a worker. 0 disables the cap."
    ),
  )

  # Written by POST /v1/telegram/{id}/settings/risk-level (bot /risk).
  # Null only on the wire, after a failed read of the row: "leave it as it is".
  risk_level: Optional[int] = Field(
    default=RISK_LEVEL_DEFAULT,
    ge=RISK_LEVEL_DEFAULT,
    le=max(RISK_LEVELS),
    description=(
      "Risk level of every new entry of this account (bot /risk): 1-5, where "
      "level N risks N percent. 0 is the default: the worker follows its own "
      ".env, else the risk of each signal. Null when the broker could not read "
      "the account: the worker keeps the level it has."
    ),
  )


@dataclass
class AccountLinkSummary:
  """The bot-facing facts about an account that no longer live on its row: the
  token an admin can hand out, and which platform users are linked to it.

  Lives here rather than in the repository so the ``AccountRepository``
  protocol can name it without depending on the SQLAlchemy implementation.
  """

  link_token: Optional[uuid.UUID] = None
  linked_user_ids: list[str] = field(default_factory=list)


class AccountResponse(BaseModel):
  """API response model for a registered trading account, serialised from the Account ORM row."""

  id: uuid.UUID
  account_id: str
  account_name: Optional[str]
  account_balance: Optional[float]
  market: MarketTypeEnum
  gateway: Optional[str]
  last_activity_at: Optional[datetime]
  # Bot binding, joined in from account_link_tokens / account_bot_links rather
  # than read off the account row. ``link_token`` is exposed here only because
  # this endpoint is X-API-KEY protected (admin) — admins hand it to end-users.
  # ``linked_user_ids`` holds platform user ids as strings (an account may be
  # managed by several people); it is empty for an unclaimed account.
  link_token: Optional[uuid.UUID] = None
  linked_user_ids: list[str] = []
  createdAt: datetime
  updatedAt: datetime

  model_config = {
    "from_attributes": True,
    "json_schema_extra": {
      "example": {
        "id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
        "account_id": "12345678",
        "account_name": "Main Forex",
        "account_balance": 10250.75,
        "market": "FOREX",
        "gateway": "MT5",
        "last_activity_at": "2026-06-02T09:30:00Z",
        "link_token": "b5dc0374-9639-4861-acf4-2d239aa5c1b4",
        "linked_user_ids": [],
        "createdAt": "2026-01-15T08:00:00Z",
        "updatedAt": "2026-06-02T09:30:00Z",
      }
    },
  }
