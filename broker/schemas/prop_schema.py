"""
broker/schemas/prop_schema.py
─────────────────────────────
Prop trading statistics: what the broker asks a worker for, what the worker
answers, and what the bot is given.

Only the worker has this data (one row per UTC day in its own database), so
nothing here is stored. The request goes to ``WORKER.<login>.ADMIN`` and the
answer comes back on the request's inbox.

A reply may carry fields this version does not know: a worker is updated on its
own schedule. A missing or ``null`` amount means the worker has none to report,
and the bot then shows no line for it. A negative ``remaining_*`` is how far a limit
has been exceeded.
"""

from __future__ import annotations

import uuid
from datetime import date, datetime, timezone
from enum import Enum
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field

from broker.schemas.account_schema import MarketTypeEnum
from broker.schemas.publisher_schema import AdminActionEnum


class PropErrorEnum(str, Enum):
  """Why there is no answer to show. The bot has a text for each of them."""

  # The worker's own refusals, as it spells them.
  PROP_DISABLED = "PROP_DISABLED"
  WRONG_ACCOUNT = "WRONG_ACCOUNT"
  INVALID_REQUEST = "INVALID_REQUEST"
  # It failed on the way, or gave a code this version does not know. A reset may
  # have happened all the same.
  UNAVAILABLE = "UNAVAILABLE"

  # What the broker found out by itself. Nothing was asked:
  NO_WORKER = "NO_WORKER"
  WORKER_OFFLINE = "WORKER_OFFLINE"
  BROKER_DISCONNECTED = "BROKER_DISCONNECTED"
  ACCOUNT_SWITCHED = "ACCOUNT_SWITCHED"
  # The request went out, and what the worker did with it is not known:
  WORKER_TIMEOUT = "WORKER_TIMEOUT"
  INVALID_REPLY = "INVALID_REPLY"


class PropRequest(BaseModel):
  """A ``PROP_REPORT`` or ``PROP_STATS_RESET`` request (broker → one worker).

  Its own model rather than an ``AdminSignal``: the scope of that one
  (``strategy``, ``symbol``, ``ref_id``) means nothing here, and this one always
  names its account.
  """

  model_config = ConfigDict(use_enum_values=True)

  action: Literal[AdminActionEnum.PROP_REPORT, AdminActionEnum.PROP_STATS_RESET]
  timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
  market: MarketTypeEnum
  gateway: str
  account_id: str = Field(..., description="The bare account id.")


class _WorkerNumbers(BaseModel):
  # NaN and infinity are not JSON, and no amount of money either.
  model_config = ConfigDict(extra="ignore", allow_inf_nan=False)


class PropTotal(_WorkerNumbers):
  """Since the first day on record, or since the last reset."""

  capital: float
  balance: Optional[float] = Field(
    None,
    description="What the worker sizes entries from; null when it is live equity.",
  )
  real_balance: Optional[float] = Field(None, description="Live platform balance.")
  trades: int
  profit: float
  loss: float = Field(..., description="A positive amount.")
  max_loss: float
  remaining_max_loss: Optional[float] = None


class PropDaily(_WorkerNumbers):
  """One UTC day."""

  day: date
  balance: float
  trades: int
  profit: float
  loss: float = Field(..., description="A positive amount.")
  max_daily_loss: float
  remaining_daily_loss: Optional[float] = None
  remaining_daily_equity: Optional[float] = None


class PropReportReply(_WorkerNumbers):
  """The worker's answer to ``PROP_REPORT``."""

  ok: Literal[True]
  action: Literal["PROP_REPORT"]
  account_id: str
  generated_at: datetime
  currency: Optional[str] = None
  total: PropTotal
  daily: PropDaily
  unpriced_exits: int = Field(
    0,
    description="Closed exits the platform reported no PnL for, over all days.",
  )


class PropResetReply(BaseModel):
  """The worker's answer to ``PROP_STATS_RESET``."""

  ok: Literal[True]
  action: Literal["PROP_STATS_RESET"]
  account_id: str
  deleted_rows: int = Field(..., ge=0)


class PropErrorReply(BaseModel):
  """The worker's refusal of either request.

  ``error`` is a plain string: a code added later is still an answer. What it says
  about a reset is not known here, so it is passed on as ``UNAVAILABLE``.
  """

  ok: Literal[False]
  error: str
  message: Optional[str] = None


# ── What the bot is given ───────────────────────────────────────────


class PropReportResponse(BaseModel):
  """``GET /v1/telegram/{telegram_user_id}/prop-stats``."""

  account_id: str
  market: MarketTypeEnum
  gateway: str
  generated_at: datetime
  currency: Optional[str] = None
  total: PropTotal
  daily: PropDaily
  unpriced_exits: int


class PropResetRequest(BaseModel):
  """Body for ``POST /v1/telegram/{telegram_user_id}/prop-stats/reset``."""

  account_id: uuid.UUID = Field(
    ...,
    description=(
      "UUID of the account the user confirmed. Required, because a reset cannot "
      "be undone: the request is refused with 409 when another one is active."
    ),
  )


class PropResetResponse(BaseModel):
  """How many daily rows the worker deleted, and of which account."""

  account_id: str
  market: MarketTypeEnum
  gateway: str
  deleted_rows: int
