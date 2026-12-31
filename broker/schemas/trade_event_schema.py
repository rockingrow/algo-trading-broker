"""
broker/schemas/trade_event_schema.py
────────────────────────────────────
Schema for position events received on the NATS TRADE subject, published by
the worker whenever a row in its SQLite `positions` table is inserted or
updated. Mirrors `worker/schemas/trade_event_schema.py` on the wire.
"""

from __future__ import annotations

from enum import Enum
from typing import Optional

from pydantic import BaseModel, ConfigDict, field_validator

from broker.schemas.account_schema import MarketTypeEnum, clean_gateway

# Length of the columns that keep a worker's free text: ``comment`` and
# ``reject_reason`` of ``trades``, ``reject_reason`` of
# ``broadcast_message_workers`` and ``account_name`` of ``accounts``.
WORKER_TEXT_MAX_LENGTH = 255


class PositionEventType(str, Enum):
  """Whether this NATS TRADE event represents a newly opened position or an update to an existing one."""

  CREATED = "CREATED"
  UPDATED = "UPDATED"


class PositionEvent(BaseModel):
  """Wire payload published by a worker on the NATS TRADE subject whenever a position row is created or updated."""

  model_config = ConfigDict(use_enum_values=True)

  event: PositionEventType
  market: MarketTypeEnum
  strategy: str
  strategy_code: Optional[str] = None

  id: int
  signal_id: Optional[str] = None
  ref_source_id: str
  ref_id: str

  symbol: str
  action: str
  volume: float
  sl: Optional[float] = None
  tp1: Optional[float] = None
  tp2: Optional[float] = None
  tp: Optional[float] = None
  risk_percent: float = 0.0
  opened_price: float
  closed_price: Optional[float] = None
  status: str
  # Why the worker refused to execute the order when ``status`` is ``REJECTED``
  # — e.g. its MAX ORDER limit was reached, or it already holds an open
  # position for that symbol/strategy and cannot take the broker's new SIGNAL.
  # Persisted onto the trade row.
  reject_reason: Optional[str] = None
  gateway_return_code: Optional[int] = None
  comment: Optional[str] = None
  message: Optional[str] = None
  created_at: Optional[str] = None
  updated_at: Optional[str] = None
  sync_status: Optional[str] = None
  sync_time: Optional[str] = None

  # Account snapshot — required to create a Trade record on the broker.
  account_leverage: Optional[int] = None
  exit_reason: Optional[str] = None
  realized_pnl: Optional[float] = None
  account_balance: Optional[float] = None
  account_id: str
  account_name: Optional[str] = None
  # Exchange/gateway the account trades through (e.g. MT5, BINANCE). Upserted
  # onto the accounts row so the broker can address the worker as
  # <market>-<gateway>-<account_id> on the SYSTEM subject.
  gateway: Optional[str] = None

  _clean_gateway = field_validator("gateway")(clean_gateway)

  @field_validator("comment", "reject_reason", "account_name")
  @classmethod
  def _cut_to_column(cls, text: str | None) -> str | None:
    """Cut free text to what its column holds, marked with a closing ``…``.

    Postgres refuses the whole row over one character too many, so the end of a
    sentence would cost the report. Identifiers are left alone: cut, two of them
    could become one.
    """
    if text is None or len(text) <= WORKER_TEXT_MAX_LENGTH:
      return text
    return text[: WORKER_TEXT_MAX_LENGTH - 1] + "…"
