"""
broker/schemas/worker_key_schema.py — bodies of ``/admin/worker-keys``.

``strategies`` is the same everywhere: ``null`` is every strategy, those added
later included, and ``[]`` is none.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Optional

from pydantic import BaseModel, Field

from broker.services.worker_key_service import WorkerKeyView, WorkerStatusEnum


class WorkerKeyResponse(BaseModel):
  """One active worker key. The key itself is never here, only its last four
  characters."""

  id: uuid.UUID
  name: str
  key_last4: str
  strategies: Optional[list[str]]
  market: Optional[str]
  gateway: Optional[str]
  account_id: Optional[str]
  status: WorkerStatusEnum
  connections: int
  shared_key_suspected: bool = Field(
    ..., description="More connections than one worker opens: the key is in use twice."
  )
  open_strategies: list[str] = Field(
    ..., description="The strategy of each open position of its account."
  )
  unfollowed_strategies: list[str] = Field(
    ...,
    description=(
      "Those among them that bring it no TP, SL or FLAT: its key did not allow the "
      "strategy when it reported the position."
    ),
  )
  created_at: Optional[datetime]
  activated_at: Optional[datetime]
  last_connected_at: Optional[datetime]

  @classmethod
  def from_view(cls, view: WorkerKeyView) -> "WorkerKeyResponse":
    row = view.row
    return cls(
      id=row.id,
      name=row.name,
      key_last4=row.key_last4,
      strategies=row.strategies,
      market=row.market,
      gateway=row.gateway,
      account_id=row.account_id,
      status=view.status,
      connections=view.connections,
      shared_key_suspected=view.shared_key_suspected,
      open_strategies=list(view.open_strategies),
      unfollowed_strategies=list(view.unfollowed_strategies),
      created_at=row.createdAt,
      activated_at=row.activated_at,
      last_connected_at=row.last_connected_at,
    )


class WorkerKeyListResponse(BaseModel):
  # False while NATS runs on the shared token: keys exist but are not asked for.
  in_force: bool
  workers: list[WorkerKeyResponse]


class IssueWorkerKeyRequest(BaseModel):
  name: str = Field(..., max_length=64)
  # Required, so that "everything" is always something somebody wrote down.
  strategies: Optional[list[str]] = Field(...)


class IssuedWorkerKeyResponse(BaseModel):
  """The only response that ever carries a key."""

  name: str
  key: str
  strategies: Optional[list[str]]
  nats_url: Optional[str] = Field(
    ..., description="Address the worker dials; null when the broker cannot tell."
  )
  in_force: bool


class MatchWorkerKeyRequest(BaseModel):
  selector: str = Field(
    ..., max_length=64, description="A name, a key, its last 4 characters, or `all`."
  )


class WorkerStrategiesRequest(BaseModel):
  strategies: Optional[list[str]] = Field(...)


class RevokeWorkerKeysRequest(BaseModel):
  ids: list[uuid.UUID] = Field(..., min_length=1)


class RevokeWorkerKeysResponse(BaseModel):
  names: list[str]
  # False: revoked, but the NATS server has not cut them off yet.
  disconnected: bool
  problem: Optional[str] = None
