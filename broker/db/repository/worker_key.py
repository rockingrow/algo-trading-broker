"""
broker/db/repository/worker_key.py — the NATS login of each worker
(``SqlAlchemyWorkerKeyRepository``).

Unlike the bookkeeping repositories, nothing here swallows a database error: a
caller that could not read or write a key must not carry on as if it had — a
revoke that failed quietly would leave a stranger connected.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import delete, select, update
from sqlalchemy.exc import IntegrityError

from broker.db.models import WorkerKey
from broker.db.repository import _session


class SqlAlchemyWorkerKeyRepository:
  """Reads and writes ``worker_keys`` rows."""

  async def create(
    self,
    *,
    name: str,
    key_hash: str,
    key_last4: str,
    strategies: Optional[list[str]],
  ) -> Optional[WorkerKey]:
    """Insert an active key; ``None`` when an active one has this name."""
    row = WorkerKey(
      id=uuid.uuid4(),
      name=name,
      key_hash=key_hash,
      key_last4=key_last4,
      strategies=strategies,
    )
    try:
      async with _session.get_session() as session:
        session.add(row)
    except IntegrityError:
      return None
    return row

  async def delete(self, key_id: uuid.UUID) -> None:
    """Remove a key that never reached the NATS server."""
    async with _session.get_session() as session:
      await session.execute(delete(WorkerKey).where(WorkerKey.id == key_id))

  async def list_active(self) -> list[WorkerKey]:
    async with _session.get_session() as session:
      result = await session.execute(
        select(WorkerKey).where(WorkerKey.revoked_at.is_(None)).order_by(WorkerKey.name)
      )
      return list(result.scalars().all())

  async def list_by_name(self, name: str) -> list[WorkerKey]:
    """Every key ever issued under *name*, the active one first."""
    async with _session.get_session() as session:
      result = await session.execute(
        select(WorkerKey)
        .where(WorkerKey.name == name)
        .order_by(WorkerKey.revoked_at.desc().nulls_first())
      )
      return list(result.scalars().all())

  async def set_strategies(
    self,
    key_id: uuid.UUID,
    strategies: Optional[list[str]],
    removed: dict[str, str],
  ) -> bool:
    """Replace an active key's strategy list; ``None`` is every strategy.
    *removed* is what ``removed_strategies`` holds from now on."""
    async with _session.get_session() as session:
      result = await session.execute(
        update(WorkerKey)
        .where(WorkerKey.id == key_id, WorkerKey.revoked_at.is_(None))
        .values(strategies=strategies, removed_strategies=removed)
      )
      return result.rowcount == 1

  async def bind_account(
    self, key_id: uuid.UUID, *, market: str, gateway: str, account_id: str
  ) -> bool:
    """Tie an active, still unbound key to an account.

    ``False`` when it is no longer free to take: bound or revoked meanwhile, or
    the account already has another active key.
    """
    now = datetime.now(timezone.utc)
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          update(WorkerKey)
          .where(
            WorkerKey.id == key_id,
            WorkerKey.account_id.is_(None),
            WorkerKey.revoked_at.is_(None),
          )
          .values(
            market=market, gateway=gateway, account_id=account_id, activated_at=now
          )
        )
        return result.rowcount == 1
    except IntegrityError:
      return False

  async def touch(self, key_id: uuid.UUID) -> None:
    """Record that the key's worker has just connected."""
    async with _session.get_session() as session:
      await session.execute(
        update(WorkerKey)
        .where(WorkerKey.id == key_id)
        .values(last_connected_at=datetime.now(timezone.utc))
      )

  async def revoke(self, key_ids: list[uuid.UUID]) -> int:
    """Revoke the given keys; returns how many were still active."""
    if not key_ids:
      return 0
    async with _session.get_session() as session:
      result = await session.execute(
        update(WorkerKey)
        .where(WorkerKey.id.in_(key_ids), WorkerKey.revoked_at.is_(None))
        .values(revoked_at=datetime.now(timezone.utc))
      )
      return result.rowcount
