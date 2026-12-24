"""In-memory stand-ins for the worker-key service's collaborators."""

from __future__ import annotations

import uuid
from collections import Counter
from datetime import datetime, timezone

from broker.db.models import WorkerKey
from broker.services.nats_user_directory import NatsDirectoryError
from broker.services.worker_key_service import WorkerKeyService


def _now() -> datetime:
  return datetime.now(timezone.utc)


class FakeKeyRepo:
  """Behaves like the table, its two partial unique indexes included."""

  def __init__(self):
    self.rows: list[WorkerKey] = []

  async def create(self, *, name, key_hash, key_last4, strategies):
    if any(row.name == name and row.revoked_at is None for row in self.rows):
      return None
    row = WorkerKey(
      id=uuid.uuid4(),
      name=name,
      key_hash=key_hash,
      key_last4=key_last4,
      strategies=strategies,
      createdAt=_now(),
    )
    self.rows.append(row)
    return row

  async def delete(self, key_id):
    self.rows = [row for row in self.rows if row.id != key_id]

  async def list_active(self):
    # Copies, as separate sessions return: nobody may lean on shared objects.
    return [_copy(row) for row in self.rows if row.revoked_at is None]

  async def list_by_name(self, name):
    rows = [_copy(row) for row in self.rows if row.name == name]
    return sorted(rows, key=lambda row: row.revoked_at is not None)

  def _active(self, key_id):
    return next(
      (row for row in self.rows if row.id == key_id and row.revoked_at is None), None
    )

  async def set_strategies(self, key_id, strategies, removed):
    row = self._active(key_id)
    if row is None:
      return False
    row.strategies = strategies
    row.removed_strategies = removed
    return True

  async def bind_account(self, key_id, *, market, gateway, account_id):
    row = self._active(key_id)
    account = (market, gateway, account_id)
    taken = any(
      (other.market, other.gateway, other.account_id) == account
      for other in self.rows
      if other.revoked_at is None
    )
    if row is None or row.account_id is not None or taken:
      return False
    row.market, row.gateway, row.account_id = account
    row.activated_at = _now()
    return True

  async def touch(self, key_id):
    self._active(key_id).last_connected_at = _now()

  async def revoke(self, key_ids):
    revoked = [row for key_id in key_ids if (row := self._active(key_id))]
    for row in revoked:
      row.revoked_at = _now()
    return len(revoked)


def _copy(row: WorkerKey) -> WorkerKey:
  return WorkerKey(
    **{column.key: getattr(row, column.key) for column in WorkerKey.__table__.columns}
  )


class FakeDirectory:
  def __init__(self):
    self.logins: list[str] = []
    self.loaded: list[str] = []
    self.fail = False
    self.counts: Counter[str] = Counter()

  def write(self, logins):
    names = [login.name for login in logins]
    changed = names != self.logins
    self.logins = names
    return changed

  async def reload(self):
    if self.fail:
      raise NatsDirectoryError("NATS did not answer RELOAD")
    self.loaded = list(self.logins)

  async def connection_counts(self):
    if self.fail:
      raise NatsDirectoryError("NATS did not answer CONNZ")
    return self.counts

  async def close(self):
    pass


class FakeOpenTrades:
  """Only what the service asks of the trades table."""

  def __init__(self):
    self.held: dict[str, list[str]] = {}
    # Open as well, but reported without a claim to the strategy.
    self.unfollowed: dict[str, list[str]] = {}
    self.kept: list[tuple[str, list[str] | None]] = []
    self.fail = False

  async def list_open_strategies(self, *, followed_only=False):
    if self.fail:
      raise ConnectionError("database unavailable")
    if followed_only:
      return self.held
    accounts = {*self.held, *self.unfollowed}
    return {
      account: self.held.get(account, []) + self.unfollowed.get(account, [])
      for account in accounts
    }

  async def follow_open(self, *, market, gateway, account_id, strategies):
    self.kept.append((f"{market}-{gateway}-{account_id}", strategies))

  async def list_open_magics(self):
    return {}


class FakeSettings:
  """The one setting the service reads."""

  def __init__(self, crypto_symbols: str | None = None):
    self.crypto_symbols = crypto_symbols
    self.fail = False

  async def get_strict(self, key):
    if self.fail:
      raise ConnectionError("database unavailable")
    return self.crypto_symbols


class FakeNotifier:
  def __init__(self):
    self.messages: list[str] = []

  async def send_message(self, text, *args, **kwargs):
    self.messages.append(text)


class World:
  """A service and everything around it, ready to be poked at."""

  def __init__(self, enabled: bool = True):
    self.repo = FakeKeyRepo()
    self.directory = FakeDirectory()
    self.trades = FakeOpenTrades()
    self.settings = FakeSettings()
    self.notifier = FakeNotifier()
    self.service = WorkerKeyService(
      repository=self.repo,
      trade_repository=self.trades,
      setting_repository=self.settings,
      notifier=self.notifier,
      directory=self.directory,
      enabled=enabled,
    )

  async def add(self, name, strategies=None, account=None, market="FOREX") -> str:
    """Issue a key, tied to account *account* when given; returns the key."""
    issued = await self.service.issue(name, strategies)
    if account is not None:
      await self.service.authorize(
        name,
        market=market,
        gateway="MT5" if market == "FOREX" else "BINANCE",
        account_id=account,
      )
    return issued.key
