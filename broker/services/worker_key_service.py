"""
broker/services/worker_key_service.py — who may connect as a worker, and what
each of them is sent.

One key per worker, issued and revoked by the operator from Telegram. The
``worker_keys`` table is the record; the NATS server's login list
(``nats_user_directory.py``) is derived from it.

**A key speaks for one account.** A worker states its account number itself, so
without a check any key could report trades for somebody else's. The first
handshake ties the key to the account it names (:meth:`authorize`), and every
later handshake and trade report has to name the same one.

**The broker picks the strategies.** A worker does not subscribe to strategies:
it listens on its own subject and the broker sends each signal to the workers
whose key allows that strategy (:meth:`signal_recipients`). Changing the list is
therefore a database write plus a notice to the worker. Its login, its
connection and its open positions are untouched, and none at all is a valid
list: the worker stays connected and is sent no entries. A key that allows every
strategy means every strategy of its own market (:meth:`may_open`), and one that
is not tied to an account yet is sent nothing.

**A position is always followed to its close.** Taking a strategy away stops
new entries. While the account still has a position open on it, the TP/SL/FLAT
signals keep coming, or that position would be left with nobody to close it. The
worker says itself which positions it has, so it could claim one on a strategy it
was never given: the first report of a position counts only if the key allowed
its strategy at the time (:meth:`may_follow`).

**Only while ``NATS_USER`` is set.** With the shared token there are no logins.
Keys can still be issued, which is how an operator prepares every worker before
switching; they start to count at the first start with ``NATS_USER=broker``.

The active keys are also held in memory: a signal or a FLAT must find its
workers without a query that can fail. One broker process writes them, so the
copy is refreshed on every change made here.
"""

from __future__ import annotations

import asyncio
import html
import re
import time
import uuid
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Awaitable, Callable, Iterable, Sequence

import bcrypt

from broker.constants import CRYPTO_ALLOWED_SYMBOL_KEY
from broker.db.models import WorkerKey
from broker.helpers import emoji_constants as em
from broker.helpers.signal_helper import (
  crypto_symbols,
  is_crypto_symbol,
  is_entry_action,
)
from broker.interfaces import (
  Notifier,
  SettingRepository,
  TradeRepository,
  WorkerKeyRepository,
)
from broker.logger import get_logger
from broker.nats import is_reserved_subject
from broker.schemas.account_schema import (
  GATEWAYS_BY_MARKET,
  MarketTypeEnum,
  compose_worker_id,
)
from broker.schemas.core import SignalActionEnum
from broker.services.nats_user_directory import (
  SYSTEM_LOGIN,
  NatsDirectoryError,
  NatsUserDirectory,
)
from broker.settings import settings

log = get_logger(__name__)

WORKER_NAME_PATTERN = re.compile(r"[a-z0-9][a-z0-9_-]{1,31}")
RESERVED_LOGINS = frozenset({"broker", "engine", SYSTEM_LOGIN})

# A strategy name as it may appear in a list typed by the operator.
STRATEGY_NAME_PATTERN = re.compile(r"[^\s,*>]{1,100}")

# The lowest bcrypt accepts. A cost factor slows down guessing a password a
# person chose; a key is 122 random bits and cannot be guessed at any cost. The
# server, on the other hand, checks a hash for every open connection on every
# reload, and does nothing else meanwhile.
BCRYPT_ROUNDS = 4

# How often a login list the server has not taken yet is offered to it again.
RECONCILE_INTERVAL_SECONDS = 60.0

# A refused worker may try again forever, under any account number it likes. One
# notice per key in this time is enough to act on.
REFUSAL_NOTICE_INTERVAL_SECONDS = 3600.0

# How long after a strategy is taken away a position on it may still be reported
# for the first time. Longer than any delivery takes while the worker is up.
LATE_REPORT_SECONDS = 3600.0
EVERY_STRATEGY = "*"

# What a worker files a position under that somebody opened by hand. No signal
# carries it, so there are no exits to miss.
MANUAL_STRATEGY = "MANUAL"

# What the account columns hold.
MAX_ACCOUNT_ID_LENGTH = 50

# A worker holds two connections, one to listen and one to publish.
CONNECTIONS_PER_WORKER = 2


# (key, new strategies, strategies the worker still handles)
StrategyAnnouncer = Callable[
  [WorkerKey, list[str] | None, list[str] | None], Awaitable[None]
]


class WorkerKeyError(ValueError):
  """The request cannot be carried out; the message is for the operator."""


class WorkerKeyConflict(WorkerKeyError):
  """A worker with this name already has a key."""


class WorkerStatusEnum(str, Enum):
  ONLINE = "online"
  OFFLINE = "offline"
  UNACTIVATED = "unactivated"
  # The server could not be asked, or runs on the shared token.
  UNKNOWN = "unknown"


class AuthorizationEnum(str, Enum):
  """Whether a key may speak for the account it named."""

  OK = "ok"
  UNKNOWN_KEY = "unknown_key"
  OTHER_ACCOUNT = "other_account"
  ACCOUNT_TAKEN = "account_taken"


@dataclass(frozen=True)
class IssuedKey:
  row: WorkerKey
  key: str


@dataclass(frozen=True)
class WorkerKeyView:
  """One active key with what the server and the trades table say about it."""

  row: WorkerKey
  status: WorkerStatusEnum
  connections: int
  # The strategy of each open position, so its length is how many are open.
  open_strategies: tuple[str, ...]
  # Those among them that bring no exits: the key did not allow the strategy when
  # the position was reported.
  unfollowed_strategies: tuple[str, ...] = ()

  @property
  def shared_key_suspected(self) -> bool:
    return self.connections > CONNECTIONS_PER_WORKER


@dataclass(frozen=True)
class RevokeResult:
  names: tuple[str, ...]
  # False when the server has not dropped them yet; ``problem`` says why.
  disconnected: bool
  problem: str | None = None


def parse_strategies(names: Iterable[str]) -> list[str]:
  """Validate a strategy list typed by the operator, keeping its order."""
  strategies: list[str] = []
  for raw in names:
    name = raw.strip()
    if not name:
      continue
    if not STRATEGY_NAME_PATTERN.fullmatch(name):
      raise WorkerKeyError(f"'{name}' is not a strategy name")
    if is_reserved_subject(name):
      raise WorkerKeyError(f"'{name}' is a system subject, not a strategy")
    if name not in strategies:
      strategies.append(name)
  return strategies


def _is_account(market: str, gateway: str, account_id: str) -> bool:
  """Whether this can be an account at all.

  The gateway has to be one that exists. Accounts are looked up by the joined
  ``<market>-<gateway>-<account_id>``, so a made-up gateway with a dash in it
  could be joined into the id of somebody else's account.
  """
  try:
    gateways = GATEWAYS_BY_MARKET.get(MarketTypeEnum(market), [])
  except ValueError:
    return False
  return gateway in gateways and 0 < len(account_id) <= MAX_ACCOUNT_ID_LENGTH


def _late_until(stamp: str) -> datetime:
  return datetime.fromisoformat(stamp) + timedelta(seconds=LATE_REPORT_SECONDS)


def _removed_strategies(
  row: WorkerKey, strategies: list[str] | None, now: datetime
) -> dict[str, str]:
  """``removed_strategies`` once *row*'s list has become *strategies*."""
  removed = {
    name: stamp
    for name, stamp in (row.removed_strategies or {}).items()
    if _late_until(stamp) > now
  }
  if strategies is None:
    return removed
  if row.strategies is None:
    return {**removed, EVERY_STRATEGY: now.isoformat()}
  gone = [name for name in row.strategies if name not in strategies]
  return {**removed, **dict.fromkeys(gone, now.isoformat())}


def key_worker_id(row: WorkerKey) -> str | None:
  """The ``<market>-<gateway>-<account_id>`` this key is tied to, if any."""
  if row.account_id is None:
    return None
  return compose_worker_id(row.market, row.gateway, row.account_id)


class WorkerKeyService:
  """Issues, lists, changes and revokes worker keys."""

  def __init__(
    self,
    repository: WorkerKeyRepository,
    trade_repository: TradeRepository,
    setting_repository: SettingRepository,
    notifier: Notifier,
    directory: NatsUserDirectory | None = None,
    enabled: bool | None = None,
  ) -> None:
    self._repo = repository
    self._trades = trade_repository
    self._settings = setting_repository
    self._notifier = notifier
    self._directory = directory or NatsUserDirectory()
    self.enabled = settings.nats.has_logins if enabled is None else enabled
    # Every change goes through this lock, so two of them never render the
    # login list from different snapshots.
    self._lock = asyncio.Lock()
    self._active: dict[str, WorkerKey] = {}
    self._crypto_symbols: frozenset[str] = frozenset()
    # The open positions as last read: worker id → the strategy of each.
    self._held: dict[str, list[str]] = {}
    # True until the server has confirmed the current list.
    self._reload_due = True
    self._task: asyncio.Task[None] | None = None
    # When each key's last refusal was reported, and its last unfollowed position.
    self._refusal_reported_at: dict[str, float] = {}
    self._unfollowed_reported_at: dict[str, float] = {}

  # ── lifecycle ──────────────────────────────────────────────────────

  async def start(self) -> None:
    """Load the keys and bring the server's list in line with them."""
    if not self.enabled:
      return
    async with self._lock:
      await self._refresh()
      try:
        await self._sync_server()
      except (NatsDirectoryError, OSError) as exc:
        # The server still has the list it started with. Signals keep flowing
        # to those workers, and the loop below tries again.
        log.error("Worker login list not applied at startup: %s", exc)
    await self._try_open_strategies()
    self._task = asyncio.create_task(self._reconcile_loop(), name="worker-key-sync")

  async def stop(self) -> None:
    if self._task is not None:
      self._task.cancel()
      try:
        await self._task
      except asyncio.CancelledError:
        pass
      self._task = None
    await self._directory.close()

  async def _reconcile_loop(self) -> None:
    while True:
      await asyncio.sleep(RECONCILE_INTERVAL_SECONDS)
      try:
        async with self._lock:
          await self._refresh()
          await self._sync_server()
      except asyncio.CancelledError:
        raise
      except Exception as exc:
        log.error("Worker login list still not applied: %s", exc)
      await self._try_open_strategies()

  async def _read_open_strategies(self) -> dict[str, list[str]]:
    self._held = await self._trades.list_open_strategies(followed_only=True)
    return self._held

  async def _try_open_strategies(self) -> None:
    """Keep the last known positions fresh, for when they cannot be read."""
    try:
      await self._read_open_strategies()
    except Exception as exc:
      log.warning("Open positions unreadable: %s", exc)

  async def _refresh(self) -> None:
    self._active = {row.name: row for row in await self._repo.list_active()}
    try:
      raw = await self._settings.get_strict(CRYPTO_ALLOWED_SYMBOL_KEY)
    except Exception as exc:
      # The list read before still tells the markets apart, and a revoke must
      # not fail over it.
      log.warning("Crypto symbols unreadable, keeping the last list: %s", exc)
    else:
      self._crypto_symbols = crypto_symbols(raw)

  async def _sync_server(self) -> None:
    """Write the login list and have the server apply it, if either is due."""
    if not self.enabled:
      return
    if self._directory.write(self._active.values()):
      self._reload_due = True
    if self._reload_due:
      await self._directory.reload()
      self._reload_due = False
      log.info("NATS applied the login list: %d worker(s)", len(self._active))

  # ── the operator's side ────────────────────────────────────────────

  async def issue(self, name: str, strategies: list[str] | None) -> IssuedKey:
    """Create a key. *strategies* ``None`` is every strategy, ``[]`` is none.

    The key is in the return value and nowhere else afterwards. One the server
    did not accept is withdrawn, so an operator is never handed a dead key.
    """
    name = name.strip()
    if not WORKER_NAME_PATTERN.fullmatch(name):
      raise WorkerKeyError(
        "A worker name is 2-32 characters: a-z, 0-9, _ and -, "
        "starting with a letter or a digit"
      )
    if name in RESERVED_LOGINS:
      raise WorkerKeyError(f"'{name}' is one of the broker's own logins")
    if strategies is not None:
      strategies = parse_strategies(strategies)

    key = str(uuid.uuid4())
    key_hash = bcrypt.hashpw(key.encode(), bcrypt.gensalt(BCRYPT_ROUNDS)).decode()
    async with self._lock:
      row = await self._repo.create(
        name=name, key_hash=key_hash, key_last4=key[-4:], strategies=strategies
      )
      if row is None:
        raise WorkerKeyConflict(f"'{name}' already has a key. Revoke it first")
      try:
        await self._refresh()
        await self._sync_server()
      except Exception:
        await self._withdraw(row)
        raise
    log.info("Worker key issued name=%s last4=%s", name, row.key_last4)
    return IssuedKey(row=row, key=key)

  async def _withdraw(self, row: WorkerKey) -> None:
    await self._repo.delete(row.id)
    self._active.pop(row.name, None)
    # The server may or may not have read the longer list; offer it the shorter
    # one until it answers.
    self._reload_due = True
    try:
      await self._sync_server()
    except Exception as exc:
      log.warning("Worker login list to be re-applied: %s", exc)

  async def set_strategies(
    self,
    name: str,
    strategies: list[str] | None,
    announce: StrategyAnnouncer | None = None,
  ) -> WorkerKey:
    """Change what a worker is sent, from the next signal on.

    *announce* tells the worker: it is given the key, the new list, and every
    strategy the worker still handles (:meth:`followed_strategies`). It runs
    after the change is stored and before it takes effect, so the first signal
    of a new strategy finds a worker that already has its magic number. A worker
    that could not be told is told at its next handshake.
    """
    if strategies is not None:
      strategies = parse_strategies(strategies)
    async with self._lock:
      await self._refresh()
      row = self._active.get(name)
      if row is None:
        raise WorkerKeyError(f"No active key named '{name}'")
      if row.account_id is not None and row.strategies != []:
        # What it was allowed until now it keeps following, however its positions
        # were booked when they were reported.
        await self._trades.follow_open(
          market=row.market,
          gateway=row.gateway,
          account_id=row.account_id,
          strategies=row.strategies,
        )
      removed = _removed_strategies(row, strategies, datetime.now(timezone.utc))
      if not await self._repo.set_strategies(row.id, strategies, removed):
        raise WorkerKeyError(f"No active key named '{name}'")
      if announce is not None and self.enabled and row.account_id is not None:
        try:
          followed = await self._followed(row, strategies)
          await announce(row, strategies, followed)
        except Exception as exc:
          log.warning("Could not tell %s its new strategies: %s", name, exc)
      await self._refresh()
    log.info("Worker strategies changed name=%s strategies=%s", name, strategies)
    return self._active[name]

  async def announce_all(self, announce: StrategyAnnouncer) -> list[str]:
    """Send every worker its strategies again, after their magic numbers changed.

    Returns the names of those that could not be told. A worker that is offline
    is not one of them: its next handshake carries the same.
    """
    if not self.enabled:
      return []
    failed = []
    async with self._lock:
      for row in self._active.values():
        if row.account_id is None:
          continue
        try:
          await announce(row, row.strategies, await self._followed(row, row.strategies))
        except Exception as exc:
          log.error("Could not send %s its magic numbers: %s", row.name, exc)
          failed.append(row.name)
    return failed

  async def find(self, selector: str) -> list[WorkerKey]:
    """Active keys matching *selector*: ``all``, a name, a full key or its last
    four characters."""
    selector = selector.strip()
    rows = await self._repo.list_active()
    if selector.lower() == "all":
      return rows
    by_name = [row for row in rows if row.name == selector]
    if by_name:
      return by_name
    lowered = selector.lower()
    if len(lowered) == 4:
      return [row for row in rows if row.key_last4 == lowered]
    try:
      key = str(uuid.UUID(lowered)).encode()
    except ValueError:
      return []
    return [
      row
      for row in rows
      if row.key_last4 == lowered[-4:] and bcrypt.checkpw(key, row.key_hash.encode())
    ]

  async def revoke(self, key_ids: Sequence[uuid.UUID]) -> RevokeResult:
    """Withdraw keys and cut their connections.

    The database comes first: whatever happens next, the key is dead as far as
    the broker is concerned and the server is told again until it agrees.
    """
    async with self._lock:
      await self._refresh()
      wanted = set(key_ids)
      names = tuple(row.name for row in self._active.values() if row.id in wanted)
      await self._repo.revoke(list(wanted))
      await self._refresh()
      if not self.enabled:
        return RevokeResult(names=names, disconnected=True)
      try:
        await self._sync_server()
      except Exception as exc:
        log.error("Revoked %s but NATS still lets them in: %s", names, exc)
        return RevokeResult(names=names, disconnected=False, problem=str(exc))
    log.info("Worker keys revoked names=%s", names)
    return RevokeResult(names=names, disconnected=True)

  async def describe(self, rows: Sequence[WorkerKey]) -> list[WorkerKeyView]:
    """Add connection status and open positions to *rows*."""
    counts = None
    if self.enabled:
      try:
        counts = await self._directory.connection_counts()
      except NatsDirectoryError as exc:
        log.warning("Worker connections unknown: %s", exc)
    open_strategies = await self._trades.list_open_strategies()
    followed = await self._read_open_strategies()
    views = []
    for row in rows:
      held = open_strategies.get(key_worker_id(row), [])
      unfollowed = Counter(name for name in held if name != MANUAL_STRATEGY)
      unfollowed -= Counter(followed.get(key_worker_id(row), []))
      connections = counts[row.name] if counts is not None else 0
      if connections:
        status = WorkerStatusEnum.ONLINE
      elif row.activated_at is None:
        status = WorkerStatusEnum.UNACTIVATED
      elif counts is None:
        status = WorkerStatusEnum.UNKNOWN
      else:
        status = WorkerStatusEnum.OFFLINE
      views.append(
        WorkerKeyView(
          row=row,
          status=status,
          connections=connections,
          open_strategies=tuple(held),
          unfollowed_strategies=tuple(
            name
            for name in unfollowed.elements()
            if row.strategies is not None and name not in row.strategies
          ),
        )
      )
    return views

  async def list_views(self) -> list[WorkerKeyView]:
    return await self.describe(await self._repo.list_active())

  # ── the workers' side ──────────────────────────────────────────────

  async def authorize(
    self,
    name: str,
    *,
    market: str,
    gateway: str,
    account_id: str,
    sent_at: datetime | None = None,
  ) -> AuthorizationEnum:
    """Whether the key *name* may speak for this account, tying it on first use.

    *sent_at* is when the message was stored. A report that waited in JetStream
    while its key was revoked, or revoked and issued again, still counts: the
    worker was entitled to it when it was sent.
    """
    worker_id = compose_worker_id(market, gateway, account_id)
    rows = await self._repo.list_by_name(name)
    active = next((row for row in rows if row.revoked_at is None), None)
    if active is not None and key_worker_id(active) == worker_id:
      return AuthorizationEnum.OK
    if sent_at is not None and any(
      row.revoked_at is not None
      and sent_at <= row.revoked_at
      and key_worker_id(row) == worker_id
      for row in rows
    ):
      return AuthorizationEnum.OK
    if active is None:
      return AuthorizationEnum.UNKNOWN_KEY
    if not _is_account(market, gateway, account_id):
      await self._report_refusal(active, worker_id, "there is no such account")
      return AuthorizationEnum.OTHER_ACCOUNT
    if active.account_id is not None:
      await self._report_refusal(active, worker_id, "it belongs to another account")
      return AuthorizationEnum.OTHER_ACCOUNT

    async with self._lock:
      bound = await self._repo.bind_account(
        active.id, market=market, gateway=gateway, account_id=account_id
      )
      await self._refresh()
    if not bound:
      current = self._active.get(name)
      if current is not None and key_worker_id(current) == worker_id:
        # The worker's handshake and its first report raced for the same tie.
        return AuthorizationEnum.OK
      await self._report_refusal(
        active, worker_id, "that account already has another key"
      )
      return AuthorizationEnum.ACCOUNT_TAKEN
    log.info("Worker key activated name=%s account=%s", name, worker_id)
    await self._notifier.send_message(
      f"{em.PLUG} <b>Worker key activated</b>\n"
      f"Worker: <code>{name}</code> (…{active.key_last4})\n"
      f"Account: <code>{html.escape(worker_id)}</code>\n"
      "The key now works for this account only. Not yours? "
      f"<code>/admin_worker_revoke {name}</code>"
    )
    return AuthorizationEnum.OK

  async def may_report(self, name: str, **account) -> bool:
    """Whether a trade report sent under *name* may be applied."""
    return await self.authorize(name, **account) is AuthorizationEnum.OK

  async def may_follow(
    self,
    name: str,
    *,
    strategy: str,
    symbol: str,
    sent_at: datetime | None = None,
  ) -> bool:
    """Whether a position reported for the first time by *name* brings the exits
    of *strategy* to it.

    Only if the key allows the strategy, or did until shortly before the report
    was sent: a fill can cross the operator's change on the way. *sent_at* is
    when the message was stored, never a time the worker wrote. Raises when the
    keys cannot be read.
    """
    sent_at = sent_at or datetime.now(timezone.utc)
    rows = await self._repo.list_by_name(name)
    # The key it was sent under: one revoked since then, or the active one.
    then = [row for row in rows if row.revoked_at and sent_at <= row.revoked_at]
    row = min(then, key=lambda row: row.revoked_at, default=None) or next(
      (row for row in rows if row.revoked_at is None), None
    )
    if row is None:
      return False
    if self._permits(row, row.strategies, strategy, symbol):
      return True
    removed = row.removed_strategies or {}
    return (strategy in removed and sent_at <= _late_until(removed[strategy])) or (
      EVERY_STRATEGY in removed
      and sent_at <= _late_until(removed[EVERY_STRATEGY])
      and self._permits(row, None, strategy, symbol)
    )

  async def report_unfollowed(self, name: str, strategy: str, symbol: str) -> None:
    """Tell the operator of an open position whose exits its worker does not get.
    It may be made up, or real and then in need of a hand."""
    if strategy == MANUAL_STRATEGY or self.may_open(name, strategy, symbol):
      # Without exits by nature, or allowed again by now, so that they arrive.
      return
    log.warning(
      "Worker %s holds a position on %r (%r), which its key does not allow: its "
      "exits are not sent",
      name,
      strategy[:100],
      symbol[:50],
    )
    now = time.monotonic()
    reported_at = self._unfollowed_reported_at.get(name)
    if reported_at is not None and now - reported_at < REFUSAL_NOTICE_INTERVAL_SECONDS:
      return
    self._unfollowed_reported_at[name] = now
    await self._notifier.send_message(
      f"{em.BLOCKED} <b>Position without exits</b>\n"
      f"Worker: <code>{name}</code>\n"
      f"Position: <code>{html.escape(symbol[:50])}</code> on "
      f"<code>{html.escape(strategy[:100])}</code>, a strategy its key does not "
      "allow.\n"
      "It gets no TP, SL or FLAT for it. Real? Add the strategy with "
      f"<code>/admin_worker_strategies {name}</code>, or close the position by "
      "hand. Not real? Then the worker is claiming signals it was not given."
    )

  async def _report_refusal(self, row: WorkerKey, worker_id: str, why: str) -> None:
    # The worker wrote this id: shortened for the log, escaped for the chat.
    claimed = worker_id[:100]
    log.warning("Worker key %s refused for account %r: %s", row.name, claimed, why)
    now = time.monotonic()
    reported_at = self._refusal_reported_at.get(row.name)
    if reported_at is not None and now - reported_at < REFUSAL_NOTICE_INTERVAL_SECONDS:
      return
    self._refusal_reported_at[row.name] = now
    await self._notifier.send_message(
      f"{em.BLOCKED} <b>Worker refused</b>\n"
      f"Worker: <code>{row.name}</code> (…{row.key_last4})\n"
      f"Tried account: <code>{html.escape(claimed)}</code>\n"
      f"Reason: {why}."
    )

  async def touch(self, name: str) -> None:
    """Note a handshake. Bookkeeping: it must not cost the worker its answer."""
    row = self._active.get(name)
    if row is None:
      return
    try:
      await self._repo.touch(row.id)
    except Exception as exc:
      log.warning("Could not record the connection of %s: %s", name, exc)

  def unchanged(self) -> asyncio.Lock:
    """``async with`` this, no key, strategy or magic number pushed by this
    service changes meanwhile.

    A handshake reads its answer and sends it inside, so a change is either in
    the answer or pushed after it, never pushed first and then undone by an
    older answer. :meth:`authorize` takes the same lock and stays outside.
    """
    return self._lock

  def strategies_of(self, name: str) -> list[str] | None:
    """What the key allows: ``None`` is everything, ``[]`` nothing."""
    row = self._active.get(name)
    return [] if row is None else row.strategies

  async def followed_strategies(self, name: str) -> list[str] | None:
    """The allowed strategies plus those the account has a position open on."""
    row = self._active.get(name)
    return [] if row is None else await self._followed(row, row.strategies)

  async def _followed(
    self, row: WorkerKey, strategies: list[str] | None
  ) -> list[str] | None:
    held = (await self._read_open_strategies()).get(key_worker_id(row), ())
    if strategies is None:
      return None
    return list(dict.fromkeys([*strategies, *held]))

  def login_of(self, worker_id: str) -> str | None:
    """The login of the worker trading this account, or ``None``."""
    return next(
      (row.name for row in self._active.values() if key_worker_id(row) == worker_id),
      None,
    )

  def may_open(self, name: str, strategy: str, symbol: str) -> bool:
    """Whether the worker *name* is to open positions on this signal.

    A strategy named by the operator is sent whatever its symbol. "Every
    strategy" stops at the worker's own market: a crypto worker would take
    ``XAUUSD`` for ``XAUUSDT`` and trade it. A key without an account belongs to
    a worker that was never accepted, and gets nothing.
    """
    row = self._active.get(name)
    if row is None or row.account_id is None:
      return False
    return self._permits(row, row.strategies, strategy, symbol)

  def _permits(
    self, row: WorkerKey, strategies: list[str] | None, strategy: str, symbol: str
  ) -> bool:
    if strategies is not None:
      return strategy in strategies
    trades_crypto = row.market == MarketTypeEnum.CRYPTO.value
    return trades_crypto == is_crypto_symbol(symbol, self._crypto_symbols)

  def may_receive(
    self, name: str, strategy: str, action: SignalActionEnum | str, symbol: str
  ) -> bool:
    """Whether the worker *name* is sent this signal: one it may open a position
    on, or the exit of a strategy its account holds one on.

    Never more than that. An exit is not harmless to a worker without the
    position: on an exchange, a FLAT that finds nothing of its strategy closes
    whatever is open on the symbol.
    """
    if self.may_open(name, strategy, symbol):
      return True
    row = self._active.get(name)
    if row is None or row.account_id is None or is_entry_action(action):
      return False
    return strategy in self._held.get(key_worker_id(row), ())

  async def signal_recipients(
    self, strategy: str, action: SignalActionEnum | str, symbol: str
  ) -> list[str]:
    """Logins a signal goes to (:meth:`may_receive`).

    When the open positions cannot be read, the last ones that could be stand
    in: they are at most a minute old, and removing a strategy reads them anew.
    """
    opening = [name for name in self._active if self.may_open(name, strategy, symbol)]
    if is_entry_action(action) or len(opening) == len(self._active):
      return opening
    try:
      await self._read_open_strategies()
    except Exception as exc:
      log.error("Open positions unreadable, using the last known: %s", exc)
    return [
      name for name in self._active if self.may_receive(name, strategy, action, symbol)
    ]
