from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import NamedTuple, Protocol, runtime_checkable

from broker.db.models import (
  Account,
  BroadcastMessage,
  BroadcastMessageChat,
  BroadcastMessageLog,
  BroadcastMessageWorker,
  Signal,
  Trade,
  WorkerKey,
)
from broker.schemas.account_schema import AccountLinkSummary, MarketTypeEnum
from broker.schemas.core import (
  BotPlatformTypeEnum,
  BroadcastAudienceEnum,
  BroadcastStatusEnum,
  BroadcastTelegramStateEnum,
  SignalActionEnum,
  SignalStatusEnum,
)
from broker.schemas.trade_event_schema import PositionEvent
from broker.schemas.trade_schema import TradeCard, TradeStatusEnum
from broker.schemas.webhook_schema import WebhookPayload


@dataclass(frozen=True)
class BroadcastCycleView:
  """Everything the dispatcher needs to render and deliver one cycle.

  Loaded in a single call so the message body, the chats it goes to and the
  worker table inside it all come from the same database snapshot — rendering
  from three separately-timed reads could show a worker row that the body's
  own state does not know about yet.
  """

  message: BroadcastMessage
  chats: list[BroadcastMessageChat] = field(default_factory=list)
  workers: list[BroadcastMessageWorker] = field(default_factory=list)


class DueNotice(NamedTuple):
  """A public reply notice to delete from Telegram."""

  id: uuid.UUID
  chat_id: str
  message_id: str


@dataclass(frozen=True)
class TelegramMessageCount:
  """What one status still shows in full in the *public* broadcast chats.

  Public only, because that is all a collapse ever touches: the private chats
  keep the whole trade (see
  :func:`broker.domain.broadcast_expiry.is_collapsible_chat`).
  """

  #: Cycles with at least one public message that still shows the whole trade.
  trades: int = 0
  #: Such messages, over every public chat. The reply notices are not counted:
  #: they stay in the chat whatever happens to the message they hang under.
  messages: int = 0
  #: Chats whose message is probably posted, but with no id to edit it by.
  unconfirmed: int = 0


@runtime_checkable
class SignalRepository(Protocol):
  """Persists inbound TradingView webhook signals."""

  async def log_signal(
    self,
    payload: WebhookPayload,
    *,
    delivery_key: str | None = None,
    attempts: int | None = None,
    status: SignalStatusEnum = SignalStatusEnum.QUEUED,
  ) -> str | None: ...

  async def cycle_entry_was_rejected(
    self, *, strategy: str, signal_uxid: str | None
  ) -> bool: ...

  async def cycle_exited_since(
    self, *, strategy: str, signal_uxid: str, symbol: str, since: datetime
  ) -> bool: ...

  async def list_owed_exits(self, strategy: str) -> list[Signal]: ...

  async def get_by_delivery_key(self, delivery_key: str) -> Signal | None: ...

  async def get_by_idempotency_key(self, idempotency_key: str) -> Signal | None: ...

  async def mark_failed(self, signal_id: str) -> bool: ...

  async def mark_published(self, signal_id: str) -> bool: ...

  async def mark_broadcast_recorded(self, signal_id: str) -> bool: ...

  async def get_by_id(
    self, signal_id: str, *, raise_on_error: bool = False
  ) -> Signal | None: ...

  async def record_attempt_failure(self, signal_id: str) -> Signal | None: ...

  async def list_retryable(self, retry_interval_seconds: int) -> list[Signal]: ...

  async def list_recent_by_strategies(
    self, strategies: list[str] | None, since_seconds: int
  ) -> list[dict]: ...


@runtime_checkable
class SettingRepository(Protocol):
  """Reads and writes broker-level key/value settings."""

  async def get(self, key: str) -> str | None: ...

  async def get_strict(self, key: str) -> str | None: ...

  async def get_many(self, keys: list[str]) -> dict[str, str]: ...

  async def get_many_strict(self, keys: list[str]) -> dict[str, str]: ...

  async def set(self, key: str, value: str) -> bool: ...


@runtime_checkable
class AccountRepository(Protocol):
  """Reads trading accounts known to the broker, and records the market/gateway
  a worker announces on connect."""

  async def upsert_gateway(
    self, account_id: str, market: MarketTypeEnum, gateway: str
  ) -> None: ...

  async def create_account(
    self,
    account_id: str,
    market: MarketTypeEnum,
    gateway: str,
    account_name: str | None = None,
  ) -> Account | None: ...

  async def get_all(self) -> list[Account]: ...

  async def get_by_market(self, market: MarketTypeEnum) -> list[Account]: ...

  async def get_link_summaries(
    self,
    account_ids: list[uuid.UUID],
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> dict[uuid.UUID, AccountLinkSummary]: ...

  # Bot-user methods take the caller's platform id as ``telegram_user_id: int``
  # because that is what the ``/v1/telegram/*`` endpoints receive. The
  # implementation stores it as a string keyed by ``platform``; see
  # ``AccountBotLink``.
  async def list_by_telegram_user_id(
    self,
    telegram_user_id: int,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> list[Account]: ...

  async def get_active_account(
    self,
    telegram_user_id: int,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> Account | None: ...

  async def set_active_account(
    self,
    telegram_user_id: int,
    account_id: uuid.UUID,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> Account | None: ...

  async def link_telegram(
    self,
    token: uuid.UUID,
    telegram_user_id: int,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> Account | None: ...

  async def admin_link_telegram(
    self,
    account_uuid: uuid.UUID,
    telegram_user_id: int,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> Account | None: ...

  async def unlink_telegram(
    self,
    telegram_user_id: int,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> bool: ...

  async def rotate_link_token(
    self, account_uuid: uuid.UUID
  ) -> tuple[Account, uuid.UUID] | None: ...

  # Per-account settings blob (``accounts.settings``). Read by the
  # WORKER_CONNECTED handshake, written by the bot command that changed one.
  async def get_settings(
    self, account_id: str, market: MarketTypeEnum, gateway: str
  ) -> dict: ...

  async def update_settings(
    self, account_uuid: uuid.UUID, patch: dict
  ) -> dict | None: ...


@runtime_checkable
class TradeBroadcastRepository(Protocol):
  """Per-account opt-in for live trade-card DMs, and recipient lookup."""

  async def subscribe(
    self,
    telegram_user_id: int,
    account_uuid: uuid.UUID,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> bool: ...

  async def unsubscribe(
    self,
    telegram_user_id: int,
    account_uuid: uuid.UUID,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> bool: ...

  async def is_subscribed(
    self,
    telegram_user_id: int,
    account_uuid: uuid.UUID,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> bool: ...

  async def subscribe_all(
    self,
    telegram_user_id: int,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> int | None: ...

  async def unsubscribe_all(
    self,
    telegram_user_id: int,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> int | None: ...

  async def list_broadcast_targets(
    self,
    account_id: str,
    market: MarketTypeEnum | None,
    gateway: str | None,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> list[str]: ...

  # ``None`` means the lookup failed, which is not "nobody has access".
  async def list_users_with_access(
    self,
    account_id: str,
    market: MarketTypeEnum | None,
    gateway: str | None,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> set[str] | None: ...


@runtime_checkable
class BroadcastMessageRepository(Protocol):
  """Stores one Telegram message per signal cycle, the per-chat copies of it,
  the workers that executed it, and the write log that drives delivery.

  The split is deliberate: the first two methods are *writers* (a signal, a
  worker report) that only touch the database, and the rest is what the
  dispatcher uses to turn those durable changes into Telegram edits.
  """

  async def record_event(
    self,
    *,
    strategy: str,
    signal_uxid: str,
    symbol: str,
    timeframe: str | None,
    action: SignalActionEnum,
    event: dict,
  ) -> BroadcastMessage | None: ...

  async def count_open_cycles_without_workers(
    self, *, strategy: str | None = None, symbol: str | None = None
  ) -> int: ...

  async def close_open_cycles(
    self,
    *,
    event: dict,
    strategy: str | None = None,
    symbol: str | None = None,
    account_id: str | None = None,
    market: MarketTypeEnum | None = None,
    gateway: str | None = None,
    single_cycle: bool = False,
  ) -> list[BroadcastMessage]: ...

  async def record_worker_execution(
    self,
    *,
    symbol: str,
    strategy: str,
    signal_uxid: str,
    worker_id: str,
    account_id: str,
    market: MarketTypeEnum | None,
    gateway: str | None,
    latest_status: TradeStatusEnum,
    latest_action: str | None = None,
    reject_reason: str | None = None,
    event_at: datetime | None = None,
    closed_price: float | None = None,
  ) -> BroadcastMessage | None: ...

  async def claim_pending_logs(
    self, broadcast_message_id: uuid.UUID, *, max_attempts: int
  ) -> list[BroadcastMessageLog]: ...

  async def finish_logs(
    self,
    log_ids: list[uuid.UUID],
    *,
    delivered: bool,
    error: str | None = None,
    max_attempts: int | None = None,
  ) -> bool: ...

  async def defer_logs(self, log_ids: list[uuid.UUID], *, reason: str) -> bool: ...

  async def list_cycles_with_pending_logs(
    self, *, max_attempts: int, stale_after_seconds: int, limit: int = 50
  ) -> list[uuid.UUID]: ...

  async def reclaim_stale_logs(self, *, stale_after_seconds: int) -> int: ...

  async def load_cycle(
    self, broadcast_message_id: uuid.UUID
  ) -> BroadcastCycleView | None: ...

  async def find_cycle_by_uxid(self, signal_uxid: str) -> BroadcastCycleView | None: ...

  async def find_cycle_id(
    self, *, symbol: str, strategy: str, signal_uxid: str
  ) -> uuid.UUID | None: ...

  async def upsert_chat(
    self,
    broadcast_message_id: uuid.UUID,
    *,
    audience: BroadcastAudienceEnum,
    chat_id: str,
    message_id: str | None,
    message: str | None,
    delivered_seq: int | None = None,
    notified_event_count: int | None = None,
    last_error: str | None = None,
    notice_message_ids: list[str] | None = None,
  ) -> bool: ...

  async def list_due_notices(self, *, posted_before: datetime) -> list[DueNotice]: ...

  async def forget_notice(self, notice_id: uuid.UUID) -> None: ...

  async def drop_lapsed_notices(self, *, posted_before: datetime) -> int: ...

  async def mark_broadcast(self, broadcast_message_id: uuid.UUID) -> bool: ...

  async def list_expired_cycle_ids(self, *, now: datetime) -> list[uuid.UUID]: ...

  async def reschedule_expiry(self, *, ttl_seconds: int) -> int | None: ...

  async def mark_chat_collapsed(
    self,
    broadcast_message_id: uuid.UUID,
    *,
    chat_id: str,
    collapsed_at: datetime,
    state: BroadcastTelegramStateEnum,
    message: str,
    event_count: int,
    delivered_seq: int,
  ) -> bool: ...

  async def list_cycle_ids_to_collapse(
    self,
    *,
    statuses: Sequence[BroadcastStatusEnum],
    created_before: datetime | None = None,
    limit: int | None = None,
  ) -> list[uuid.UUID]: ...

  async def mark_cycle_cleaning(
    self, broadcast_message_id: uuid.UUID, *, cleaned_at: datetime
  ) -> bool: ...

  async def mark_chat_message_gone(
    self, broadcast_message_id: uuid.UUID, *, chat_id: str
  ) -> bool: ...

  async def count_full_messages(
    self,
  ) -> dict[BroadcastStatusEnum, TelegramMessageCount]: ...


@runtime_checkable
class TradeNotificationRepository(Protocol):
  """Remembers which Telegram message carries each trade's live card."""

  async def list_for_trade(
    self,
    trade_id: uuid.UUID,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> list[TradeCard]: ...

  async def record(
    self,
    trade_id: uuid.UUID,
    chat_id: str,
    message_id: int,
    status: TradeStatusEnum,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
    result_key: str | None = None,
  ) -> bool: ...

  async def mark_status(
    self, card_id: uuid.UUID, status: TradeStatusEnum, result_key: str | None = None
  ) -> bool: ...

  async def delete(self, card_id: uuid.UUID) -> bool: ...


@runtime_checkable
class TradeRepository(Protocol):
  """Applies position events from workers to the broker's trades table."""

  async def upsert_by_position_event(
    self, event: PositionEvent, *, follow_exits: bool = True
  ) -> Trade | None: ...

  async def list_by_account(
    self,
    account_id: str,
    limit: int,
    offset: int,
    order: str = "desc",
    order_by: str = "updatedAt",
    *,
    market: MarketTypeEnum | None = None,
    gateway: str | None = None,
    telegram_user_id: int | None = None,
  ) -> list[Trade]: ...

  async def list_all_by_account(
    self,
    account_id: str,
    *,
    market: MarketTypeEnum | None,
    gateway: str | None,
    telegram_user_id: int | None,
  ) -> list[Trade]: ...

  async def get_for_telegram_user(
    self,
    trade_id: uuid.UUID,
    telegram_user_id: int,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> Trade | None: ...

  async def count_by_account(
    self,
    account_id: str,
    *,
    market: MarketTypeEnum | None = None,
    gateway: str | None = None,
    telegram_user_id: int | None = None,
  ) -> int: ...

  async def list_open_by_account(
    self,
    account_id: str,
    *,
    market: MarketTypeEnum | None = None,
    gateway: str | None = None,
    telegram_user_id: int | None = None,
  ) -> list[Trade]: ...

  async def list_open_strategies(
    self, *, followed_only: bool = False
  ) -> dict[str, list[str]]: ...

  async def follow_open(
    self,
    *,
    market: str,
    gateway: str,
    account_id: str,
    strategies: list[str] | None,
  ) -> None: ...

  async def list_open_magics(self) -> dict[str, set[str]]: ...

  async def list_distinct_strategies(self) -> list[str]: ...


@runtime_checkable
class WorkerKeyRepository(Protocol):
  """The NATS login of each worker. Every method raises on a database error."""

  async def create(
    self,
    *,
    name: str,
    key_hash: str,
    key_last4: str,
    strategies: list[str] | None,
  ) -> WorkerKey | None: ...

  async def delete(self, key_id: uuid.UUID) -> None: ...

  async def list_active(self) -> list[WorkerKey]: ...

  async def list_by_name(self, name: str) -> list[WorkerKey]: ...

  async def set_strategies(
    self,
    key_id: uuid.UUID,
    strategies: list[str] | None,
    removed: dict[str, str],
  ) -> bool: ...

  async def bind_account(
    self, key_id: uuid.UUID, *, market: str, gateway: str, account_id: str
  ) -> bool: ...

  async def touch(self, key_id: uuid.UUID) -> None: ...

  async def revoke(self, key_ids: list[uuid.UUID]) -> int: ...
