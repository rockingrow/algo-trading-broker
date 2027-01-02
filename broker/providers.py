"""
broker/providers.py — FastAPI dependency providers.

This is the composition root for the HTTP layer: it wires concrete
implementations to the abstractions that routers and services depend on, so
those modules never import infrastructure directly.
"""

from __future__ import annotations

from fastapi import Depends, HTTPException, Request, status

from broker.db.repository import (
  SqlAlchemyAccountRepository,
  SqlAlchemyBroadcastMessageRepository,
  SqlAlchemySettingRepository,
  SqlAlchemySignalRepository,
  SqlAlchemyTradeBroadcastRepository,
  SqlAlchemyTradeNotificationRepository,
  SqlAlchemyTradeRepository,
)
from broker.interfaces import (
  AccountRepository,
  BroadcastMessageRepository,
  Notifier,
  SettingRepository,
  SignalBroadcaster,
  SignalPublisher,
  SignalRepository,
  TradeBroadcastRepository,
  TradeNotificationRepository,
  TradeRepository,
)
from broker.services.broadcast_clean_service import BroadcastCleanService
from broker.services.broadcast_dispatcher import BroadcastDispatcher
from broker.services.broadcast_service import SignalBroadcastService
from broker.services.chart_service import ChartStore
from broker.services.notification_service import (
  BroadcastNotifier,
  TelegramNotification,
)
from broker.services.prop_stats_service import PropStatsService
from broker.services.signal_lookup_service import SignalLookupService
from broker.services.signal_processing_service import (
  DeferredEnqueuer,
  SignalProcessingService,
)
from broker.services.worker_key_service import WorkerKeyService
from broker.settings import settings


def get_signal_repository() -> SignalRepository:
  return SqlAlchemySignalRepository()


def get_setting_repository() -> SettingRepository:
  return SqlAlchemySettingRepository()


def get_account_repository() -> AccountRepository:
  return SqlAlchemyAccountRepository()


def get_trade_repository() -> TradeRepository:
  return SqlAlchemyTradeRepository()


def get_trade_broadcast_repository() -> TradeBroadcastRepository:
  return SqlAlchemyTradeBroadcastRepository()


def get_trade_notification_repository() -> TradeNotificationRepository:
  return SqlAlchemyTradeNotificationRepository()


def get_broadcast_message_repository() -> BroadcastMessageRepository:
  return SqlAlchemyBroadcastMessageRepository()


def get_signal_lookup(
  setting_repository: SettingRepository = Depends(get_setting_repository),
) -> SignalLookupService:
  """Reads a trade back by its ``signal_uxid``, for ``/signal`` and friends.

  Request-scoped and stateless: it only reads, so it needs none of the locks
  or the single-run state the broadcast services hold on app.state.
  """
  return SignalLookupService(
    repository=get_broadcast_message_repository(),
    setting_repository=setting_repository,
  )


def make_signal_broadcaster() -> SignalBroadcastService:
  """Build the signal-cycle broadcast *writer* outside a FastAPI request.

  The HTTP layer (via ``get_signal_broadcaster``), the JetStream signal worker
  and the TRADE consumer all record onto the same cycles; a plain factory
  keeps the wiring consistent and lets non-request contexts (app lifespan)
  reuse it without going through ``Depends``.

  It only writes — Telegram delivery is the :class:`BroadcastDispatcher`'s
  job, driven off the write log this records into.
  """
  return SignalBroadcastService(
    repository=get_broadcast_message_repository(),
    signal_repository=get_signal_repository(),
  )


def get_signal_broadcaster() -> SignalBroadcaster:
  """Broadcast recorder for trade signals (private + public chats)."""
  return make_signal_broadcaster()


def make_broadcast_dispatcher(
  setting_repository: SettingRepository,
  charts: ChartStore | None = None,
  notifier: BroadcastNotifier | None = None,
) -> BroadcastDispatcher:
  """CDC dispatcher that turns write-log entries into Telegram edits.

  One per process, started and stopped with the app: it owns a Postgres
  LISTEN connection plus a sweeper task that re-reads the log on a timer.
  *charts* is the position-chart folder it attaches pictures from; *notifier* is
  passed in by a caller that shares its rate-limit windows with another sender.
  """
  return BroadcastDispatcher(
    repository=get_broadcast_message_repository(),
    setting_repository=setting_repository,
    charts=charts,
    notifier=notifier,
  )


def make_signals_notifier(setting_repository: SettingRepository) -> Notifier:
  """Build the trade/signal notification channel outside a FastAPI request.

  Both the HTTP layer (via ``get_signals_notifier``) and the JetStream signal
  worker need this same channel; a plain factory keeps the wiring consistent
  and lets non-request contexts (app lifespan) reuse it without going through
  ``Depends``.
  """
  return TelegramNotification(
    chat_id=settings.telegram.PRIVATE_BROADCAST_CHAT_IDS
    or settings.telegram.BROKER_LOG_CHAT_IDS,
    setting_repository=setting_repository,
  )


def get_signals_notifier(
  setting_repository: SettingRepository = Depends(get_setting_repository),
) -> Notifier:
  """Channel for trade/signal notifications (falls back to the management chat)."""
  return make_signals_notifier(setting_repository)


def get_admin_notifier() -> Notifier:
  """Channel for management/admin notifications."""
  return TelegramNotification(chat_id=settings.telegram.BROKER_LOG_CHAT_IDS)


def get_publisher(request: Request) -> SignalPublisher:
  """The NATS publisher created during app startup and stored on app.state."""
  return request.app.state.publisher


def get_broadcast_cleaner(request: Request) -> BroadcastCleanService:
  """The clean-run service created during app startup and stored on app.state.

  One per process: it holds the run in progress, and edits through the
  dispatcher that owns the per-cycle locks.
  """
  cleaner = getattr(request.app.state, "broadcast_cleaner", None)
  if cleaner is None:
    raise HTTPException(
      status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
      detail="The broker has not finished starting",
    )
  return cleaner


def get_worker_key_service(request: Request) -> WorkerKeyService:
  """The worker-key service created during app startup and stored on app.state.

  One per process: it holds the active keys every publish is routed by.
  """
  service = getattr(request.app.state, "worker_keys", None)
  if service is None:
    raise HTTPException(
      status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
      detail="The broker has not finished starting",
    )
  return service


def get_prop_stats_service(
  workers: WorkerKeyService = Depends(get_worker_key_service),
) -> PropStatsService:
  """Asks a worker for its prop trading statistics over the broker's NATS client."""
  return PropStatsService(workers=workers)


def get_deferred_enqueuer(request: Request) -> DeferredEnqueuer | None:
  """The background enqueue-retry queue created during app startup.

  Request-scoped like every other dependency here, but the object itself
  outlives the request — the whole point is that it keeps retrying a webhook's
  JetStream publish after that webhook has been answered. ``None`` when the app
  was assembled without a lifespan (tests), which simply means a failed enqueue
  is reported instead of retried.
  """
  return getattr(request.app.state, "deferred_enqueuer", None)


def get_signal_service(
  signal_repository: SignalRepository = Depends(get_signal_repository),
  setting_repository: SettingRepository = Depends(get_setting_repository),
  publisher: SignalPublisher = Depends(get_publisher),
  notifier: Notifier = Depends(get_signals_notifier),
  broadcaster: SignalBroadcaster = Depends(get_signal_broadcaster),
  deferred_enqueuer: DeferredEnqueuer | None = Depends(get_deferred_enqueuer),
) -> SignalProcessingService:
  return SignalProcessingService(
    signal_repository=signal_repository,
    setting_repository=setting_repository,
    publisher=publisher,
    notifier=notifier,
    broadcaster=broadcaster,
    webhook_secret=settings.webhook.SECRET,
    deferred_enqueuer=deferred_enqueuer,
  )
