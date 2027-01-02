import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
import json
import logging
import time
import traceback

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from broker.db.engine import close_db, init_db
from broker.db.repository import (
  SqlAlchemyAccountRepository,
  SqlAlchemyBroadcastMessageRepository,
  SqlAlchemySettingRepository,
  SqlAlchemySignalRepository,
  SqlAlchemyTradeBroadcastRepository,
  SqlAlchemyTradeNotificationRepository,
  SqlAlchemyTradeRepository,
  SqlAlchemyWorkerKeyRepository,
)
from broker.helpers import emoji_constants as em
from broker.logger import get_logger
from broker.nats import DEMO_SIGNAL_SUBJECT_FILTER, nats_client
from broker.openapi import fastapi_kwargs
from broker.providers import (
  get_admin_notifier,
  make_broadcast_dispatcher,
  make_signal_broadcaster,
  make_signals_notifier,
)
from broker.router import get_core_router
from broker.security.redaction import redact_secrets
from broker.services.broadcast_clean_service import BroadcastCleanService
from broker.services.broadcast_expiry_job import BroadcastExpiryJob
from broker.services.broadcast_notice_expiry_job import BroadcastNoticeExpiryJob
from broker.services.chart_service import ChartStore, PositionChartConsumer
from broker.services.demo_signal_service import DemoSignalConsumer
from broker.services.nats_service import (
  NatsPublisher,
  SystemEventConsumer,
  TradeEventConsumer,
  WorkerTradeEventConsumer,
)
from broker.services.notification_service import (
  BroadcastNotifier,
  QueuedNotifier,
  TelegramNotification,
)
from broker.services.signal_processing_service import (
  DeferredEnqueuer,
  SignalProcessingService,
  SignalWorker,
)
from broker.services.signal_retry_job import SignalRetryJob
from broker.services.trade_card_service import TradeCardService
from broker.services.worker_key_service import WorkerKeyService
from broker.settings import settings

log = get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
  """Start every background service, then stop them in reverse order.

  Each service registers its ``stop`` on an ``AsyncExitStack`` the moment it
  has started, so shutdown is the start sequence played backwards — and a
  service that fails to start still unwinds everything started before it,
  instead of leaving a NATS connection or a sweeper task running behind a
  crashed startup. The start order therefore encodes the shutdown contract:

  * consumers that *produce* work (TRADE, SYSTEM, the drill, ``SignalWorker``,
    the retry job) start last, so they stop first;
  * the broadcast dispatcher starts before them, so its sweeper's last pass
    drains whatever they wrote on their way out;
  * the queues behind them (signal and drill notifiers, deferred enqueue,
    trade cards) start earlier still, so nothing is queued behind their flush;
  * NATS and the database start first and close last, so a pending enqueue
    or write can still land.
  """
  notifier = TelegramNotification()

  async with AsyncExitStack() as stack:
    # Install the Telegram ERROR log handler first so failures during the rest
    # of startup are already forwarded. ``start`` is idempotent when the
    # feature is disabled (no records ever reach the handler).
    if settings.telegram.ENABLED and settings.telegram.LOG_ERRORS_ENABLED:
      from broker.services.notification_service import telegram_log_handler

      telegram_log_handler.start(asyncio.get_running_loop())
      stack.push_async_callback(telegram_log_handler.stop)

    await init_db()
    stack.push_async_callback(close_db)
    # NATS lifecycle alerts go through a queue as well: nats-py awaits the
    # disconnected/reconnected callbacks inside its own reconnect loop, so a
    # Telegram send that hangs for the full HTTP timeout would hold up the very
    # reconnect the webhook is waiting on.
    nats_notifier = QueuedNotifier(notifier)
    await _start(stack, nats_notifier)
    nats_client.set_notifier(nats_notifier)
    await nats_client.connect()
    stack.push_async_callback(nats_client.close)

    # Before anything that publishes: with NATS_USER set, a signal's receivers
    # are whoever this service says.
    key_notifier = QueuedNotifier(notifier)
    await _start(stack, key_notifier)
    setting_repo = SqlAlchemySettingRepository()
    worker_keys = WorkerKeyService(
      repository=SqlAlchemyWorkerKeyRepository(),
      trade_repository=SqlAlchemyTradeRepository(),
      setting_repository=setting_repo,
      notifier=key_notifier,
    )
    await _start(stack, worker_keys)
    app.state.worker_keys = worker_keys
    workers = worker_keys if worker_keys.enabled else None

    publisher = NatsPublisher(connection=nats_client, workers=workers)
    signal_repo = SqlAlchemySignalRepository()
    # Owner trade cards run off their own queue for the same reason as the
    # signal notifications: the TRADE consumer handles one report at a time, so
    # a DM to a throttled Telegram would stall the trade bookkeeping behind it.
    # QueuedNotifier can't serve here — a card needs the message id its send
    # returns — so the service owns the queue itself.
    trade_card_service = TradeCardService(
      broadcast_repository=SqlAlchemyTradeBroadcastRepository(),
      notification_repository=SqlAlchemyTradeNotificationRepository(),
      setting_repository=setting_repo,
    )
    await _start(stack, trade_card_service)
    # Signal-cycle broadcaster writer + CDC dispatcher: signals and TRADE events
    # only record cycle changes onto ``broadcast_messages``; a Postgres
    # LISTEN/NOTIFY listener wakes the dispatcher which then edits the Telegram
    # message. Keeping them separate takes Telegram off the signal path entirely.
    signal_broadcaster = make_signal_broadcaster()
    # One chart folder, shared: the consumer writes QTE's pictures into it and
    # the dispatcher — the only writer of a broadcast message — attaches them.
    chart_store = ChartStore(settings.chart.DIR)
    # Shared with the notice job, which leaves a chat alone while this one waits
    # out a 429 on it.
    broadcast_notifier = BroadcastNotifier()
    broadcast_dispatcher = make_broadcast_dispatcher(
      setting_repo, charts=chart_store, notifier=broadcast_notifier
    )
    # Signal notifications go out through a queue: the JetStream worker handles
    # envelopes one at a time, so awaiting a Telegram send that a throttled
    # network will hold for the full HTTP timeout would delay the *next*
    # signal's fan-out to the trading workers.
    signals_notifier = QueuedNotifier(make_signals_notifier(setting_repo))
    await _start(stack, signals_notifier)
    # Stopped after the producers, so nothing is still being queued behind the
    # flush, and before NATS closes, so a pending enqueue can still land.
    deferred_enqueuer = DeferredEnqueuer(publisher)
    await _start(stack, deferred_enqueuer)
    # QTE's end-to-end drill. Given no publisher on purpose: it renders the
    # Telegram card a real signal would get and can reach no worker — see
    # broker/services/demo_signal_service.py. Its operator line goes through a
    # queue for the same reason every other Telegram call on a NATS path does:
    # nats-py awaits a subscription's callback before pulling that
    # subscription's next message, and `make demo-signal` fires one drill per
    # mounted strategy back to back — unqueued, a throttled Telegram would
    # serialize the whole run behind one HTTP timeout each.
    demo_notifier = QueuedNotifier(notifier)
    await _start(stack, demo_notifier)
    # The dispatcher's first sweep can immediately close a stored cycle.
    # Install media retries before that sweep, even on a cold start.
    await _start(
      stack,
      PositionChartConsumer(
        attacher=broadcast_dispatcher,
        store=chart_store,
        connection=nats_client,
      ),
    )
    # Before the producers, so it stops after them: the sweeper's last pass
    # drains anything they wrote to the broadcast log on their way out.
    await _start(stack, broadcast_dispatcher)
    # After the dispatcher, so it stops before it: the nightly collapse of
    # closed messages goes through the dispatcher's per-cycle lock.
    await _start(
      stack,
      BroadcastExpiryJob(
        repository=SqlAlchemyBroadcastMessageRepository(),
        setting_repository=setting_repo,
        dispatcher=broadcast_dispatcher,
      ),
    )
    notice_expiry_job = BroadcastNoticeExpiryJob(
      repository=SqlAlchemyBroadcastMessageRepository(),
      setting_repository=setting_repo,
      notifier=BroadcastNotifier(),
      live_notifier=broadcast_notifier,
    )
    await _start(stack, notice_expiry_job)
    # Same reason for the order: an operator's clean run edits through the
    # dispatcher.
    broadcast_cleaner = BroadcastCleanService(
      repository=SqlAlchemyBroadcastMessageRepository(),
      dispatcher=broadcast_dispatcher,
      notifier=get_admin_notifier(),
      on_cleaned=notice_expiry_job.wake,
    )
    await _start(stack, broadcast_cleaner)

    signal_service = SignalProcessingService(
      signal_repository=signal_repo,
      setting_repository=setting_repo,
      publisher=publisher,
      notifier=signals_notifier,
      broadcaster=signal_broadcaster,
      webhook_secret=settings.webhook.SECRET,
      deferred_enqueuer=deferred_enqueuer,
    )
    producers = [
      TradeEventConsumer(
        trade_repository=SqlAlchemyTradeRepository(),
        connection=nats_client,
        card_service=trade_card_service,
        signal_broadcast_service=signal_broadcaster,
      ),
      SystemEventConsumer(
        setting_repository=setting_repo,
        account_repository=SqlAlchemyAccountRepository(),
        publisher=publisher,
        signal_repository=signal_repo,
        connection=nats_client,
        workers=workers,
      ),
      DemoSignalConsumer(
        broadcaster=signal_broadcaster,
        notifier=demo_notifier,
        connection=nats_client,
      ),
      SignalWorker(service=signal_service, connection=nats_client),
      SignalRetryJob(
        service=signal_service,
        signal_repository=signal_repo,
        interval_seconds=settings.signal.RETRY_INTERVAL_SECONDS,
        connection=nats_client,
      ),
    ]
    if workers is not None:
      # Kept beside the shared one: reports sent before the switch to logins
      # are still in its stream.
      producers.append(
        WorkerTradeEventConsumer(
          trade_repository=SqlAlchemyTradeRepository(),
          connection=nats_client,
          card_service=trade_card_service,
          signal_broadcast_service=signal_broadcaster,
          workers=workers,
        )
      )
    for producer in producers:
      await _start(stack, producer)

    app.state.publisher = publisher
    app.state.broadcast_cleaner = broadcast_cleaner
    # The webhook route builds its own request-scoped service, but the deferred
    # queue must outlive the request that filled it.
    app.state.deferred_enqueuer = deferred_enqueuer

    api_prefix = (
      f"/{settings.broker_api.API_PREFIX}" if settings.broker_api.API_PREFIX else ""
    )

    # Notification: Startup
    await _send_lifecycle_notice(
      notifier,
      f"{em.BROKER_STARTED} <b>Broker Node Started</b>\n"
      f"{em.PLUG} NATS Publishing: <code>{nats_client.subjects_line()}</code> + dynamic (by strategy & per-account ADMIN)\n"
      f"{em.PLUG} NATS Listening: <code>{nats_client.listen_subjects_line()}</code>\n"
      f"{em.DEMO_SIGNAL} NATS Drill: <code>{DEMO_SIGNAL_SUBJECT_FILTER}</code> (Telegram only)\n"
      f"{em.ENDPOINT} Endpoint: <code>{settings.broker_url}{api_prefix}</code>",
    )

    try:
      yield
    finally:
      # Notification: Shutdown — sent before anything stops, while NATS and the
      # notifier queues are still up. The stack then unwinds every service.
      await _send_lifecycle_notice(
        notifier,
        f"{em.BROKER_STOPPED} <b>Broker Node Stopped</b>\n"
        f"{em.ENDPOINT} Endpoint: <code>{settings.broker_url}{api_prefix}</code>",
      )


# Longest the start/stop notice may hold up the lifespan. Both are sent straight
# to Telegram, where a throttled network holds a send for the full HTTP timeout
# (connect + read, ~25s). At startup that keeps the webhook from serving — the
# lifespan has not finished — and at shutdown it eats the container's stop grace
# period before a single service has drained, so a SIGKILL takes the deferred
# enqueue backlog (alerts TradingView was already answered 202 for) with it.
LIFECYCLE_NOTICE_TIMEOUT_SECONDS = 3.0


async def _send_lifecycle_notice(notifier, text: str) -> None:
  """Send a broker start/stop notice, giving up after a short deadline.

  Best-effort like every notification: a notice that cannot get through in
  time is logged and skipped, never allowed to delay the services around it.
  """
  try:
    await asyncio.wait_for(
      notifier.send_message(text), timeout=LIFECYCLE_NOTICE_TIMEOUT_SECONDS
    )
  except asyncio.TimeoutError:
    log.warning(
      "Lifecycle notice not sent within %.1fs — skipped",
      LIFECYCLE_NOTICE_TIMEOUT_SECONDS,
    )
  except Exception as exc:
    log.warning("Lifecycle notice failed: %s", exc)


async def _start(stack: AsyncExitStack, service) -> None:
  """Start *service* and register its ``stop`` for the reverse-order shutdown."""
  await service.start()
  stack.push_async_callback(service.stop)


def install_webhook_connection_close(app: FastAPI) -> None:
  """Send ``Connection: close`` on every response to the TradingView webhook,
  and time how long each delivery took to answer.

  TradingView keeps a per-endpoint TCP pool, but uvicorn drops idle keep-alive
  sockets after ``WEBHOOK_KEEPALIVE_TIMEOUT`` seconds. On any strategy whose
  alert cadence exceeds that timeout (e.g. a 15-minute timeframe against the
  120s default), TradingView reuses a socket the server has already closed
  and the delivery fails with "server closed the connection unexpectedly".
  Signalling close per response makes TradingView open a fresh TCP for every
  alert, removing the race entirely at the cost of one extra handshake.

  The timing is what turns the *other* TradingView failure — "request took too
  long and timed out", reported by TradingView with no server-side trace at
  all — into something readable in the broker's own log: one line per alert
  with the elapsed milliseconds, raised to ``warning`` when the handler
  overruns the enqueue deadline it is supposed to fit inside.
  """

  @app.middleware("http")
  async def _force_close_webhook(request: Request, call_next):
    if not request.url.path.endswith("/secret/webhook"):
      return await call_next(request)

    started = time.perf_counter()
    response = await call_next(request)
    elapsed = time.perf_counter() - started
    response.headers["Connection"] = "close"
    level = (
      logging.WARNING if elapsed > settings.webhook.ENQUEUE_TIMEOUT else logging.INFO
    )
    log.log(
      level,
      "Webhook answered %s in %.0fms",
      response.status_code,
      elapsed * 1000,
    )
    return response


def json_syntax_error(errors: list) -> str | None:
  """Describe *where* a rejected body stopped being valid JSON, if that is why.

  TradingView parses an alert message itself and, when the parse fails, sends
  the text as ``text/plain`` instead of ``application/json``. FastAPI then
  hands the raw body straight to the model, and pydantic reports the generic
  ``Input should be a valid dictionary or object to extract fields from`` — a
  message that says nothing about the actual problem, which is a syntax error
  somewhere in the alert's JSON (a Pine ``str.tostring`` that emitted a
  thousands separator, an unquoted value, a trailing comma).

  Returns ``None`` when the body is not that case, so ordinary field-level
  validation errors are reported unchanged.
  """
  for error in errors:
    if tuple(error.get("loc") or ()) != ("body",):
      continue
    raw = error.get("input")
    if isinstance(raw, bytes):
      raw = raw.decode("utf-8", "replace")
    if not isinstance(raw, str):
      continue
    try:
      json.loads(raw)
    except json.JSONDecodeError as exc:
      # A window around the offending character — the whole alert body is
      # hundreds of fields long and unreadable in a log line. Sliced before
      # redacting so the reported position still matches the body as sent.
      snippet = redact_secrets(raw[max(0, exc.pos - 40) : exc.pos + 40])
      return f"{exc.msg} at line {exc.lineno} column {exc.colno} — near: …{snippet}…"
    except ValueError:
      continue
  return None


def install_exception_handlers(app: FastAPI) -> None:
  """Translate validation failures and crashes into logged JSON responses."""

  @app.exception_handler(RequestValidationError)
  async def validation_exception_handler(request: Request, exc: RequestValidationError):
    # Position first (needs the body as sent), secrets scrubbed second.
    raw_errors = jsonable_encoder(exc.errors())
    json_error = json_syntax_error(raw_errors)
    errors = redact_secrets(raw_errors)
    if json_error:
      log.warning(
        "422 Unprocessable Content | %s %s | body is not valid JSON: %s",
        request.method,
        request.url.path,
        json_error,
      )
      return JSONResponse(
        status_code=422, content={"detail": errors, "json_error": json_error}
      )

    log.warning(
      "422 Unprocessable Content | %s %s | %s",
      request.method,
      request.url.path,
      errors,
    )
    return JSONResponse(status_code=422, content={"detail": errors})

  @app.exception_handler(Exception)
  async def global_exception_handler(request: Request, exc: Exception):
    log.error("Unhandled exception on %s %s: %s", request.method, request.url.path, exc)
    log.error(traceback.format_exc())
    return JSONResponse(status_code=500, content={"detail": "Internal Server Error"})


def create_app() -> FastAPI:
  """Build and return the FastAPI application with all routes wired up."""
  app = FastAPI(lifespan=lifespan, **fastapi_kwargs())

  install_webhook_connection_close(app)
  install_exception_handlers(app)

  # Include Core Router — mount under secret prefix if configured
  api_prefix = (
    f"/{settings.broker_api.API_PREFIX}" if settings.broker_api.API_PREFIX else ""
  )
  app.include_router(get_core_router(), prefix=api_prefix)

  return app
