"""
broker/nats.py — Core NATS connection manager and module-level singleton.

Owns the raw NATSClient lifecycle: connect, drain, close, and the
disconnected/reconnected/error callbacks. A client nats-py has closed for good is
replaced by a new one (``broker/nats_recovery.py``). It carries none of the old
one's subscriptions, so whoever holds one registers with ``on_new_client`` to
subscribe again. The module depends only on the ``Notifier``
abstraction for lifecycle alerts (injected via ``set_notifier``), not on any
concrete channel. Domain logic (publish, subscribe) lives in
``broker/services/nats_service.py``.
"""

from __future__ import annotations

import asyncio
import html
from collections.abc import Awaitable, Callable
from typing import Optional

from nats.aio.client import Client as NATSClient
from nats.errors import UnexpectedEOF
from nats.js import JetStreamContext
from nats.js.api import RetentionPolicy, StorageType, StreamConfig
from nats.js.errors import BadRequestError

from broker.helpers import emoji_constants as em
from broker.interfaces import Notifier
from broker.logger import get_logger
from broker.nats_recovery import ALARM_AFTER_SECONDS, ConnectionRecovery
from broker.schemas.publisher_schema import PublishTopicEnum
from broker.settings import settings

log = get_logger(__name__)

# JetStream stream that holds the durable webhook-event log the broker consumes
# in the background. Naming is deliberately generic — one stream per subject
# prefix; ``JETSTREAM_SIGNAL_SUBJECT_PREFIX`` gives us per-strategy topic
# partitioning under the stream (SIGNALS.<strategy>) without needing more.
JETSTREAM_SIGNAL_STREAM = "SIGNALS"
JETSTREAM_SIGNAL_SUBJECT_PREFIX = "SIGNALS"
JETSTREAM_SIGNAL_SUBJECT_FILTER = "SIGNALS.>"

# JetStream stream that makes worker TRADE reports durable. Workers keep
# publishing plain core NATS on ``TRADE``; the stream captures those publishes,
# so a report that arrives while the broker is down or its database is
# unreachable waits in the stream instead of being dropped — the core
# subscription it replaced was at-most-once. Work-queue retention removes a
# report once ``TradeEventConsumer`` has acked it.
JETSTREAM_TRADE_STREAM = "TRADES"
JETSTREAM_TRADE_SUBJECT = "TRADE"

# The same for workers that have a login of their own: each reports on
# ``TRADE.<login>``, the only subject the server lets it report on, so the
# subject says whose report it is. A second stream rather than a second subject
# on ``TRADES``: that one is in use wherever the shared token is, and stays as
# it is.
WORKER_TRADE_STREAM = "WORKER_TRADES"
WORKER_TRADE_SUBJECT_PREFIX = JETSTREAM_TRADE_SUBJECT
WORKER_TRADE_SUBJECT_FILTER = "TRADE.*"

# A worker with its own login announces itself on ``WORKER_CONNECTED.<login>``
# and is addressed on ``WORKER.<login>.<kind>``, kind being one of the three
# below. Nobody else may listen there.
WORKER_CONNECTED_SUBJECT = "WORKER_CONNECTED"
WORKER_CONNECTED_SUBJECT_FILTER = "WORKER_CONNECTED.*"
WORKER_SUBJECT = "WORKER"
WORKER_SIGNAL_KIND = "SIGNAL"
WORKER_ADMIN_KIND = PublishTopicEnum.ADMIN.value
WORKER_SYSTEM_KIND = PublishTopicEnum.SYSTEM.value


def worker_subject(login: str, kind: str) -> str:
  """The private subject the broker reaches one worker on."""
  return f"{WORKER_SUBJECT}.{login}.{kind}"


def worker_inbox_prefix(login: str) -> str:
  """The inbox a worker with its own login takes its replies on.

  Never plain ``_INBOX``: JetStream delivers the broker's signals and trade
  reports there, so whoever may listen on it reads them all.
  """
  return f"_INBOX_{login}"


# Name the broker's own NATS connection reports to the server, so read-only
# probes (``make status``) can tell it apart from engines and workers.
BROKER_CLIENT_NAME = "algo-trading-broker"
# Its second connection, to the server's system account (nats_user_directory.py).
SYSTEM_CLIENT_NAME = "algo-trading-broker-sys"

# First token of the inbox a worker on the shared token takes its replies on.
SHARED_INBOX_ROOT = "_INBOX"

# Core-NATS namespace QTE fires its end-to-end drill at — see
# ``broker/services/demo_signal_service.py``. A demo envelope is a full
# ``WebhookPayload`` and is rendered to Telegram like any other signal, but it
# is never published onward to a worker.
#
# A separate first token rather than ``SIGNALS.DEMO.*`` on purpose: the
# JetStream stream above captures ``SIGNALS.>``, so a demo published one token
# deeper would be stored in the very buffer ``SignalWorker`` drains and would
# reach workers after all. ``SIGNALS_DEMO`` cannot match that filter, which
# makes "a drill commands nothing" a property of the subject rather than of the
# code that handles it. It is also backed by no stream, so nothing about a
# drill is durable or redelivered.
DEMO_SIGNAL_SUBJECT_PREFIX = "SIGNALS_DEMO"
DEMO_SIGNAL_SUBJECT_FILTER = "SIGNALS_DEMO.>"

# Core-NATS namespace QTE publishes its position charts on — see
# ``broker/services/chart_service.py``. One PNG per entry and per close of a
# cycle, replied under that cycle's broadcast message. Its own first token, so
# it is in no JetStream stream and no worker subscribes to it: a chart
# commands nothing.
CHART_SUBJECT_PREFIX = "CHARTS"
CHART_SUBJECT_FILTER = "CHARTS.>"
CHART_REDRAW_SUBJECT = "CHART_REDRAW"

# First tokens that carry something other than a strategy's signals.
_RESERVED_SUBJECT_ROOTS = frozenset(
  {
    PublishTopicEnum.ADMIN.value,
    PublishTopicEnum.SYSTEM.value,
    JETSTREAM_TRADE_SUBJECT,
    JETSTREAM_SIGNAL_SUBJECT_PREFIX,
    DEMO_SIGNAL_SUBJECT_PREFIX,
    CHART_SUBJECT_PREFIX,
    CHART_REDRAW_SUBJECT,
    WORKER_SUBJECT,
    WORKER_CONNECTED_SUBJECT,
  }
)


def is_reserved_subject(subject: str) -> bool:
  """Whether *subject* is plumbing, which no strategy may be named after.

  Only the first token counts, and all of it: ``ADMIN.FOREX.MT5.1`` is
  reserved, ``ADMIN_HEDGE_V1`` is a strategy. ``$`` opens the server's own API
  (``$JS``, ``$SYS``) and ``_INBOX`` the replies.
  """
  root = subject.split(".")[0]
  return root in _RESERVED_SUBJECT_ROOTS or root.startswith(("$", "_INBOX"))


# Window (seconds) in which JetStream rejects a second message carrying a
# ``Nats-Msg-Id`` it has already stored. The webhook path retries an enqueue whose
# PubAck did not arrive in time, and that ack may simply have been slow rather
# than lost — without a dedup window the retry would store the same alert
# twice and workers would open two positions. nats-py sends
# ``duplicate_window: 0`` (dedup off) unless it is set explicitly, so it is
# always spelled out here.
JETSTREAM_DUPLICATE_WINDOW_SECONDS = 120.0

# How long one attempt to replace a closed client may take. nats-py would keep
# trying on its own for ever, and neither the backoff nor the alarm would run.
REBUILD_CONNECT_TIMEOUT_SECONDS = 10.0


class NatsClient:
  """Manages the NATS connection and its lifecycle callbacks."""

  PUBLISH_SUBJECTS = [PublishTopicEnum.ADMIN, PublishTopicEnum.SYSTEM]
  LISTEN_SUBJECT = PublishTopicEnum.TRADE
  LISTEN_SUBJECTS = [PublishTopicEnum.TRADE, PublishTopicEnum.SYSTEM]

  def __init__(self, notifier: Optional[Notifier] = None) -> None:
    self._nc: Optional[NATSClient] = None
    self._js: Optional[JetStreamContext] = None
    self._notifier: Optional[Notifier] = notifier
    self._closing = False
    # Errors of the current outage that were logged at ERROR.
    self._outage_errors: set[str] = set()
    self._new_client_hooks: list[Callable[[], Awaitable[None]]] = []
    self._recovery = ConnectionRecovery(
      loss=self._loss,
      rebuild=self._rebuild,
      on_recovered=self._on_recovered,
      on_overdue=self._on_recovery_overdue,
    )

  @property
  def nc(self) -> NATSClient:
    return self._nc

  @property
  def js(self) -> JetStreamContext:
    """JetStream context bound to the current NATS connection.

    Created lazily on the first access after ``connect()`` so callers that only
    need core NATS never pay for the extra request/reply handshake.
    """
    if self._js is None:
      if self._nc is None:
        raise RuntimeError("NATS connection not established — call connect() first.")
      self._js = self._nc.jetstream()
    return self._js

  @property
  def is_connected(self) -> bool:
    """True only while the client holds a live connection to a NATS server.

    Publishing while the client is reconnecting does not fail fast — the write
    is buffered and a JetStream ack simply never arrives, so the caller waits
    out its whole timeout. Callers on a latency budget (the webhook) check this
    first and take their fallback path immediately instead.
    """
    return self._nc is not None and self._nc.is_connected

  def set_notifier(self, notifier: Notifier) -> None:
    """Wire a notification channel used for connection lifecycle alerts."""
    self._notifier = notifier

  def subjects_line(self) -> str:
    return " | ".join(s.value for s in self.PUBLISH_SUBJECTS)

  def listen_subjects_line(self) -> str:
    return " | ".join(s.value for s in self.LISTEN_SUBJECTS)

  async def _notify(self, message: str) -> None:
    if self._notifier is not None:
      await self._notifier.send_message(message)

  def on_new_client(self, hook: Callable[[], Awaitable[None]]) -> None:
    """Have *hook* called for every client that replaces a closed one.

    An ordinary reconnect replays the subscriptions; a new client starts with
    none. Hooks run in the order they were added, after the streams exist. One
    that raises fails the whole attempt, which is then repeated on yet another
    client: a broker that is connected but deaf on one subject looks healthy.
    """
    self._new_client_hooks.append(hook)

  def off_new_client(self, hook: Callable[[], Awaitable[None]]) -> None:
    """Undo :meth:`on_new_client`; unknown hooks are ignored."""
    if hook in self._new_client_hooks:
      self._new_client_hooks.remove(hook)

  async def connect(self) -> None:
    """Establish connection to the NATS server and keep it from then on."""
    self._closing = False
    self._nc = await self._open()
    log.info("NATS connected to %s", settings.nats_url)

    try:
      await self._ensure_streams()
    except BaseException:
      # The socket is open and nats-py would keep reconnecting it forever; a
      # caller whose startup failed here has nothing left to close it with.
      self._closing = True
      await self._nc.close()
      self._nc = None
      raise
    self._outage_errors.clear()
    self._recovery.start()

  async def _open(self, timeout: float | None = None) -> NATSClient:
    """A new connected client, or an exception and nothing left open."""
    opts: dict = {
      "servers": [settings.nats_url],
      "name": BROKER_CLIENT_NAME,
      "max_reconnect_attempts": -1,
      "reconnect_time_wait": 5,
      "disconnected_cb": self._on_disconnected,
      "reconnected_cb": self._on_reconnected,
      "closed_cb": self._on_closed,
      "error_cb": self._on_error,
      **settings.nats.auth_options,
    }

    client = NATSClient()
    try:
      async with asyncio.timeout(timeout):
        await client.connect(**opts)
    except TimeoutError as exc:
      # nats-py retries inside ``connect``, so its last error is the reason.
      reason = client.last_error
      await client.close()
      raise ConnectionError(
        f"no NATS connection within {timeout}s: {reason!r}"
      ) from exc
    except BaseException:
      await client.close()
      raise
    return client

  def _loss(self) -> Exception | None:
    """Why the client is closed for good, unless the broker closed it itself."""
    if self._closing or self._nc is None or not self._nc.is_closed:
      return None
    return self._nc.last_error or ConnectionError("closed without a reason")

  async def _rebuild(self) -> None:
    """Replace the closed client and restore everything that hung on it."""
    client = await self._open(timeout=REBUILD_CONNECT_TIMEOUT_SECONDS)
    self._nc = client
    # Bound to the old client; built again on first use.
    self._js = None
    try:
      await self._ensure_streams()
      for hook in list(self._new_client_hooks):
        await hook()
      if client.is_closed:
        raise ConnectionError(f"closed again at once: {client.last_error!r}")
    except BaseException:
      await client.close()
      raise

  async def _ensure_streams(self) -> None:
    await self.ensure_signal_stream()
    await self.ensure_trade_stream()
    if settings.nats.has_logins:
      await self.ensure_worker_trade_stream()

  async def ensure_signal_stream(self) -> None:
    """Idempotently create the JetStream stream that backs webhook events.

    The webhook endpoint must succeed as long as JetStream itself is reachable,
    so the stream has to exist before the first ``publish`` call.
    """
    await self._ensure_stream(
      StreamConfig(
        name=JETSTREAM_SIGNAL_STREAM,
        subjects=[JETSTREAM_SIGNAL_SUBJECT_FILTER],
        retention=RetentionPolicy.WORK_QUEUE,
        storage=StorageType.FILE,
        max_msgs=-1,
        max_bytes=-1,
        duplicate_window=JETSTREAM_DUPLICATE_WINDOW_SECONDS,
      )
    )

  async def ensure_trade_stream(self) -> None:
    """Idempotently create the stream that captures workers' ``TRADE`` reports."""
    await self._ensure_report_stream(JETSTREAM_TRADE_STREAM, JETSTREAM_TRADE_SUBJECT)

  async def ensure_worker_trade_stream(self) -> None:
    """The same for workers with a login of their own (``TRADE.<login>``)."""
    await self._ensure_report_stream(WORKER_TRADE_STREAM, WORKER_TRADE_SUBJECT_FILTER)

  async def _ensure_report_stream(self, name: str, subject: str) -> None:
    await self._ensure_stream(
      StreamConfig(
        name=name,
        subjects=[subject],
        retention=RetentionPolicy.WORK_QUEUE,
        storage=StorageType.FILE,
        max_msgs=-1,
        max_bytes=-1,
        duplicate_window=JETSTREAM_DUPLICATE_WINDOW_SECONDS,
      )
    )

  async def _ensure_stream(self, config: StreamConfig) -> None:
    """Create *config*'s stream, or reconcile an existing one to it.

    ``add_stream`` on an existing stream is a no-op when the config matches; a
    mismatch (an older stream created before ``duplicate_window`` was set, or
    someone tweaking retention/storage out-of-band) is reconciled with
    ``update_stream`` so a deployment that predates a config change does not
    silently keep running on the old one.
    """
    try:
      await self.js.add_stream(config=config)
      log.info(
        "JetStream stream ensured: %s (subjects=%s, duplicate_window=%.0fs)",
        config.name,
        ",".join(config.subjects or []),
        config.duplicate_window,
      )
      return
    except BadRequestError as exc:
      log.info(
        "JetStream stream '%s' exists with a different config (%s) — updating it",
        config.name,
        exc,
      )

    try:
      await self.js.update_stream(config=config)
      log.info(
        "JetStream stream '%s' reconciled (duplicate_window=%.0fs)",
        config.name,
        config.duplicate_window,
      )
    except Exception as exc:
      # Not every field can be updated in place (storage type, for one). Keep
      # running on the existing stream rather than refusing to start — the
      # broker still works, it just does not get this config's guarantees.
      log.warning(
        "Failed to reconcile JetStream stream '%s': %s. "
        "Its de-duplication or retention may differ from the expected config.",
        config.name,
        exc,
      )

  async def close(self) -> None:
    """Drain pending messages and close the connection, for good."""
    self._closing = True
    await self._recovery.stop()
    if self._nc is not None and not self._nc.is_closed:
      try:
        await self._nc.drain()
      except Exception as exc:
        # Raised while nats-py is reconnecting: there is nobody to drain to.
        log.warning("NATS connection closed without draining: %r", exc)
      await self._nc.close()
    self._js = None
    log.info("NATS connection closed.")

  # ── Lifecycle callbacks ───────────────────────────────────────────

  async def _on_disconnected(self) -> None:
    if self._closing:
      return
    log.warning("NATS disconnected")
    if self._recovery.recovering:
      # Still the same outage, which the operator has been told about.
      return
    await self._notify(
      f"{em.NATS_DISCONNECTED} <b>NATS Disconnected</b>\n"
      f"{em.PUBLISH} Publishing: <code>{self.subjects_line()}</code> + dynamic (by strategy & per-account ADMIN)\n"
      f"{em.LISTEN} Listening: <code>{self.listen_subjects_line()}</code>"
    )

  async def _on_reconnected(self) -> None:
    log.info("NATS reconnected to %s", settings.nats_url)
    self._outage_errors.clear()
    if not self._recovery.recovering:
      await self._announce_reconnected()

  async def _on_recovered(self) -> None:
    if not self.is_connected:
      # The new client held, but the network dropped meanwhile. nats-py is
      # reconnecting it, and ``_on_reconnected`` tells the operator when it has.
      log.warning("NATS client replaced, but it is reconnecting")
      return
    self._outage_errors.clear()
    await self._announce_reconnected()

  async def _announce_reconnected(self) -> None:
    await self._notify(
      f"{em.NATS_RECONNECTED} <b>NATS Reconnected</b>\n"
      f"{em.PUBLISH} Publishing: <code>{self.subjects_line()}</code> + dynamic (by strategy & per-account ADMIN)\n"
      f"{em.LISTEN} Listening: <code>{self.listen_subjects_line()}</code>"
    )

  async def _on_closed(self) -> None:
    if self._closing:
      log.info("NATS connection closed")
      return
    log.warning("NATS client closed for good — building a new one")
    self._recovery.wake()

  async def _on_recovery_overdue(self, exc: Exception) -> None:
    await self._notify(
      f"{em.NATS_DISCONNECTED} <b>NATS Still Down</b>\n"
      f"The server closed the connection and it has not come back for good in "
      f"{ALARM_AFTER_SECONDS:.0f}s. Meanwhile no signal reaches a worker and no "
      f"report is read. The broker keeps trying.\n"
      f"Last error: <code>{html.escape(str(exc))}</code>"
    )

  async def _on_error(self, exc: Exception) -> None:
    # Every failed attempt to connect reports here, and an ERROR is forwarded to
    # Telegram, so an outage gets each distinct one once: the first is only the
    # lost connection, and a login refused after it is what somebody has to fix. A
    # recovery has an alarm of its own. The error that ends a connection arrives
    # while it still counts as connected.
    lost = not self.is_connected or isinstance(exc, (UnexpectedEOF, ConnectionError))
    if self._recovery.recovering or (lost and repr(exc) in self._outage_errors):
      log.warning("NATS error: %r", exc)
      return
    if lost:
      self._outage_errors.add(repr(exc))
    log.error("NATS error: %r", exc)


nats_client = NatsClient()
