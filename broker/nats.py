"""
broker/nats.py — Core NATS connection manager and module-level singleton.

Owns the raw NATSClient lifecycle: connect, drain, close, and the
disconnected/reconnected/error callbacks. It depends only on the ``Notifier``
abstraction for lifecycle alerts (injected via ``set_notifier``), not on any
concrete channel. Domain logic (publish, subscribe) lives in
``broker/services/nats_service.py``.
"""

from __future__ import annotations

from typing import Optional

import nats as nats_lib
from nats.aio.client import Client as NATSClient
from nats.js import JetStreamContext
from nats.js.api import RetentionPolicy, StorageType, StreamConfig
from nats.js.errors import BadRequestError

from broker.helpers import emoji_constants as em
from broker.interfaces import Notifier
from broker.logger import get_logger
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

# Name the broker's own NATS connection reports to the server, so read-only
# probes (``make status``) can tell it apart from engines and workers.
BROKER_CLIENT_NAME = "algo-trading-broker"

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

# Core-NATS namespace the broadcast-reply lookups are queued on — see
# ``broker/services/broadcast_query_service.py``. A reader who mentions the bot
# under a broadcast gets their question published here and answered by a single
# consumer, one at a time, instead of every question racing straight into the
# database pool the webhook path and the dispatcher share.
#
# Its own first token, like the two above, so it is captured by no JetStream
# stream and no worker subscribes to it: a question commands nothing.
#
# Deliberately **not** backed by a stream. A lookup is interactive, and the
# answer is deleted from the chat after
# ``BROADCAST_REPLY_TTL_SECONDS`` anyway, so a question that could not be
# served while it was being asked is worth dropping, not storing: a durable
# backlog would keep answering a burst for as long after it ended as it took to
# make, each answer landing in front of somebody who stopped waiting. The
# envelope carries its own deadline for the same reason — see
# ``BROADCAST_QUERY_TTL_SECONDS``.
BROADCAST_QUERY_SUBJECT_PREFIX = "BROADCAST_QUERY"
BROADCAST_QUERY_SUBJECT_FILTER = "BROADCAST_QUERY.>"

# Window (seconds) in which JetStream rejects a second message carrying a
# ``Nats-Msg-Id`` it has already stored. The webhook path retries an enqueue whose
# PubAck did not arrive in time, and that ack may simply have been slow rather
# than lost — without a dedup window the retry would store the same alert
# twice and workers would open two positions. nats-py sends
# ``duplicate_window: 0`` (dedup off) unless it is set explicitly, so it is
# always spelled out here.
JETSTREAM_DUPLICATE_WINDOW_SECONDS = 120.0


class NatsClient:
  """Manages the NATS connection and its lifecycle callbacks."""

  PUBLISH_SUBJECTS = [PublishTopicEnum.ADMIN, PublishTopicEnum.SYSTEM]
  LISTEN_SUBJECT = PublishTopicEnum.TRADE
  LISTEN_SUBJECTS = [PublishTopicEnum.TRADE, PublishTopicEnum.SYSTEM]

  def __init__(self, notifier: Optional[Notifier] = None) -> None:
    self._nc: Optional[NATSClient] = None
    self._js: Optional[JetStreamContext] = None
    self._notifier: Optional[Notifier] = notifier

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

  async def connect(self) -> None:
    """Establish connection to the NATS server."""
    opts: dict = {
      "servers": [settings.nats_url],
      "name": BROKER_CLIENT_NAME,
      "max_reconnect_attempts": -1,
      "reconnect_time_wait": 5,
      "disconnected_cb": self._on_disconnected,
      "reconnected_cb": self._on_reconnected,
      "closed_cb": self._on_closed,
      "error_cb": self._on_error,
    }
    if settings.nats.TOKEN:
      opts["token"] = settings.nats.TOKEN

    self._nc = await nats_lib.connect(**opts)
    log.info("NATS connected to %s", settings.nats_url)

    try:
      await self.ensure_signal_stream()
      await self.ensure_trade_stream()
    except BaseException:
      # The socket is open and nats-py would keep reconnecting it forever; a
      # caller whose startup failed here has nothing left to close it with.
      await self._nc.close()
      self._nc = None
      raise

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
    await self._ensure_stream(
      StreamConfig(
        name=JETSTREAM_TRADE_STREAM,
        subjects=[JETSTREAM_TRADE_SUBJECT],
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
    """Drain pending messages and close the connection."""
    if self._nc is not None and not self._nc.is_closed:
      await self._nc.drain()
      await self._nc.close()
    self._js = None
    log.info("NATS connection closed.")

  # ── Lifecycle callbacks ───────────────────────────────────────────

  async def _on_disconnected(self) -> None:
    log.warning("NATS disconnected")
    await self._notify(
      f"{em.NATS_DISCONNECTED} <b>NATS Disconnected</b>\n"
      f"{em.PUBLISH} Publishing: <code>{self.subjects_line()}</code> + dynamic (by strategy & per-account ADMIN)\n"
      f"{em.LISTEN} Listening: <code>{self.listen_subjects_line()}</code>"
    )

  async def _on_reconnected(self) -> None:
    log.info("NATS reconnected to %s", settings.nats_url)
    await self._notify(
      f"{em.NATS_RECONNECTED} <b>NATS Reconnected</b>\n"
      f"{em.PUBLISH} Publishing: <code>{self.subjects_line()}</code> + dynamic (by strategy & per-account ADMIN)\n"
      f"{em.LISTEN} Listening: <code>{self.listen_subjects_line()}</code>"
    )

  async def _on_closed(self) -> None:
    log.info("NATS connection closed")

  async def _on_error(self, exc: Exception) -> None:
    log.error("NATS error: %s", exc)


nats_client = NatsClient()
