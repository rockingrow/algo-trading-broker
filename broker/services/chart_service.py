"""
broker/services/chart_service.py — QTE's position charts, attached to the broadcast.

QTE draws a candlestick picture of each cycle and publishes it on core NATS
``CHARTS.<strategy>`` (``broker/schemas/chart_schema.py``): one at the
**entry**, one at the **close**. The broker puts that picture *inside* the
cycle's broadcast message in both PRIVATE and PUBLIC chats. New charts are
photo blocks in Rich Messages, so the broker can remove them on expiry.
Older photo messages still use captions and media replacement.

**The dispatcher is the only writer of a message.** A chart edit also
replaces the body, so a chart edit made from here
could put back a body older than the TP1 the dispatcher has just rendered.
This module therefore never calls Telegram: :class:`PositionChartConsumer`
stores the picture and asks ``BroadcastDispatcher.attach_chart`` to apply it,
under the same per-cycle lock every body edit takes. The dispatcher also reads
the store on every pass, so:

* a chart that arrives **before** its broadcast message needs no wait — the
  cycle's first send posts the chart and body together;
* a message whose chart could not be attached (Telegram refused) gets it on
  the next pass, and :class:`PositionChartConsumer` retries meanwhile.

**Images live on disk, not in Postgres.** Each one is written to
``CHART_DIR`` (git-ignored, a volume in Docker) as
``<symbol>_<timeframe>_<signal_uxid>_<timestamp>.png``, with a content suffix
for exits that may be redrawn during the same second. What each chat's
message currently carries is kept beside them in
``<symbol>_<strategy>_<signal_uxid>.json`` — no table, no migration. The timeframe stays out of that name because the
dispatcher, which reads it, does not know how QTE spelled it.

**Off the signal path, structurally.** Nothing here holds a publisher or a
signal repository: a chart can neither command a worker nor alter a cycle. A
chart that cannot be attached is logged and dropped — the message is complete
without it.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import re
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
from typing import Optional, Protocol

from nats.aio.subscription import Subscription
from nats.errors import NoRespondersError
from pydantic import ValidationError

from broker.domain.broadcast_status import WORKERS_CLOSE_SOURCE
from broker.logger import get_logger
from broker.nats import (
  CHART_REDRAW_SUBJECT,
  CHART_SUBJECT_FILTER,
  NatsClient,
  nats_client,
)
from broker.schemas.chart_schema import ChartRedraw, PositionChartMessage
from broker.settings import settings

log = get_logger(__name__)

#: Back-off between attempts to attach, in seconds; the last value repeats.
RETRY_DELAYS: tuple[float, ...] = (2.0, 4.0, 8.0, 15.0, 30.0)

#: What may stay in a file name taken from a broadcast row's symbol.
_UNSAFE = re.compile(r"[^A-Za-z0-9._-]")

#: Recorded as a chat's attachment when its message turned out to be a photo
#: without the index saying which one — the index file was lost. Never a real
#: file name, so the next chart is still attached.
UNKNOWN_ATTACHMENT = "?"
# Older indexes store bare file names. A colon cannot occur in a chart name.
RICH_ATTACHMENT_PREFIX = "rich:"
ChartRetry = Callable[[tuple[str, str, str]], None]


@dataclass(frozen=True)
class ChartImage:
  """The picture a cycle's messages should carry: its file name and bytes."""

  name: str
  png: bytes

  @property
  def rich_attachment(self) -> str:
    return RICH_ATTACHMENT_PREFIX + self.name

  def is_attached(self, attachment: str | None) -> bool:
    return attachment in (self.name, self.rich_attachment)


def _matches_close(picture: dict, event: dict) -> bool:
  """A bar inference can be days early, even for the same action."""
  if picture.get("action") != event.get("action"):
    return False
  if not picture.get("exit_at"):
    # Old strategy charts lack a fill time. Never infer a worker close from one.
    return event.get("source") != WORKERS_CLOSE_SOURCE
  try:
    pictured = datetime.fromisoformat(picture["exit_at"])
    closed = datetime.fromisoformat(event["timestamp"])
  except (KeyError, ValueError, TypeError):
    return False
  if closed.tzinfo is None:
    closed = closed.replace(tzinfo=timezone.utc)
  return pictured == closed and (
    event.get("price") is None or event["price"] == picture.get("exit_price")
  )


class ChartStore:
  """The chart folder: PNG files, and one small JSON per cycle.

  The JSON holds the cycle's ``latest`` picture, its ``entry`` for as long as
  the broker still shows an open position, and, per chat, the picture
  that chat's message carries (``attached``). Both the consumer and the
  dispatcher write it, from worker threads, so every read-modify-write runs
  under one lock.
  """

  def __init__(self, root: Path | str) -> None:
    self.root = Path(root)
    self._lock = threading.Lock()

  # ── Paths ───────────────────────────────────────────────────────────

  def image_path(self, chart: PositionChartMessage) -> Path:
    stamp = chart.created_at.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return self.root / (
      f"{chart.symbol}_{chart.timeframe}_{chart.signal_uxid}_{stamp}.png"
    )

  def index_path(self, symbol: str, strategy: str, signal_uxid: str) -> Path:
    # The strategy is part of the name: the cycle key is symbol + strategy +
    # uxid, and two cycles must never share — and overwrite — one index.
    return self.root / (
      f"{_UNSAFE.sub('-', symbol)}_{_UNSAFE.sub('-', strategy)}_"
      f"{signal_uxid.upper()}.json"
    )

  # ── Index ───────────────────────────────────────────────────────────

  def _read(self, symbol: str, strategy: str, signal_uxid: str) -> dict:
    try:
      stored = json.loads(
        self.index_path(symbol, strategy, signal_uxid).read_text(encoding="utf-8")
      )
    except (OSError, ValueError):
      return {}
    if not isinstance(stored, dict) or stored.get("strategy") != strategy:
      return {}
    return stored

  def _write(self, symbol: str, strategy: str, signal_uxid: str, index: dict) -> None:
    path = self.index_path(symbol, strategy, signal_uxid)
    self.root.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(index, indent=2), encoding="utf-8")
    temporary.replace(path)

  # ── Writers ─────────────────────────────────────────────────────────

  def save(
    self, chart: PositionChartMessage, image: bytes, *, verified: bool = False
  ) -> Path:
    """Write the PNG and make it the cycle's latest picture.

    An entry picture arriving after the cycle's exit picture is stored but
    does not replace it: the closed cycle keeps showing how it closed.
    """
    path = self.image_path(chart)
    with self._lock:
      self.root.mkdir(parents=True, exist_ok=True)
      index = self._read(chart.symbol, chart.strategy, chart.signal_uxid)
      latest = index.get("latest") if isinstance(index.get("latest"), dict) else None
      # Migrate an entry written before the index kept both pictures.
      if latest and latest.get("kind") == "entry":
        index["entry"] = latest.get("file")
      # Catch-up can render both pictures within one second. The dispatcher
      # compares file names to decide whether Telegram needs a media edit.
      if chart.kind == "exit":
        # Two renders in the same second may carry different actions or prices.
        digest = sha256(image).hexdigest()[:12]
        path = path.with_stem(f"{path.stem}_exit_{digest}")
      if chart.kind == "entry":
        if latest and latest.get("kind") == "exit" and path.name == latest.get("file"):
          path = path.with_stem(f"{path.stem}_entry")
        index["entry"] = path.name
      path.write_bytes(image)
      if chart.kind == "exit" or not latest or latest.get("kind") != "exit":
        picture = {
          "file": path.name,
          "kind": chart.kind,
          "action": chart.action,
          "exit_at": chart.exit_at.isoformat() if chart.exit_at else None,
          "exit_price": chart.exit_price,
          "demo": chart.demo,
        }
        index["latest"] = picture
        if verified:
          # A late bar inference must not displace an exact redraw.
          index["verified"] = picture
      index.update(
        {
          "strategy": chart.strategy,
          "symbol": chart.symbol,
          "timeframe": chart.timeframe,
          "signal_uxid": chart.signal_uxid,
        }
      )
      index.setdefault("attached", {})
      self._write(chart.symbol, chart.strategy, chart.signal_uxid, index)
    return path

  def mark_attached(
    self, symbol: str, strategy: str, signal_uxid: str, chat_id: str, name: str
  ) -> None:
    """Record that *chat_id*'s message now carries picture *name*."""
    with self._lock:
      index = self._read(symbol, strategy, signal_uxid)
      if not index:
        index = {"strategy": strategy, "symbol": symbol, "signal_uxid": signal_uxid}
      attached = index.get("attached")
      if not isinstance(attached, dict):
        attached = {}
      attached[chat_id] = name
      index["attached"] = attached
      self._write(symbol, strategy, signal_uxid, index)

  # ── Readers ─────────────────────────────────────────────────────────

  def latest(
    self, symbol: str, strategy: str, signal_uxid: str, *, closed: bool = True
  ) -> ChartImage | None:
    """Hold an early exit until the broker has closed the broadcast cycle."""
    with self._lock:
      index = self._read(symbol, strategy, signal_uxid)
    latest = index.get("latest")
    if not isinstance(latest, dict) or not latest.get("file"):
      return None
    if not closed and latest.get("kind") == "exit":
      if not index.get("entry"):
        return None
      name = str(index["entry"])
    else:
      name = str(latest["file"])
    return self._image(name)

  def for_broadcast(
    self, symbol: str, strategy: str, signal_uxid: str, closing: dict | None
  ) -> tuple[ChartImage | None, ChartRedraw | None]:
    """Choose a safe image and, when needed, request the precise broker close."""
    with self._lock:
      index = self._read(symbol, strategy, signal_uxid)
    latest = index.get("latest")
    if not isinstance(latest, dict):
      return None, None
    entry = latest.get("file") if latest.get("kind") == "entry" else index.get("entry")
    if closing:
      for picture in (index.get("verified"), latest):
        if (
          isinstance(picture, dict)
          and picture.get("kind") == "exit"
          and _matches_close(picture, closing)
        ):
          image = self._image(picture.get("file"))
          if image is not None:
            return image, None
      # A worker can close independently of QTE. A normal strategy close
      # has its own chart in flight. Ask only if a conflicting one arrived.
      if not latest.get("demo") and (
        closing.get("source") == WORKERS_CLOSE_SOURCE or latest.get("kind") == "exit"
      ):
        try:
          request = ChartRedraw(
            symbol=symbol,
            strategy=strategy,
            signal_uxid=signal_uxid,
            action=closing.get("action"),
            exit_at=closing.get("timestamp"),
            exit_price=closing.get("price"),
          )
        except ValidationError:
          log.warning("No verifiable chart close for %s uxid=%s", symbol, signal_uxid)
        else:
          return self._image(entry), request
    return self._image(entry), None

  def _image(self, name: str | None) -> ChartImage | None:
    if not isinstance(name, str) or not name or _UNSAFE.search(name):
      return None
    try:
      return ChartImage(name, (self.root / name).read_bytes())
    except OSError:
      return None

  def attached(self, symbol: str, strategy: str, signal_uxid: str) -> dict[str, str]:
    """Per-chat chart names, prefixed with ``rich:`` for removable photo blocks."""
    with self._lock:
      index = self._read(symbol, strategy, signal_uxid)
    attached = index.get("attached")
    if not isinstance(attached, dict):
      return {}
    return {str(chat): str(name) for chat, name in attached.items() if name}


class ChartAttacher(Protocol):
  """What the consumer needs of ``BroadcastDispatcher``."""

  def set_chart_retry(self, callback: ChartRetry | None) -> None: ...

  async def attach_chart(
    self, *, symbol: str, strategy: str, signal_uxid: str
  ) -> bool | ChartRedraw: ...


class PositionChartConsumer:
  """Subscribes to ``CHARTS.>``; stores each chart and has it attached."""

  def __init__(
    self,
    *,
    attacher: ChartAttacher,
    store: ChartStore,
    connection: NatsClient | None = None,
    retry_delays: tuple[float, ...] = RETRY_DELAYS,
    retry_seconds: float | None = None,
  ) -> None:
    self._attacher = attacher
    self._store = store
    self._conn = connection or nats_client
    self._retry_delays = retry_delays
    self._retry_seconds = (
      retry_seconds if retry_seconds is not None else settings.chart.REPLY_RETRY_SECONDS
    )
    self._sub: Optional[Subscription] = None
    self._tasks: dict[tuple[str, str, str], asyncio.Task] = {}
    # Cycles that received a chart while their attach task was running: the
    # task makes one more pass rather than a second task racing it.
    self._dirty: set[tuple[str, str, str]] = set()

  async def start(self) -> None:
    if not settings.chart.ENABLED:
      log.info("Position charts are off (CHART_ENABLED=false)")
      return
    await self._subscribe()
    self._conn.on_new_client(self._subscribe)
    self._attacher.set_chart_retry(self.schedule)
    log.info(
      "NATS chart listener subscribed to '%s' (stored in %s)",
      CHART_SUBJECT_FILTER,
      self._store.root,
    )

  async def _subscribe(self) -> None:
    self._sub = await self._conn.nc.subscribe(
      CHART_SUBJECT_FILTER, cb=self.handle_chart
    )

  async def stop(self) -> None:
    self._conn.off_new_client(self._subscribe)
    self._attacher.set_chart_retry(None)
    if self._sub is not None:
      try:
        await self._sub.unsubscribe()
      except Exception as exc:
        log.warning("Failed to unsubscribe chart listener: %s", exc)
      self._sub = None
    tasks = list(self._tasks.values())
    for task in tasks:
      task.cancel()
    for task in tasks:
      with contextlib.suppress(asyncio.CancelledError):
        await task
    self._tasks.clear()
    self._dirty.clear()
    log.info("NATS chart listener stopped.")

  # ── Receiving ──────────────────────────────────────────────────────

  async def handle_chart(self, msg) -> None:
    """Validate, store and schedule one chart. Never raises into nats-py.

    Returns quickly: nats-py awaits this callback before handing over the
    subscription's next message, so the Telegram upload runs in a task.
    """
    parsed = self.parse(msg.data)
    if parsed is None:
      return
    chart, image = parsed
    try:
      path = await asyncio.to_thread(self._store.save, chart, image)
    except OSError as exc:
      log.error(
        "Could not store the chart of %s %s: %s", chart.symbol, chart.signal_uxid, exc
      )
      return
    log.info(
      "Chart received subject=%s kind=%s symbol=%s strategy=%s signal_uxid=%s demo=%s file=%s",
      msg.subject,
      chart.kind,
      chart.symbol,
      chart.strategy,
      chart.signal_uxid,
      chart.demo,
      path.name,
    )
    self.schedule((chart.symbol, chart.strategy, chart.signal_uxid))

  def parse(self, data: bytes) -> tuple[PositionChartMessage, bytes] | None:
    try:
      envelope = json.loads(data.decode())
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
      log.error("Chart envelope: malformed JSON: %s", exc)
      return None
    try:
      chart = PositionChartMessage.model_validate(envelope)
      image = chart.image_bytes(settings.chart.MAX_IMAGE_BYTES)
    except (ValidationError, ValueError) as exc:
      log.error("Chart envelope refused: %s", exc)
      return None
    return chart, image

  # ── Attaching ──────────────────────────────────────────────────────

  def schedule(self, key: tuple[str, str, str]) -> None:
    task = self._tasks.get(key)
    if task is not None and not task.done():
      self._dirty.add(key)
      return
    self._tasks[key] = asyncio.create_task(self._attach(key))

  async def _redraw(self, request: ChartRedraw) -> bool:
    """Wait outside the cycle lock. Always re-read the broadcast after a reply."""
    try:
      reply = await self._conn.nc.request(
        CHART_REDRAW_SUBJECT, request.model_dump_json().encode(), timeout=10
      )
    except (TimeoutError, NoRespondersError):
      log.warning("Chart redraw unavailable uxid=%s", request.signal_uxid)
      return False
    parsed = self.parse(reply.data)
    if parsed is None or not request.matches(parsed[0]):
      log.warning("Discarded mismatched chart redraw uxid=%s", request.signal_uxid)
      return False
    await asyncio.to_thread(self._store.save, *parsed, verified=True)
    log.info(
      "Chart redrawn uxid=%s action=%s exit_at=%s",
      request.signal_uxid,
      request.action,
      request.exit_at,
    )
    return True

  async def _attach(self, key: tuple[str, str, str]) -> None:
    symbol, strategy, signal_uxid = key
    deadline = time.monotonic() + self._retry_seconds
    attempt = 0
    redrawn: ChartRedraw | None = None
    try:
      while True:
        self._dirty.discard(key)
        try:
          done = await self._attacher.attach_chart(
            symbol=symbol, strategy=strategy, signal_uxid=signal_uxid
          )
          if isinstance(done, ChartRedraw):
            # A successful reply gets one immediate pass. Do not spin on
            # an unreadable index or a cycle that changed during the request.
            if done != redrawn and await self._redraw(done):
              redrawn = done
              continue
            redrawn = None
            done = False
        except asyncio.CancelledError:
          raise
        except Exception:
          log.exception("Attaching the chart of %s %s failed", symbol, signal_uxid)
          done = False
        if done:
          if key in self._dirty:
            continue
          return
        if time.monotonic() >= deadline:
          log.warning(
            "Gave up attaching the chart of %s %s uxid=%s; the next broadcast "
            "pass of the cycle will try again",
            symbol,
            strategy,
            signal_uxid,
          )
          return
        delay = self._retry_delays[min(attempt, len(self._retry_delays) - 1)]
        attempt += 1
        await asyncio.sleep(delay)
    finally:
      if self._tasks.get(key) is asyncio.current_task():
        self._tasks.pop(key, None)
