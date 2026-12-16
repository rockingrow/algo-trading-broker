"""
broker/services/broadcast_service.py — One Telegram message per signal *cycle*.

The old behaviour was one message per signal: an entry, its TP1, its SL and a
FLAT produced four unrelated messages in the channel, and a reader had to
stitch the trade back together by eye. A trade now owns a single message per
chat that is **edited in place** as it progresses — including a live table of
which workers executed it and where each of them stands.

The module has two halves, and they never call each other directly:

* :class:`SignalBroadcastService` — the **writer**. A signal (or a worker's
  TRADE report) updates the cycle in Postgres and appends a row to the
  ``broadcast_message_logs`` write log, in one transaction. That is all it
  does: no Telegram call happens on the path of a signal, so a Telegram outage
  or a slow edit can never delay — or lose — a trade.
* :class:`BroadcastDispatcher` — the **reader**. A Postgres trigger fires
  ``pg_notify`` on every write-log insert; the dispatcher listens for it,
  re-renders the whole cycle from its current state and edits each chat's
  message. A sweeper re-reads the log on a timer so anything appended while
  the process was down (``NOTIFY`` is fire-and-forget) is still delivered.
  Because an edit is silent — Telegram notifies nobody when a message is
  rewritten — each new event of the cycle *also* gets a two-line reply under
  that same message, so a reader who saw the trade open finds out that it hit
  TP1 or closed. ``broadcast_message_chats.notified_event_count`` records how
  many events a chat has been told about, so a redelivery never repeats one.
  Either audience can turn this reply off (``private_broadcast_reply_notify`` /
  ``public_broadcast_reply_notify``, both enabled by default) — the message
  keeps being edited in place either way, only the reply notice is silenced.

What ties a cycle together is the triple ``symbol`` + ``strategy`` +
``signal_uxid`` (see ``WebhookPayload``): the unique key of a
``broadcast_messages`` row. One symbol + strategy carries several cycles at
once — each concurrent signal brings its own ``signal_uxid`` and runs its own
entry-to-exit trail — so the cycle id is what separates them and the symbol is
what keeps an id minted for one symbol from colliding with another's. Ordering
and lost-update safety come from the write log — ``last_seq`` is handed out
under a row lock on the cycle, and each chat records the highest sequence it
has been shown (``delivered_seq``), so a slow delivery cannot overwrite a newer
body with an older one.

Two audiences run the same flow off the same cycle row: ``PRIVATE``
(``TELEGRAM_PRIVATE_BROADCAST_CHAT_IDS`` env var) and ``PUBLIC`` (the
``public_broadcast_chat_ids`` broker setting, editable from the admin API and
the bot). ``PUBLIC`` gets the bare price/level/timeline body; ``PRIVATE``
additionally carries the strategy name, signal id, the worker/status table and
(when enabled) the raw indicator/input dump — each chat stores the exact text
it holds, so the two can diverge further without a schema change.

**A cycle's message carries QTE's position chart.** When a chart is in the
:class:`~broker.services.chart_service.ChartStore`, the message is a photo
whose caption is the body: posted as one if the chart came first, turned into
one (``editMessageMedia``) if the text went out first, and its picture swapped
for the exit chart at the close. The dispatcher is the only writer of a
message, charts included, because a media edit replaces the caption too and
must carry the current body. A caption holds 1024 characters, not 4096, and a
photo never becomes text again, so every body a photo receives goes through
``format_broadcast_caption``.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

from broker.constants import (
  NOTIFICATION_INCLUDE_SIGNAL_RAW,
  NOTIFICATION_TIMEZONE_KEY,
  PRIVATE_REPLY_NOTIFY_KEY,
  PUBLIC_BROADCAST_CHAT_IDS_KEY,
  PUBLIC_REPLY_NOTIFY_KEY,
  SILENT_SIGNAL,
)
from broker.db.listener import BROADCAST_LOG_CHANNEL, PostgresChangeListener
from broker.db.models import BroadcastMessageChat, Trade
from broker.domain.trade_status import TradeStatusPolicy
from broker.helpers.message_formatter import (
  format_broadcast_caption,
  format_broadcast_message,
  format_broadcast_update_notice,
)
from broker.interfaces import (
  BroadcastCycleView,
  BroadcastMessageRepository,
  SettingRepository,
  SignalRepository,
)
from broker.logger import get_logger
from broker.schemas.account_schema import MarketTypeEnum, compose_worker_id
from broker.schemas.core import BroadcastAudienceEnum, SignalActionEnum
from broker.schemas.trade_event_schema import PositionEvent
from broker.schemas.webhook_schema import WebhookPayload
from broker.services.chart_service import UNKNOWN_ATTACHMENT, ChartImage, ChartStore
from broker.services.notification_service import (
  BroadcastNotifier,
  ChatTarget,
  EditOutcome,
  SendOutcome,
  SendResult,
  parse_chat_targets,
)
from broker.settings import settings

log = get_logger(__name__)

#: ``source`` of the event an operator FLAT appends to a cycle, so the stored
#: history tells an operator close apart from the strategy's own FLAT.
ADMIN_FLAT_SOURCE = "ADMIN"

#: ``broadcast_message_chats.last_error`` of a chat whose body landed but whose
#: reply notice a 429 held back: the one case retried without a new event.
NOTICE_RATE_LIMITED = "notice rate limited"
#: Same, for a notice refused for any other reason; it waits for the next event.
NOTICE_REFUSED = "notice refused"


class BroadcastRecordError(Exception):
  """A cycle change could not be written to the database.

  Raised rather than logged because this write is the *durable* record of the
  change: the Telegram body is re-rendered from the stored events on every
  later edit, so a write that is lost leaves the message wrong for the rest of
  the trade, with nothing to replay it from. The signal path treats it like a
  failed persist and leans on JetStream redelivery; so does the TRADE path for
  a worker's report (``SignalBroadcastService.record_execution``).
  """


def _parse(raw: str | list[str] | None) -> list[tuple[str, ChatTarget]]:
  """(raw entry, parsed ChatTarget) pairs for one chat-id setting.

  The raw entry is what gets stored on the ``broadcast_message_chats`` row so
  two topics of the same group get distinct rows (``-100…_924584`` vs
  ``-100…_924585``); the ChatTarget is what the notifier sends with.

  Accepts the setting in either shape it turns up in: the plain
  comma-separated string that env vars and the ``public_broadcast_chat_ids``
  broker setting carry, or the pre-split list of entries the tests (and the
  dispatcher's ``private_chat_ids`` override) pass in.
  """
  if not raw:
    return []
  entries = raw.split(",") if isinstance(raw, str) else list(raw)
  pairs: list[tuple[str, ChatTarget]] = []
  seen: set[str] = set()
  for entry in entries:
    entry = entry.strip()
    if not entry or entry in seen:
      continue
    parsed = parse_chat_targets(entry)
    if not parsed:
      continue
    seen.add(entry)
    pairs.append((entry, parsed[0]))
  return pairs


def _raw_id(chat: ChatTarget) -> str:
  """The setting entry that produced *chat* — the persistent key for a chat row."""
  if chat.message_thread_id is None:
    return chat.chat_id
  return f"{chat.chat_id}_{chat.message_thread_id}"


def build_broadcast_event(
  payload: WebhookPayload,
  *,
  attempt_number: int | None = None,
  signal_id: str | None = None,
) -> dict:
  """The JSONB entry appended to a cycle for one signal.

  Everything the message may need to render is captured here, because the body
  is rebuilt from these events alone on every later edit — going back to the
  ``signals`` table for it would make rendering depend on rows this service
  does not own.

  ``signal_id`` is not rendered: it is the event's identity, so a replay of one
  signal is recognised wherever it lands in the list (see
  ``_is_duplicate_event``). ``None`` for a drill, which has no persisted row.
  """
  pos = payload.position
  risk_percent = pos.risk_percent
  if risk_percent is None and payload.inputs is not None:
    risk_percent = payload.inputs.risk_percent
  return {
    "signal_id": signal_id,
    "action": pos.action.value,
    "price": pos.price,
    "quantity": pos.quantity,
    "sl": pos.sl,
    "tp1": pos.tp1,
    "tp2": pos.tp2,
    "tp": pos.tp,
    "risk_percent": risk_percent,
    "tp1_percent": pos.tp1_percent,
    "move_sl_to_be": pos.move_sl_to_be,
    "use_equity_sizing": pos.use_equity_sizing,
    "is_running": pos.is_running,
    "is_scale_position": pos.is_scale_position,
    "scale_strategy": pos.scale_strategy,
    "timestamp": payload.timestamp.isoformat(),
    "attempt": attempt_number,
    "indicators": payload.indicators.model_dump() if payload.indicators else None,
    "inputs": payload.inputs.model_dump() if payload.inputs else None,
  }


class SignalBroadcastService:
  """Writer half: records what changed on a cycle. Never calls Telegram.

  Both entry points commit the change together with its write-log entry, which
  is what makes delivery recoverable — see the module docstring.
  """

  def __init__(
    self,
    *,
    repository: BroadcastMessageRepository,
    signal_repository: SignalRepository | None = None,
    policy: TradeStatusPolicy | None = None,
  ) -> None:
    self._repository = repository
    # Only needed by the worker path: a TRADE event identifies its signal by
    # the broker's ``signal_id``, and the cycle key lives on that signal row.
    self._signals = signal_repository
    self._policy = policy or TradeStatusPolicy()

  # ── Signal path ────────────────────────────────────────────────────

  async def broadcast(
    self,
    payload: WebhookPayload,
    *,
    attempt_number: int | None = None,
    signal_id: str | None = None,
  ) -> None:
    """Record *payload* on its cycle. Delivery is the dispatcher's job.

    Raises :class:`BroadcastRecordError` when the write does not land. The
    write **is** the durable record the message is later rebuilt from, so
    swallowing the failure left the cycle permanently missing that line — the
    body is re-rendered from the events alone, and nothing revisits a row the
    fan-out has already marked PUBLISHED. The caller on the signal path lets
    it propagate so JetStream redelivery retries the whole fan-out instead
    (see ``SignalProcessingService._fanout``).
    """
    if not settings.telegram.ENABLED:
      return

    record = await self._repository.record_event(
      strategy=payload.strategy,
      signal_uxid=payload.signal_uxid,
      symbol=payload.symbol,
      timeframe=payload.timeframe,
      action=payload.position.action,
      event=build_broadcast_event(
        payload, attempt_number=attempt_number, signal_id=signal_id
      ),
    )
    if record is None:
      raise BroadcastRecordError(
        f"broadcast not recorded symbol={payload.symbol} "
        f"strategy={payload.strategy} signal_uxid={payload.signal_uxid}"
      )

  # ── Operator path ──────────────────────────────────────────────────

  async def record_admin_flat(
    self,
    *,
    timestamp: datetime,
    strategy: str | None = None,
    symbol: str | None = None,
    account_id: str | None = None,
    market: MarketTypeEnum | None = None,
    gateway: str | None = None,
    single_cycle: bool = False,
  ) -> int:
    """Close the open cycles an operator FLAT covers; returns how many.

    The scope rules (which cycles an account-scoped FLAT may close, and
    *single_cycle* for a one-position Exit) live in
    ``BroadcastMessageRepository.close_open_cycles``.

    A cycle's header goes CLOSED from three sources: a closing signal from the
    strategy, this, and the report that takes the last holding worker out of
    the cycle (``BroadcastMessageRepository.record_worker_execution``). The
    FLAT has already gone out to the workers when this runs, so a failure here
    is logged and swallowed rather than turning a delivered close into an
    error for the operator.
    """
    if not settings.telegram.ENABLED:
      return 0

    event = {
      "signal_id": None,
      "action": SignalActionEnum.FLAT.value,
      "source": ADMIN_FLAT_SOURCE,
      "price": None,
      "quantity": None,
      "sl": None,
      "tp1": None,
      "tp2": None,
      "risk_percent": None,
      "timestamp": timestamp.isoformat(),
      "attempt": None,
    }
    try:
      closed = await self._repository.close_open_cycles(
        event=event,
        strategy=strategy,
        symbol=symbol,
        account_id=account_id,
        market=market,
        gateway=gateway,
        single_cycle=single_cycle,
      )
    except Exception:
      log.exception(
        "Broadcast: admin FLAT not recorded strategy=%s symbol=%s account_id=%s",
        strategy,
        symbol,
        account_id,
      )
      return 0
    log.info(
      "Broadcast cycles closed by admin FLAT count=%d strategy=%s symbol=%s "
      "account_id=%s signal_uxids=%s",
      len(closed),
      strategy,
      symbol,
      account_id,
      [cycle.signal_uxid for cycle in closed],
    )
    return len(closed)

  # ── Worker path ────────────────────────────────────────────────────

  async def record_execution(
    self, event: PositionEvent, trade: Trade | None = None
  ) -> None:
    """Record that a worker acted on the signal behind *event*.

    Called for every TRADE event. A worker echoes back the ``signal_id`` it was
    given — the ``signals`` row id, unique per signal — so the cycle is found by
    reading that row's ``symbol``, ``strategy`` and ``signal_uxid``, which is
    the cycle key: several cycles can be live on one symbol + strategy at the
    same time, and the signal row says which of them this trade belongs to. (The SIGNAL payload also carries the
    cycle id directly, but ``PositionEvent`` has no field for it, so this stays
    the one link.) An event without a ``signal_id`` (a manual trade, a worker
    too old to echo it) has no cycle to update and is ignored.

    Raises :class:`BroadcastRecordError` when the signal lookup or the write
    fails, so the TRADE consumer NAKs the report instead of acking it: the
    Workers table is rebuilt from these rows alone, and a lost closing report
    left an account reading ``OPENED`` for good. The report that takes the last
    holding account out also closes the cycle (see
    ``BroadcastMessageRepository.record_worker_execution``).
    """
    if not settings.telegram.ENABLED or self._signals is None:
      return
    if not event.signal_id:
      return

    latest_status = self._policy.to_trade_status(event.status)
    if latest_status is None:
      log.debug("Broadcast worker: unknown position status=%s", event.status)
      return

    try:
      signal = await self._signals.get_by_id(event.signal_id, raise_on_error=True)
    except Exception as exc:
      raise BroadcastRecordError(
        f"signal lookup failed signal_id={event.signal_id}: {exc}"
      ) from exc
    if signal is None or not signal.signal_uxid:
      return

    market = _market_of(event, trade)
    gateway = event.gateway or (trade.gateway if trade is not None else None)
    try:
      await self._repository.record_worker_execution(
        symbol=signal.symbol,
        strategy=signal.strategy,
        signal_uxid=signal.signal_uxid,
        worker_id=compose_worker_id(
          market.value if market is not None else "", gateway or "", event.account_id
        ),
        account_id=event.account_id,
        market=market,
        gateway=gateway,
        latest_status=latest_status,
        latest_action=event.status,
        reject_reason=event.reject_reason,
        closed_price=event.closed_price,
      )
    except Exception as exc:
      raise BroadcastRecordError(
        f"worker execution not recorded signal_uxid={signal.signal_uxid} "
        f"account_id={event.account_id} status={event.status}: {exc}"
      ) from exc


def _market_of(event: PositionEvent, trade: Trade | None) -> MarketTypeEnum | None:
  """The account's market as an enum, from the event or the persisted trade."""
  raw = event.market or (trade.market if trade is not None else None)
  if raw is None:
    return None
  if isinstance(raw, MarketTypeEnum):
    return raw
  try:
    return MarketTypeEnum(raw)
  except ValueError:
    return None


@dataclass
class _CycleLock:
  """Serialises the dispatches of one cycle, so two notifications for the same
  trade are applied one after the other instead of racing into the same chat."""

  lock: asyncio.Lock = field(default_factory=asyncio.Lock)
  users: int = 0


class BroadcastDispatcher:
  """Reader half: turns committed cycle changes into Telegram edits.

  Woken by ``pg_notify`` (see :mod:`broker.db.listener`) and, as a safety net,
  by its own sweeper. Delivery for one cycle is serialised by a per-cycle lock,
  and every send carries the sequence it renders so an out-of-order delivery is
  dropped rather than shown.
  """

  def __init__(
    self,
    *,
    repository: BroadcastMessageRepository,
    setting_repository: SettingRepository,
    notifier: BroadcastNotifier | None = None,
    listener: PostgresChangeListener | None = None,
    private_chat_ids: list[str] | None = None,
    max_attempts: int = 10,
    sweep_interval_seconds: float = 30.0,
    stale_after_seconds: int = 60,
    charts: ChartStore | None = None,
  ) -> None:
    self._repository = repository
    # None, or CHART_ENABLED=false: messages stay text, exactly as before.
    self._charts = charts
    self._settings = setting_repository
    self._notifier = notifier or BroadcastNotifier()
    self._listener = listener or PostgresChangeListener(
      BROADCAST_LOG_CHANNEL, self._on_change
    )
    # Override exists for tests; production reads the env on every dispatch so
    # the targets follow the process environment rather than a snapshot.
    self._private_chat_ids = private_chat_ids
    self._max_attempts = max_attempts
    self._sweep_interval = sweep_interval_seconds
    self._stale_after = stale_after_seconds
    # One entry per cycle being dispatched: its lock and how many dispatches
    # hold or await it. The count, not ``Lock.locked()``, decides when the
    # entry may go — between a release and the next waiter's wake-up the lock
    # reads as unlocked, and dropping it there let a third dispatch create a
    # fresh lock and run alongside the waiter on the same cycle.
    self._locks: dict[str, _CycleLock] = {}
    self._sweeper: Optional[asyncio.Task] = None
    self._stop = asyncio.Event()

  # ── lifecycle ──────────────────────────────────────────────────────

  async def start(self) -> None:
    """Subscribe to the change channel and start the sweeper.

    The first sweep runs immediately: anything appended while the broker was
    down never produced a notification this process could hear.
    """
    self._stop.clear()
    await self._listener.start()
    await self.sweep()
    self._sweeper = asyncio.create_task(self._sweep_loop(), name="broadcast-sweeper")
    log.info("Broadcast dispatcher started channel=%s", BROADCAST_LOG_CHANNEL)

  async def stop(self) -> None:
    self._stop.set()
    if self._sweeper is not None:
      self._sweeper.cancel()
      try:
        await self._sweeper
      except asyncio.CancelledError:
        pass
      self._sweeper = None
    await self._listener.stop()
    log.info("Broadcast dispatcher stopped.")

  # ── triggers ───────────────────────────────────────────────────────

  async def _on_change(self, payload: dict) -> None:
    """Handle one ``pg_notify`` payload from the write-log trigger."""
    raw_id = payload.get("broadcast_message_id")
    try:
      cycle_id = uuid.UUID(str(raw_id))
    except (TypeError, ValueError):
      log.warning("Broadcast change with unusable id: %r", raw_id)
      return
    await self.dispatch(cycle_id)

  async def _sweep_loop(self) -> None:
    while not self._stop.is_set():
      try:
        await asyncio.wait_for(self._stop.wait(), timeout=self._sweep_interval)
        return
      except asyncio.TimeoutError:
        pass
      try:
        await self.sweep()
      except asyncio.CancelledError:
        raise
      except Exception as exc:
        log.exception("Broadcast sweep failed: %s", exc)

  async def sweep(self) -> int:
    """Deliver every cycle with outstanding write-log entries.

    Covers the two things a notification cannot: entries written while nothing
    was listening, and entries left in ``SENDING`` by a dispatcher that died
    mid-delivery.
    """
    reclaimed = await self._repository.reclaim_stale_logs(
      stale_after_seconds=self._stale_after
    )
    if reclaimed:
      log.warning("Reclaimed %d stale broadcast log entries", reclaimed)

    cycle_ids = await self._repository.list_cycles_with_pending_logs(
      max_attempts=self._max_attempts, stale_after_seconds=self._stale_after
    )
    for cycle_id in cycle_ids:
      await self.dispatch(cycle_id)
    return len(cycle_ids)

  # ── delivery ───────────────────────────────────────────────────────

  @contextlib.asynccontextmanager
  async def _cycle_lock(self, cycle_id: uuid.UUID):
    """Hold the cycle's lock: one writer per cycle, dispatch or chart."""
    key = str(cycle_id)
    entry = self._locks.get(key)
    if entry is None:
      entry = self._locks[key] = _CycleLock()
    entry.users += 1
    try:
      async with entry.lock:
        yield
    finally:
      # Drop the entry once no dispatch holds or awaits it, so a long-running
      # broker does not accumulate one lock per trade it ever broadcast.
      entry.users -= 1
      if entry.users == 0:
        del self._locks[key]

  async def dispatch(self, cycle_id: uuid.UUID) -> None:
    """Claim a cycle's pending changes and push the cycle to every chat."""
    async with self._cycle_lock(cycle_id):
      await self._dispatch_locked(cycle_id)

  async def _load_settings(self) -> dict[str, str]:
    return await self._settings.get_many(
      [
        SILENT_SIGNAL,
        NOTIFICATION_TIMEZONE_KEY,
        NOTIFICATION_INCLUDE_SIGNAL_RAW,
        PUBLIC_BROADCAST_CHAT_IDS_KEY,
        PRIVATE_REPLY_NOTIFY_KEY,
        PUBLIC_REPLY_NOTIFY_KEY,
      ]
    )

  def _charts_on(self) -> bool:
    return self._charts is not None and settings.chart.ENABLED

  async def _chart_state(
    self, view: BroadcastCycleView
  ) -> tuple[ChartImage | None, dict[str, str]]:
    """The cycle's latest chart, and what each chat's message carries."""
    if not self._charts_on():
      return None, {}
    message = view.message
    image = await asyncio.to_thread(
      self._charts.latest, message.symbol, message.strategy, message.signal_uxid
    )
    attached = await asyncio.to_thread(
      self._charts.attached, message.symbol, message.strategy, message.signal_uxid
    )
    return image, attached

  async def _mark_attached(
    self, view: BroadcastCycleView, chat_id: str, name: str
  ) -> None:
    message = view.message
    try:
      await asyncio.to_thread(
        self._charts.mark_attached,
        message.symbol,
        message.strategy,
        message.signal_uxid,
        chat_id,
        name,
      )
    except OSError as exc:
      log.error("Could not record the chart of chat_id=%s: %s", chat_id, exc)

  def _render(
    self,
    view: BroadcastCycleView,
    settings_values: dict[str, str],
    *,
    caption: bool,
  ) -> dict[BroadcastAudienceEnum, str]:
    """The body per audience — cut to a photo caption when *caption*."""
    timezone_offset = settings_values.get(NOTIFICATION_TIMEZONE_KEY)
    include_raw = settings_values.get(NOTIFICATION_INCLUDE_SIGNAL_RAW) == "1"
    if caption:
      limit = settings.chart.CAPTION_LIMIT
      return {
        BroadcastAudienceEnum.PRIVATE: format_broadcast_caption(
          view.message,
          workers=view.workers,
          timezone_offset=timezone_offset,
          include_raw=include_raw,
          include_meta=True,
          limit=limit,
        ),
        BroadcastAudienceEnum.PUBLIC: format_broadcast_caption(
          view.message, timezone_offset=timezone_offset, limit=limit
        ),
      }
    return {
      # Private is the operator-facing copy: strategy name, signal id, the
      # worker/status table, and (when the setting asks for it) the raw
      # indicator/input dump.
      BroadcastAudienceEnum.PRIVATE: format_broadcast_message(
        view.message,
        workers=view.workers,
        timezone_offset=timezone_offset,
        include_raw=include_raw,
        include_meta=True,
      ),
      # Public gets the bare price/level/timeline body — no strategy internals,
      # no worker execution table.
      BroadcastAudienceEnum.PUBLIC: format_broadcast_message(
        view.message, timezone_offset=timezone_offset
      ),
    }

  async def attach_chart(self, *, symbol: str, strategy: str, signal_uxid: str) -> bool:
    """Put the cycle's latest chart into every message that lacks it.

    Called by ``PositionChartConsumer`` when a chart arrives. True when there
    is nothing left to do — including when the cycle or a chat's message does
    not exist yet, because the cycle's first send posts the photo itself. False
    only when Telegram refused an edit, so the consumer retries.

    Takes the cycle's lock, like :meth:`dispatch`: the media edit replaces the
    caption, so it must carry the body as it stands, not race a body edit.
    Touches neither the write log nor ``delivered_seq`` — the body is not newer,
    only its picture is.
    """
    if not self._charts_on():
      return True
    cycle_id = await self._repository.find_cycle_id(
      symbol=symbol, strategy=strategy, signal_uxid=signal_uxid
    )
    if cycle_id is None:
      return True
    async with self._cycle_lock(cycle_id):
      view = await self._repository.load_cycle(cycle_id)
      if view is None:
        return True
      image, attached = await self._chart_state(view)
      if image is None:
        return True
      settings_values = await self._load_settings()
      if settings_values.get(SILENT_SIGNAL) == "1":
        # The parked edit of the next pass attaches it once switched back on.
        return True
      chats = {chat.chat_id: chat for chat in view.chats}
      captions: dict[BroadcastAudienceEnum, str] | None = None
      done = True
      for audience, chat in self._targets(
        settings_values.get(PUBLIC_BROADCAST_CHAT_IDS_KEY)
      ):
        stored_chat_id = _raw_id(chat)
        existing = chats.get(stored_chat_id)
        message_id = getattr(existing, "message_id", None)
        if not message_id or attached.get(stored_chat_id) == image.name:
          continue
        if captions is None:
          captions = self._render(view, settings_values, caption=True)
        caption = captions[audience]
        outcome = await self._notifier.edit_photo(chat, message_id, image.png, caption)
        if outcome is EditOutcome.OK:
          await self._mark_attached(view, stored_chat_id, image.name)
          await self._repository.upsert_chat(
            view.message.id,
            audience=audience,
            chat_id=stored_chat_id,
            message_id=None,
            message=caption,
          )
        elif outcome is EditOutcome.MISSING:
          # Deleted from the chat: the next pass re-sends the cycle, as a photo.
          log.warning(
            "Chart not attached chat_id=%s message_id=%s — message is gone",
            chat.label,
            message_id,
          )
        else:
          done = False
      return done

  def _cooldown_remaining(self, chat: ChatTarget) -> float:
    """Seconds left of Telegram's last 429 window for *chat*, 0 when none.

    Read through ``getattr`` because a notifier double, or an older notifier,
    may not keep one — those simply never cool down.
    """
    getter = getattr(self._notifier, "cooldown_remaining", None)
    if not callable(getter):
      return 0.0
    try:
      return max(0.0, float(getter(chat)))
    except (TypeError, ValueError):
      return 0.0

  def _failure_level(self, chat: ChatTarget) -> int:
    """Log level for a delivery to *chat* that did not land.

    WARNING normally. DEBUG while the chat is inside a 429 window: the notifier
    then refuses every call without reaching Telegram, the 429 that opened the
    window was logged when it came back, and a WARNING per call and per pass
    would bury the failures that are real.
    """
    return logging.DEBUG if self._cooldown_remaining(chat) > 0 else logging.WARNING

  async def _dispatch_locked(self, cycle_id: uuid.UUID) -> None:
    """Everything after the per-cycle lock is taken."""
    claimed = await self._repository.claim_pending_logs(
      cycle_id, max_attempts=self._max_attempts
    )
    if not claimed:
      return
    log_ids = [entry.id for entry in claimed]

    view = await self._repository.load_cycle(cycle_id)
    if view is None:
      # The cycle is gone (deleted, or a payload pointing at nothing). There
      # is nothing left to render, so retrying forever would be pointless.
      await self._repository.finish_logs(log_ids, delivered=True)
      return

    settings_values = await self._load_settings()
    if settings_values.get(SILENT_SIGNAL) == "1":
      log.debug("SILENT_SIGNAL is enabled; skipping broadcast delivery.")
      await self._park(view, log_ids, reason="silenced")
      return

    targets = self._targets(settings_values.get(PUBLIC_BROADCAST_CHAT_IDS_KEY))
    if not targets:
      log.debug("No broadcast chats configured; nothing to deliver.")
      await self._park(view, log_ids, reason="no broadcast chats configured")
      return

    ok, only_rate_limited = await self._deliver_all(view, targets, settings_values)
    if not ok and only_rate_limited:
      # A rate limit is Telegram saying "later", not a delivery that failed:
      # hand the entries back without spending the attempt, so a burst of
      # 429s cannot run a cycle's last event out of attempts and leave its
      # message showing the trade as live. Only when *every* chat that missed
      # out did so for a 429 — one that failed for any other reason (a bot
      # removed from the chat) still spends the attempt, so it reaches FAILED
      # instead of being retried for ever.
      await self._repository.defer_logs(log_ids, reason="rate limited")
    else:
      await self._repository.finish_logs(
        log_ids,
        delivered=ok,
        error=None if ok else "delivery failed",
        max_attempts=self._max_attempts,
      )
    await self._repository.mark_broadcast(cycle_id)

  async def _park(
    self, view: BroadcastCycleView, log_ids: list[uuid.UUID], *, reason: str
  ) -> None:
    """Close out a pass that deliberately broadcast nothing.

    A cycle nobody has seen yet is simply dropped: it stays recorded, so the
    first chat it ever reaches renders the whole history at once, and a body
    that was never sent is not owed to anyone.

    A cycle that *already has a message in a chat* is a different matter. That
    message is a live record of the trade, and an edit is the only way its
    reader learns the position hit TP1 or closed. Dropping the entry would
    leave it stale for good whenever no further event follows — a closed cycle
    silenced on its last event keeps showing the trade as running. So the
    entry is deferred instead, without spending an attempt, and the edit lands
    when broadcasting is switched back on.

    What the deferred pass does *not* owe is a reply notice per parked event.
    An edit is silent, so the body catching up on four events at once is one
    quiet correction; four notices would be a burst of chatter about a trade
    that is long over. The chats behind are caught up on notices here — the
    way ``_notify_updates`` does when an audience has replies switched off —
    so switching broadcasting back on fixes the body without replaying the
    trade into the channel.
    """
    behind = self._chats_behind(view)
    if not behind:
      await self._repository.finish_logs(log_ids, delivered=True)
      return

    log.info(
      "Broadcast parked (%s) — %d chat(s) still owed an edit, deferring",
      reason,
      len(behind),
    )
    event_count = len(
      [event for event in (view.message.events or []) if isinstance(event, dict)]
    )
    for chat in behind:
      await self._repository.upsert_chat(
        view.message.id,
        audience=chat.audience,
        chat_id=chat.chat_id,
        # Neither is changed: the message is still there, and its stored body
        # is still what the chat shows (see ``upsert_chat``).
        message_id=None,
        message=None,
        notified_event_count=event_count,
        last_error=f"parked: {reason}",
      )
    await self._repository.defer_logs(log_ids, reason=reason)

  @staticmethod
  def _chats_behind(view: BroadcastCycleView) -> list[BroadcastMessageChat]:
    """Chat rows holding a posted message older than the cycle's latest seq."""
    seq = view.message.last_seq or 0
    return [
      chat
      for chat in (view.chats or [])
      if getattr(chat, "message_id", None) and (chat.delivered_seq or 0) < seq
    ]

  def _targets(
    self, public_raw: str | None
  ) -> list[tuple[BroadcastAudienceEnum, ChatTarget]]:
    """(audience, chat) pairs to broadcast into, private first.

    Private comes from ``TELEGRAM_PRIVATE_BROADCAST_CHAT_IDS`` (a deployment concern),
    public from the ``public_broadcast_chat_ids`` broker setting (edited at
    runtime). Both settings share the same shape — the comma-separated,
    topic-suffixed format ``parse_chat_targets`` understands — so a group with
    Topics enabled can address one specific topic (``-100…_924584``) in either
    audience.

    A chat listed under both audiences is kept once, under the audience that
    claimed it first: one chat holds a single message per cycle. ``chat_id``
    values on the ``broadcast_message_chats`` rows are the *raw* setting
    entries (topic suffix included), so unique-per-(cycle, chat_id) means
    unique per addressable destination — different topics of the same group
    stay distinct.
    """
    private_raw = (
      self._private_chat_ids
      if self._private_chat_ids is not None
      else settings.telegram.PRIVATE_BROADCAST_CHAT_IDS
    )
    private = _parse(private_raw)
    public = _parse(public_raw)

    targets: dict[str, tuple[BroadcastAudienceEnum, ChatTarget]] = {}
    for audience, chats in (
      (BroadcastAudienceEnum.PRIVATE, private),
      (BroadcastAudienceEnum.PUBLIC, public),
    ):
      for raw, chat in chats:
        targets.setdefault(raw, (audience, chat))
    return [(audience, chat) for audience, chat in targets.values()]

  async def _deliver_all(
    self,
    view: BroadcastCycleView,
    targets: list[tuple[BroadcastAudienceEnum, ChatTarget]],
    settings_values: dict[str, str],
  ) -> tuple[bool, bool]:
    """Render per audience and push to every chat.

    Returns ``(ok, only_rate_limited)``: *ok* when all chats are up to date
    (including chats that were already at this sequence), and
    *only_rate_limited* when every chat that is not owes it to an open 429
    window on that chat. A chat inside its window costs nothing to try — the
    notifier refuses the call without reaching Telegram — so it is not
    skipped here, which also lets a chat already at this sequence count as up
    to date.
    """
    seq = view.message.last_seq or 0

    bodies = self._render(view, settings_values, caption=False)
    image, attached = await self._chart_state(view)
    # A photo's caption: for a message that carries a chart or is about to.
    # Rendered whenever charts are on, because a message may turn out to be a
    # photo the index forgot (see ``EditOutcome.NOT_TEXT``).
    captions = (
      self._render(view, settings_values, caption=True) if self._charts_on() else {}
    )
    chats = {chat.chat_id: chat for chat in view.chats}

    # One notice per event of the cycle, same for both audiences: an edit is
    # silent, so every event a chat has not been told about yet also gets a
    # two-line reply under that chat's message (see ``_notify_updates``) —
    # unless that audience has turned reply notices off.
    events = [event for event in (view.message.events or []) if isinstance(event, dict)]
    notices = [
      format_broadcast_update_notice(view.message, index)
      for index in range(len(events))
    ]
    reply_enabled = {
      BroadcastAudienceEnum.PRIVATE: settings_values.get(PRIVATE_REPLY_NOTIFY_KEY) != "0",
      BroadcastAudienceEnum.PUBLIC: settings_values.get(PUBLIC_REPLY_NOTIFY_KEY) != "0",
    }

    ok = True
    only_rate_limited = True
    for audience, chat in targets:
      delivered = await self._deliver(
        record_id=view.message.id,
        audience=audience,
        chat=chat,
        text=bodies[audience],
        seq=seq,
        notices=notices,
        existing=chats.get(_raw_id(chat)),
        notify_enabled=reply_enabled[audience],
        view=view,
        caption=captions.get(audience),
        image=image,
        attached=attached.get(_raw_id(chat)),
      )
      if delivered:
        continue
      ok = False
      if self._cooldown_remaining(chat) <= 0:
        only_rate_limited = False
    return ok, only_rate_limited

  async def _send(self, chat: ChatTarget, text: str) -> SendResult:
    """Post a new message, tolerating a notifier that only hands back an id.

    :class:`BroadcastNotifier` reports a :class:`SendOutcome`; a double or an
    older notifier may only offer ``send_and_get_message_id``, in which case
    an id is OK and its absence is FAILED — the behaviour before the outcome
    existed.
    """
    sender = getattr(self._notifier, "send_message", None)
    if sender is not None:
      return SendResult(*await sender(chat, text))
    message_id = await self._notifier.send_and_get_message_id(chat, text)
    outcome = SendOutcome.OK if message_id else SendOutcome.FAILED
    return SendResult(outcome, message_id)

  async def _deliver(
    self,
    *,
    record_id: uuid.UUID,
    audience: BroadcastAudienceEnum,
    chat: ChatTarget,
    text: str,
    seq: int,
    notices: list[str | None],
    existing,
    notify_enabled: bool = True,
    view: BroadcastCycleView | None = None,
    caption: str | None = None,
    image: ChartImage | None = None,
    attached: str | None = None,
  ) -> bool:
    """Edit this chat's message, or send it a new one when there is none.

    With a chart (*image*) the message is a photo and *caption* its body: a
    new message is posted as one, a text message is turned into one, and a
    photo carrying an older chart has its picture swapped. A photo is edited
    with ``editMessageCaption`` from then on. *attached* is the chart this
    chat's message carries already, None for a text message.

    Only an edit that reports the message as *gone* (deleted from the channel)
    falls back to a fresh send — a cycle that can no longer be updated is worth
    one new message rather than going silent for the rest of the trade. A
    transient failure keeps the stored id and retries on the next pass instead,
    which is what stops a rate limit from littering the chat with duplicate
    copies of the cycle.

    A *new* send that Telegram never answered is the same hazard from the
    other end: there is no id to store, yet the message is probably in the
    chat. That body is marked delivered rather than sent again — see
    :class:`SendOutcome`.

    An edit that lands also posts a reply notice for every event this chat has
    not been told about yet: the edit alone changes the message silently, so a
    reader who saw the trade open would otherwise never learn that it hit TP1
    or closed. ``notify_enabled`` is this audience's reply-notify setting —
    when it is off, notices are still tracked as delivered (see
    ``_notify_updates``) but nothing is sent.
    """
    if existing is not None and (existing.delivered_seq or 0) >= seq:
      # Another dispatcher (or an earlier pass) already showed this chat a body
      # at least this new. Sending again would risk replacing it with an older
      # render — but a reply notice that pass could not post is still owed.
      return await self._catch_up_notices(
        record_id=record_id,
        audience=audience,
        chat=chat,
        existing=existing,
        notices=notices,
        notify_enabled=notify_enabled,
      )

    stored_chat_id = _raw_id(chat)
    message_id = getattr(existing, "message_id", None)

    if message_id:
      outcome, text, now_carries = await self._edit(
        chat, message_id, text, caption=caption, image=image, attached=attached
      )
      if outcome is EditOutcome.OK and now_carries is not None and view is not None:
        await self._mark_attached(view, stored_chat_id, now_carries)
      if outcome is EditOutcome.OK:
        notified = await self._notify_updates(
          chat=chat,
          message_id=message_id,
          notices=notices,
          already_notified=getattr(existing, "notified_event_count", None),
          enabled=notify_enabled,
        )
        await self._repository.upsert_chat(
          record_id,
          audience=audience,
          chat_id=stored_chat_id,
          message_id=message_id,
          message=text,
          delivered_seq=seq,
          notified_event_count=notified,
          last_error=self._notice_error(chat, notified, len(notices)),
        )
        return self._notices_settled(chat, notified, len(notices))
      if outcome is EditOutcome.FAILED:
        log.log(
          self._failure_level(chat),
          "Broadcast edit failed chat_id=%s message_id=%s — retrying next pass",
          chat.label,
          message_id,
        )
        # message_id=None leaves the stored id untouched (see upsert_chat), so
        # the retry edits the same message rather than posting a new one.
        await self._repository.upsert_chat(
          record_id,
          audience=audience,
          chat_id=stored_chat_id,
          message_id=None,
          message=None,
          last_error="edit failed",
        )
        return False
      log.warning(
        "Broadcast message gone chat_id=%s message_id=%s — resending",
        chat.label,
        message_id,
      )

    sent_photo = False
    if image is not None and caption is not None:
      outcome, new_message_id = await self._notifier.send_photo(
        chat, image.png, caption
      )
      sent_photo = outcome is not SendOutcome.FAILED
      if outcome is SendOutcome.FAILED:
        # The cycle matters more than its picture: post the text, and let the
        # next attach turn it into a photo.
        log.log(
          self._failure_level(chat),
          "Broadcast photo refused chat_id=%s — posting text",
          chat.label,
        )
      else:
        text = caption
    if not sent_photo:
      outcome, new_message_id = await self._send(chat, text)
    if outcome is SendOutcome.OK and new_message_id and view is not None:
      if sent_photo:
        await self._mark_attached(view, stored_chat_id, image.name)
      elif attached:
        # A fresh text message replaced a photo that was deleted: it carries
        # nothing yet, so its edits go back to editMessageText.
        await self._mark_attached(view, stored_chat_id, "")
    if outcome is SendOutcome.UNKNOWN:
      # Telegram never answered, so there is no message id — but the message
      # is very likely in the chat already. Sending this body again would post
      # a visible duplicate on every pass, which is exactly what happened on
      # 2026-11-03: one stuck cycle became forty copies. ``delivered_seq`` is
      # advanced instead, so the guard at the top of this method treats this
      # body as shown; a genuinely newer event still gets its own message.
      await self._repository.upsert_chat(
        record_id,
        audience=audience,
        chat_id=stored_chat_id,
        message_id=None,
        message=text,
        delivered_seq=seq,
        notified_event_count=len(notices),
        last_error="send outcome unknown",
      )
      log.warning(
        "Broadcast send unanswered chat_id=%s — assuming it landed, not re-sending",
        chat.label,
      )
      return False
    if new_message_id is None:
      await self._repository.upsert_chat(
        record_id,
        audience=audience,
        chat_id=stored_chat_id,
        message_id=None,
        message=None,
        last_error="send failed",
      )
      log.log(self._failure_level(chat), "Broadcast send failed chat_id=%s", chat.label)
      return False

    await self._repository.upsert_chat(
      record_id,
      audience=audience,
      chat_id=stored_chat_id,
      message_id=new_message_id,
      message=text,
      delivered_seq=seq,
      # The message that just went out already shows the whole cycle, so
      # nothing about it is owed a notice.
      notified_event_count=len(notices),
    )
    return True

  async def _edit(
    self,
    chat: ChatTarget,
    message_id: str,
    text: str,
    *,
    caption: str | None,
    image: ChartImage | None,
    attached: str | None,
  ) -> tuple[EditOutcome, str, str | None]:
    """One edit of an existing message.

    Returns the outcome, the body sent, and the attachment to record for the
    chat when the edit changed what its message carries (else None; ``""``
    records that it carries nothing).

    Text message, no chart → ``editMessageText`` (the path before charts).
    A chart it does not carry yet → ``editMessageMedia``, picture and caption
    in one call. A photo already carrying the latest chart → the caption only.
    A text edit Telegram answers with "no text" means the message is a photo
    the chart index forgot: the caption is edited instead, so the cycle keeps
    updating, and the message is recorded as a photo — and the other way
    round for a caption edit answered with "no caption". A refused picture
    still lets the body through.
    """
    if caption is not None and image is not None and attached != image.name:
      outcome = await self._notifier.edit_photo(chat, message_id, image.png, caption)
      if outcome is EditOutcome.OK:
        return outcome, caption, image.name
      if outcome is EditOutcome.MISSING:
        return outcome, caption, None
      # The picture was refused, not the cycle: the body still goes out below,
      # and ``attach_chart`` (or the next pass) tries the picture again.
      log.log(
        self._failure_level(chat),
        "Chart refused chat_id=%s message_id=%s — updating the body only",
        chat.label,
        message_id,
      )
    if caption is not None and attached:
      outcome = await self._notifier.edit_caption(chat, message_id, caption)
      if outcome is not EditOutcome.NOT_CAPTION:
        return outcome, caption, None
      # The index says photo but the message is text: edit it as text, and
      # record that it carries nothing.
      outcome = await self._notifier.edit_message(chat, message_id, text)
      return outcome, text, ""
    outcome = await self._notifier.edit_message(chat, message_id, text)
    if outcome is EditOutcome.NOT_TEXT:
      if caption is None:
        return EditOutcome.FAILED, text, None
      outcome = await self._notifier.edit_caption(chat, message_id, caption)
      return outcome, caption, UNKNOWN_ATTACHMENT
    return outcome, text, None

  async def _catch_up_notices(
    self,
    *,
    record_id: uuid.UUID,
    audience: BroadcastAudienceEnum,
    chat: ChatTarget,
    existing,
    notices: list[str | None],
    notify_enabled: bool,
  ) -> bool:
    """Post the reply notices owed to a chat that already shows the body.

    An edit that lands moves ``delivered_seq`` forward even when the reply
    notice after it is refused (a 429 between the two calls), and from then on
    ``_deliver`` sees the chat as up to date. This is the retry for that
    notice; :meth:`_notices_settled` decides whether one still owed holds the
    entry.

    Only a notice a 429 held back is retried here — the chat row says so
    (``last_error``, see :meth:`_notice_error`). One refused for another
    reason waits for the cycle's next event: retrying it here would cost a
    Telegram call and a WARNING on every pass of the cycle, including the
    passes that only retry *another* chat's rate-limited delivery.
    """
    message_id = getattr(existing, "message_id", None)
    already_notified = getattr(existing, "notified_event_count", None)
    if not message_id or already_notified is None:
      return True
    if already_notified >= len(notices):
      return True
    if getattr(existing, "last_error", None) != NOTICE_RATE_LIMITED:
      return True
    notified = await self._notify_updates(
      chat=chat,
      message_id=message_id,
      notices=notices,
      already_notified=already_notified,
      enabled=notify_enabled,
    )
    await self._repository.upsert_chat(
      record_id,
      audience=audience,
      chat_id=_raw_id(chat),
      message_id=None,
      message=None,
      notified_event_count=notified,
      last_error=self._notice_error(chat, notified, len(notices)),
    )
    return self._notices_settled(chat, notified, len(notices))

  def _notice_error(self, chat: ChatTarget, notified: int, total: int) -> str | None:
    """The chat row's ``last_error`` after a body landed and its notices ran.

    None when every notice is out; :data:`NOTICE_RATE_LIMITED` when a 429 held
    one back, which is what lets :meth:`_catch_up_notices` retry it without a
    new event; :data:`NOTICE_REFUSED` otherwise.
    """
    if notified >= total:
      return None
    if self._cooldown_remaining(chat) > 0:
      return NOTICE_RATE_LIMITED
    return NOTICE_REFUSED

  def _notices_settled(self, chat: ChatTarget, notified: int, total: int) -> bool:
    """Whether a chat whose body is up to date lets its write-log entry finish.

    True once every notice is out. A notice held back by a 429 keeps the entry
    pending instead: finishing it would leave that notice unsent until the
    cycle's next event, and a close is usually its last — while a rate-limited
    pass costs no attempt, so holding it is free. A notice refused for any
    other reason does not hold the entry: a chat that takes edits but never
    replies (a closed topic, a bot without the right) would otherwise run
    every event out of attempts and mark a delivered body FAILED. That notice
    is retried with the cycle's next event, as before.
    """
    if notified >= total:
      return True
    return self._cooldown_remaining(chat) <= 0

  async def _notify_updates(
    self,
    *,
    chat: ChatTarget,
    message_id: str,
    notices: list[str | None],
    already_notified: int | None,
    enabled: bool = True,
  ) -> int:
    """Reply to *message_id* once per event this chat has not seen announced.

    Returns the new ``notified_event_count`` for the chat — only ever the count
    of notices Telegram did not refuse, so a reply that failed is retried on
    the next pass instead of being silently skipped, while one whose request
    merely timed out counts as announced rather than being posted twice.

    ``already_notified`` is None for a chat row written before notices existed:
    what it announced is unknowable, so it is caught up silently rather than
    replaying the trade's whole history into the channel at once.

    ``enabled`` is this audience's reply-notify setting. When it is off, every
    outstanding notice is treated as caught up without sending anything — so
    re-enabling it later does not dump the trade's backlog into the chat.
    """
    if already_notified is None:
      return len(notices)
    if not enabled:
      return len(notices)

    sent = already_notified
    for index in range(already_notified, len(notices)):
      notice = notices[index]
      if notice is None:
        sent = index + 1
        continue
      outcome = await self._notifier.reply_message(chat, message_id, notice)
      if outcome is SendOutcome.FAILED:
        log.log(
          self._failure_level(chat),
          "Broadcast notice failed chat_id=%s message_id=%s — retrying next pass",
          chat.label,
          message_id,
        )
        break
      if outcome is SendOutcome.UNKNOWN:
        # Telegram never answered, so the notice is probably in the chat
        # already; counting it as announced is what stops the next pass
        # posting a second copy of it. Same trade-off as a new send's UNKNOWN.
        log.warning(
          "Broadcast notice unanswered chat_id=%s message_id=%s — assuming it "
          "landed, not re-sending",
          chat.label,
          message_id,
        )
      sent = index + 1
    return sent

  # ── internals ──────────────────────────────────────────────────────

