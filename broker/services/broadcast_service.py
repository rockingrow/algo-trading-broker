"""
broker/services/broadcast_service.py — One Telegram message per signal *cycle*.

The old behaviour was one message per signal: an entry, its TP1, its SL and a
FLAT produced four unrelated messages in the channel, and a reader had to
stitch the trade back together by eye. A trade now owns a single message per
chat that is **edited in place** as it progresses — including a live table of
which workers executed it and where each of them stands.

The flow has two halves, and they never call each other directly:

* :class:`SignalBroadcastService` — the **writer**. A signal (or a worker's
  TRADE report) updates the cycle in Postgres and appends a row to the
  ``broadcast_message_logs`` write log, in one transaction. That is all it
  does: no Telegram call happens on the path of a signal, so a Telegram outage
  or a slow edit can never delay — or lose — a trade.
* :class:`~broker.services.broadcast_dispatcher.BroadcastDispatcher` — the
  **reader**, in a module of its own. A Postgres trigger fires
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
"""

from __future__ import annotations

from datetime import datetime

from broker.db.models import Trade
from broker.domain.trade_status import TradeStatusPolicy
from broker.helpers.signal_helper import is_entry_action
from broker.interfaces import BroadcastMessageRepository, SignalRepository
from broker.logger import get_logger
from broker.schemas.account_schema import MarketTypeEnum, compose_worker_id
from broker.schemas.core import SignalActionEnum
from broker.schemas.trade_event_schema import PositionEvent
from broker.schemas.webhook_schema import WebhookPayload
from broker.settings import settings

log = get_logger(__name__)

#: ``source`` of the event an operator FLAT appends to a cycle, so the stored
#: history tells an operator close apart from the strategy's own FLAT.
ADMIN_FLAT_SOURCE = "ADMIN"


class BroadcastRecordError(Exception):
  """A cycle change could not be written to the database.

  Raised rather than logged because this write is the *durable* record of the
  change: the Telegram body is re-rendered from the stored events on every
  later edit, so a write that is lost leaves the message wrong for the rest of
  the trade, with nothing to replay it from. The signal path treats it like a
  failed persist and leans on JetStream redelivery; so does the TRADE path for
  a worker's report (``SignalBroadcastService.record_execution``).
  """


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
  # Rendered for the private chats only, see ``format_broadcast_message``.
  risk_levels = pos.risk_levels if is_entry_action(pos.action) else None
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
    "risk_levels": (
      {name: level.model_dump() for name, level in risk_levels.items()}
      if risk_levels
      else None
    ),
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

  async def count_signals_without_workers(
    self, *, strategy: str | None = None, symbol: str | None = None
  ) -> int | None:
    """Open signals no worker took, which a market or gateway FLAT leaves open.

    ``None`` when unknown: the FLAT is already out, so a failed count must not
    turn it into an error.
    """
    if not settings.telegram.ENABLED:
      return None
    try:
      return await self._repository.count_open_cycles_without_workers(
        strategy=strategy, symbol=symbol
      )
    except Exception:
      log.exception(
        "Broadcast: signals without workers not counted strategy=%s symbol=%s",
        strategy,
        symbol,
      )
      return None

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
