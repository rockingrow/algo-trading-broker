"""
broker/services/trade_card_service.py — Live trade cards for account owners.

Every TRADE event a worker publishes lands here after the trade row has been
upserted. For each owner of that account who has opted in for it (``/subscribe``
in the bot while that account is active, or ``/subscribeall`` for all of them)
the service keeps exactly **one** Telegram message alive per trade:

* first sighting  → post the card, with a Detail / Close button row,
* status change   → edit that same message in place (OPENED → PARTIALLY_CLOSED
  → CLOSED / FLAT / REJECTED),
* terminal status → edit one last time and drop the buttons, since there is
  nothing left to act on.

This replaces the old "DM once, when the trade completes" broadcast: a closed
trade is now simply the final state of a card the owner has been watching all
along, so the completion is still delivered, in the message they already have.

**Nothing Telegram-shaped happens on the TRADE path.** nats-py awaits this
consumer's callback before pulling the next TRADE message, and a DM to a
throttled ``api.telegram.org`` sits there for the whole HTTP timeout — the same
reason the signal path hides behind ``QueuedNotifier``. That decorator is no
help here (a card needs the ``message_id`` its send returns, and an edit needs
the state that follows), so this service owns the same shape one level up:
:meth:`handle_event` only queues the trade, and a single background task does
the lookups and the Bot API calls. One drain task, FIFO, so two events for the
same trade can never be applied out of order.

Two rules keep the traffic proportional to what a human would notice:

* **Edit on a status transition or a corrected result.** Remember the displayed
  PnL and reason per recipient so a late fill can repair a closed card without
  editing it again on a duplicate delivery.
* **Existing cards are refreshed even after unsubscribing.** The opt-in decides
  who gets a *new* card; once a card exists it must keep telling the truth, or
  a user who unsubscribes mid-trade is left with a message that says OPENED
  and offers an Exit button forever.

**A card follows the trade only while its reader may see it.** An owner who
unlinked the account, or was carded for a trade that turned out to be another
owner's, must not go on receiving its price and status. The next TRADE event
replaces such a card with a short notice, without buttons, and forgets it. A card
that already shows a finished trade is left alone: nothing more will reach it.

Delivery is best-effort throughout: a lookup or send failure is logged and
never propagates back into the TRADE consumer, which must still persist the
event.
"""

from __future__ import annotations

import asyncio
import uuid

from broker.constants import NOTIFICATION_TIMEZONE_KEY
from broker.db.models import Trade
from broker.helpers.trade_card import (
  CARD_UNAVAILABLE_TEXT,
  TERMINAL_STATUSES,
  format_trade_card,
  trade_card_keyboard,
  trade_status,
)
from broker.interfaces import (
  SettingRepository,
  TradeBroadcastRepository,
  TradeNotificationRepository,
)
from broker.logger import get_logger
from broker.schemas.trade_event_schema import PositionEvent
from broker.schemas.trade_schema import TradeCard, TradeStatusEnum
from broker.services.notification_service import (
  ChatTarget,
  EditOutcome,
  SendOutcome,
  SendResult,
  TradeCardNotifier,
)

log = get_logger(__name__)

#: Bound on the hand-off queue. Under a Telegram outage the trades themselves
#: are already safe in Postgres — a card is a notification, so dropping the
#: newest rather than growing without limit is the right trade-off, and matches
#: what ``QueuedNotifier`` does on the signal path.
_QUEUE_MAXSIZE = 200

#: Seconds to wait before each new try of a step that no later event would
#: repeat. Kept short: one task serves every trade, and ``stop`` gives it three
#: seconds to finish.
_RETRY_DELAYS = (0.5, 2.0)


def _result_key(trade: Trade) -> str | None:
  """Compare only visible position results, independent of balance and timestamps."""
  if trade_status(trade) not in {TradeStatusEnum.CLOSED, TradeStatusEnum.FLAT}:
    return None
  if trade.realized_pnl is None and not trade.exit_reason:
    return None
  amount = "" if trade.realized_pnl is None else f"{float(trade.realized_pnl):+.2f}"
  return f"{amount}|{trade.exit_reason or ''}"


class TradeCardService:
  """Posts and maintains one live Telegram card per trade, per subscribed owner."""

  def __init__(
    self,
    *,
    broadcast_repository: TradeBroadcastRepository,
    notification_repository: TradeNotificationRepository,
    setting_repository: SettingRepository,
    notifier: TradeCardNotifier | None = None,
    maxsize: int = _QUEUE_MAXSIZE,
    retry_delays: tuple[float, ...] = _RETRY_DELAYS,
  ) -> None:
    self._broadcasts = broadcast_repository
    self._cards = notification_repository
    self._settings = setting_repository
    self._notifier = notifier or TradeCardNotifier()
    self._retry_delays = retry_delays
    self._queue: asyncio.Queue[Trade] = asyncio.Queue(maxsize=maxsize)
    self._task: asyncio.Task[None] | None = None

  # ── lifecycle (called from the app lifespan) ─────────────────────

  @property
  def pending(self) -> int:
    return self._queue.qsize()

  async def start(self) -> None:
    """Launch the drain task; safe to call once per app lifetime."""
    if self._task is not None and not self._task.done():
      return
    self._task = asyncio.create_task(self._worker(), name="trade-cards")

  async def stop(self, drain_timeout: float = 3.0) -> None:
    """Give the backlog a short grace period to flush, then cancel."""
    if self._task is None:
      return
    try:
      await asyncio.wait_for(self._queue.join(), timeout=drain_timeout)
    except asyncio.TimeoutError:
      log.warning("Trade card queue still holds %d update(s) at shutdown", self.pending)
    self._task.cancel()
    try:
      await self._task
    except asyncio.CancelledError:
      pass
    self._task = None

  # ── TRADE path (must stay non-blocking) ──────────────────────────

  async def handle_event(self, event: PositionEvent, trade: Trade | None) -> None:
    """Queue ``trade``'s card for refresh. Returns immediately.

    The *persisted* trade is what gets rendered, not the event: the repository
    already refused any status downgrade, so rendering the row is what keeps a
    late or out-of-order event from reopening a card that has been closed. The
    row is detached but the session is configured ``expire_on_commit=False``,
    so the worker can read it after the transaction has closed.
    """
    if trade is None:
      return
    try:
      self._queue.put_nowait(trade)
    except asyncio.QueueFull:
      log.warning(
        "Trade card queue full (%d) — dropping update for account_id=%s ref_id=%s",
        self._queue.maxsize,
        trade.account_id,
        trade.ref_id,
      )

  async def _worker(self) -> None:
    while True:
      trade = await self._queue.get()
      try:
        await self._apply(trade)
      except asyncio.CancelledError:
        raise
      except Exception as exc:
        # Never let one bad trade kill the drain task, or cards stop silently
        # for the whole process.
        log.exception(
          "Failed to update trade card account_id=%s ref_id=%s: %s",
          trade.account_id,
          trade.ref_id,
          exc,
        )
      finally:
        self._queue.task_done()

  # ── delivery (background only) ───────────────────────────────────

  async def _apply(self, trade: Trade) -> None:
    """Bring every card for ``trade`` up to date."""
    existing = await self._cards.list_for_trade(trade.id)
    subscribers = await self._broadcasts.list_broadcast_targets(
      account_id=trade.account_id,
      market=trade.market,
      gateway=trade.gateway,
    )
    if not existing and not subscribers:
      return

    may_see: set[str] | None = set()
    if existing:
      may_see = await self._users_with_access(trade)
      if may_see is None:
        # Neither answer is safe to guess: refreshing could show the trade to
        # somebody who lost it, withdrawing would wipe valid cards. The cards
        # keep their recorded status, so a later event, if one comes, picks
        # them up again.
        log.warning(
          "Trade cards of account_id=%s ref_id=%s left as they are: "
          "could not check who may see the trade",
          trade.account_id,
          trade.ref_id,
        )

    timezone_offset = await self._settings.get(NOTIFICATION_TIMEZONE_KEY)
    body = format_trade_card(trade, timezone_offset=timezone_offset)
    markup = trade_card_keyboard(trade)
    status = trade_status(trade)

    carded = {card.chat_id for card in existing}
    edited = withdrawn = 0
    for card in existing if may_see is not None else ():
      if card.chat_id not in may_see:
        if await self._withdraw(card, last_event=status in TERMINAL_STATUSES):
          withdrawn += 1
      elif await self._refresh(card, trade, body, markup, status):
        edited += 1

    posted = 0
    for chat_id in subscribers:
      if chat_id in carded:
        continue
      if await self._post(chat_id, trade, body, markup, status):
        posted += 1

    if posted or edited or withdrawn:
      log.info(
        "Trade card account_id=%s ref_id=%s status=%s posted=%d edited=%d withdrawn=%d",
        trade.account_id,
        trade.ref_id,
        status.value,
        posted,
        edited,
        withdrawn,
      )

  async def _users_with_access(self, trade: Trade) -> set[str] | None:
    """Who may see *trade*, or ``None`` when the lookup keeps failing.

    Tried again here because the event may be the one that closed the trade:
    nothing follows it, and a card skipped now would show RUNNING for good.
    """
    for delay in (0, *self._retry_delays):
      await asyncio.sleep(delay)
      may_see = await self._broadcasts.list_users_with_access(
        account_id=trade.account_id,
        market=trade.market,
        gateway=trade.gateway,
      )
      if may_see is not None:
        return may_see
    return None

  async def _refresh(
    self,
    card: TradeCard,
    trade: Trade,
    body: str,
    markup: dict | None,
    status: TradeStatusEnum,
  ) -> bool:
    """Never repost an unconfirmed send solely for a late correction."""
    result_key = _result_key(trade)
    if card.status == status and (
      card.message_id is None or card.result_key == result_key
    ):
      return False

    if card.message_id is None:
      # Telegram never answered this card's send, so there is no message to
      # edit — but the chat has it. Post a fresh one and let ``record``
      # overwrite the row: at most one orphan is left behind, where re-sending
      # on every event would leave one per event.
      return await self._post_card(
        card.chat_id, trade.id, body, markup, status, result_key
      )

    outcome = await self._notifier.edit_message(
      ChatTarget(card.chat_id),
      str(card.message_id),
      body,
      reply_markup=markup,
    )
    if outcome is EditOutcome.OK:
      await self._cards.mark_status(card.id, status, result_key)
      return True
    if outcome is EditOutcome.MISSING:
      # A DM that can no longer be edited cannot be re-sent either — the user
      # deleted it, or blocked the bot (see ``_DM_GONE_MARKERS``). Forget it so
      # later status changes stop retrying.
      await self._cards.delete(card.id)
    return False

  async def _withdraw(self, card: TradeCard, *, last_event: bool) -> bool:
    """Take the trade off a card whose reader may no longer see it.

    The body is replaced rather than only its buttons: it holds the trade's
    price and status. Forgetting the card afterwards keeps later events from
    editing it again; until Telegram accepts the edit, each event retries.
    With *last_event* the trade is over and no event would, so the retries happen
    here. A running trade gets none: every other trade's cards would wait.
    """
    if card.status in TERMINAL_STATUSES:
      return False
    if card.message_id is not None:
      for delay in (0, *self._retry_delays) if last_event else (0,):
        await asyncio.sleep(delay)
        outcome = await self._notifier.edit_message(
          ChatTarget(card.chat_id),
          str(card.message_id),
          CARD_UNAVAILABLE_TEXT,
          reply_markup=None,
        )
        if outcome in (EditOutcome.OK, EditOutcome.MISSING):
          break
      else:
        return False
    # Without a message id the card cannot be edited, only forgotten.
    await self._cards.delete(card.id)
    return True

  async def _post(
    self,
    chat_id: str,
    trade: Trade,
    body: str,
    markup: dict | None,
    status: TradeStatusEnum,
  ) -> bool:
    """Post a first card for one subscriber.

    A subscriber can meet a trade mid-life — they opted in after it opened, or
    the card was deleted — so this is not restricted to freshly opened trades.
    A trade that is already over still gets its card; it simply arrives without
    buttons, which is exactly the completion DM the old broadcast sent.
    """
    return await self._post_card(
      chat_id, trade.id, body, markup, status, _result_key(trade)
    )

  async def _post_card(
    self,
    chat_id: str,
    trade_id: uuid.UUID,
    body: str,
    markup: dict | None,
    status: TradeStatusEnum,
    result_key: str | None,
  ) -> bool:
    """Send one card and record what became of it.

    The three outcomes are the ones :class:`SendOutcome` draws, and they matter
    here for the same reason they do for a broadcast: a send that timed out is
    **not** a send that failed. The DM is in the chat, only its id never came
    back — so the row is written with no ``message_id``, which is what keeps
    the next TRADE event (and workers emit plenty) from posting a second copy.
    A send Telegram answered and refused records nothing, so a later event may
    try again.
    """
    outcome, message_id = await self._send(chat_id, body, markup)
    if outcome is SendOutcome.FAILED:
      return False

    await self._cards.record(
      trade_id=trade_id,
      chat_id=chat_id,
      message_id=int(message_id) if message_id is not None else None,
      status=status,
      result_key=result_key,
    )
    if outcome is SendOutcome.UNKNOWN:
      log.warning(
        "Trade card send unanswered chat_id=%s trade_id=%s — assuming it "
        "landed, not re-sending",
        chat_id,
        trade_id,
      )
      return False
    return True

  async def _send(self, chat_id: str, body: str, markup: dict | None) -> SendResult:
    """Post a card, tolerating a notifier that only hands back an id.

    Mirrors ``ChatDelivery._send``: the real notifier reports a
    :class:`SendOutcome`, while a double in a test may only offer
    ``send_and_get_message_id``, where an id means OK and its absence FAILED.
    """
    sender = getattr(self._notifier, "send_message", None)
    if sender is not None:
      return SendResult(*await sender(ChatTarget(chat_id), body, markup))
    message_id = await self._notifier.send_and_get_message_id(
      ChatTarget(chat_id), body, reply_markup=markup
    )
    outcome = SendOutcome.OK if message_id else SendOutcome.FAILED
    return SendResult(outcome, message_id)
