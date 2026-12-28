"""
broker/services/broadcast_charts.py — The position chart a cycle's messages carry.

**A cycle's message carries QTE's position chart.** A Rich Message holds the
chart and body in separate blocks. When the text went out first, the dispatcher
adds those blocks with ``editMessageText``. Each subsequent edit supplies the
whole message, including the chart until collapse. Older photo messages keep
their 1024-character captions and use media edits for replacement charts.
"""

from __future__ import annotations

import asyncio

from broker.domain.broadcast_expiry import is_closed
from broker.domain.broadcast_status import CLOSING_ACTIONS
from broker.interfaces import BroadcastCycleView
from broker.logger import get_logger
from broker.schemas.chart_schema import ChartRedraw
from broker.services.chart_service import ChartImage, ChartRetry, ChartStore
from broker.settings import settings

log = get_logger(__name__)


class CycleCharts:
  """Which chart a cycle shows, and which one each of its messages holds."""

  def __init__(self, store: ChartStore | None) -> None:
    # None, or CHART_ENABLED=false: messages stay text, exactly as before.
    self._store = store
    self._retry: ChartRetry | None = None

  def enabled(self) -> bool:
    return self._store is not None and settings.chart.ENABLED

  def set_retry(self, callback: ChartRetry | None) -> None:
    """The chart consumer owns media retries, independently of body delivery."""
    self._retry = callback

  def retry(self, view: BroadcastCycleView) -> None:
    if self._retry is not None:
      message = view.message
      self._retry((message.symbol, message.strategy, message.signal_uxid))

  async def state(
    self, view: BroadcastCycleView
  ) -> tuple[ChartImage | None, dict[str, str], ChartRedraw | None]:
    """Pick the chart for the broker's status, even when QTE inferred an exit first."""
    if not self.enabled():
      return None, {}, None
    message = view.message
    closing = None
    if is_closed(message):
      closing = next(
        (
          event
          for event in reversed(message.events or [])
          if isinstance(event, dict) and event.get("action") in CLOSING_ACTIONS
        ),
        None,
      )
    image, redraw = await asyncio.to_thread(
      self._store.for_broadcast,
      message.symbol,
      message.strategy,
      message.signal_uxid,
      closing,
    )
    attached = await self.attached(message)
    return image, attached, redraw

  async def mark_attached(
    self, view: BroadcastCycleView, chat_id: str, name: str
  ) -> None:
    message = view.message
    try:
      await asyncio.to_thread(
        self._store.mark_attached,
        message.symbol,
        message.strategy,
        message.signal_uxid,
        chat_id,
        name,
      )
    except OSError as exc:
      log.error("Could not record the chart of chat_id=%s: %s", chat_id, exc)

  async def attached(self, message) -> dict[str, str]:
    """The chart each chat's message of this cycle holds, by stored chat id."""
    return await asyncio.to_thread(
      self._store.attached, message.symbol, message.strategy, message.signal_uxid
    )
