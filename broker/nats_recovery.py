"""
broker/nats_recovery.py — brings a NATS connection back after nats-py gave it up.

nats-py reconnects by itself after a network drop, a stale connection or an
expired login. After any other ``-ERR`` from the server (a refused login, a
connection limit, a protocol error) it closes the client for good, and the
process lives on without NATS. This module notices that and has the owner build
a new client.

It knows nothing about the broker: when the connection is lost, how to rebuild it
and whom to tell are passed in.

The state is polled as well as signalled. nats-py runs no callback at all when
the error arrives while it is connecting, so ``wake`` alone would miss that case.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

from broker.logger import get_logger

log = get_logger(__name__)

CHECK_SECONDS = 5.0
#: Pauses between attempts; the last one repeats.
BACKOFF_SECONDS: tuple[float, ...] = (1.0, 2.0, 4.0, 8.0, 16.0, 30.0)
#: How long the connection may stay away before the operator is told.
ALARM_AFTER_SECONDS = 60.0
#: How long a rebuilt connection must hold before the loss counts as over.
HOLD_SECONDS = 30.0


class ConnectionRecovery:
  """Watches one connection and rebuilds it whenever it is lost for good."""

  def __init__(
    self,
    *,
    loss: Callable[[], Exception | None],
    rebuild: Callable[[], Awaitable[None]],
    on_recovered: Callable[[], Awaitable[None]],
    on_overdue: Callable[[Exception], Awaitable[None]],
    check_seconds: float = CHECK_SECONDS,
    backoff_seconds: tuple[float, ...] = BACKOFF_SECONDS,
    alarm_after_seconds: float = ALARM_AFTER_SECONDS,
    hold_seconds: float = HOLD_SECONDS,
  ) -> None:
    """*loss* says why the connection is gone for good, ``None`` while it is not.

    *rebuild* raises when it fails and leaves nothing half-open behind.

    *on_overdue* is called once per loss, with the error of the last attempt.
    """
    self._loss = loss
    self._rebuild = rebuild
    self._on_recovered = on_recovered
    self._on_overdue = on_overdue
    self._check_seconds = check_seconds
    self._backoff = backoff_seconds
    self._alarm_after = alarm_after_seconds
    self._hold_seconds = hold_seconds
    self._wake = asyncio.Event()
    self._task: asyncio.Task | None = None
    self._recovering = False

  @property
  def recovering(self) -> bool:
    """True from the moment a loss is noticed until a new connection has held.

    The connection may be up and in use already: this is about what to report.
    """
    return self._recovering

  def start(self) -> None:
    if self._task is None:
      self._task = asyncio.create_task(self._run(), name="nats-recovery")

  async def stop(self) -> None:
    """Stop watching. A rebuild under way is cancelled."""
    task, self._task = self._task, None
    if task is None:
      return
    task.cancel()
    try:
      await task
    except asyncio.CancelledError:
      pass

  def wake(self) -> None:
    """Look at the connection now instead of at the next check."""
    self._wake.set()

  async def _run(self) -> None:
    while True:
      await self._woken(self._check_seconds)
      if self._loss() is not None:
        await self._recover()

  async def _woken(self, seconds: float) -> None:
    """Wait for ``wake``, or for *seconds* at most."""
    try:
      await asyncio.wait_for(self._wake.wait(), timeout=seconds)
    except TimeoutError:
      pass
    self._wake.clear()

  async def _recover(self) -> None:
    clock = asyncio.get_running_loop().time
    alarm_at: float | None = clock() + self._alarm_after
    attempt = 0
    self._recovering = True
    try:
      while True:
        try:
          await self._rebuild()
          error = await self._lost_again()
          if error is None:
            break
        except Exception as exc:
          error = exc
        delay = self._backoff[min(attempt, len(self._backoff) - 1)]
        attempt += 1
        log.warning("NATS connection not restored (attempt %d): %r", attempt, error)
        if alarm_at is not None:
          if clock() >= alarm_at:
            alarm_at = None
            await self._tell(self._on_overdue(error))
          else:
            # Never sleep past the alarm.
            delay = min(delay, alarm_at - clock())
        await asyncio.sleep(max(delay, 0.0))
    finally:
      self._recovering = False
    log.info("NATS client replaced after %d failed attempt(s)", attempt)
    await self._tell(self._on_recovered())

  async def _lost_again(self) -> Exception | None:
    """Watch a rebuilt connection for a while; why it was lost, if it was.

    A server can accept a login and close the connection right after. Taken for
    a success, that would be dialled again at once and announced every time.
    """
    clock = asyncio.get_running_loop().time
    until = clock() + self._hold_seconds
    while (error := self._loss()) is None and (left := until - clock()) > 0:
      await self._woken(min(left, self._check_seconds))
    return error

  async def _tell(self, message: Awaitable[None]) -> None:
    """A notice that fails must not end the recovery."""
    try:
      await message
    except Exception as exc:
      log.warning("NATS recovery notice failed: %s", exc)
