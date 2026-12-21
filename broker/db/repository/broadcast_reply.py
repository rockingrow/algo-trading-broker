"""
broker/db/repository/broadcast_reply.py — the broadcast-reply allowance and mutes
(``SqlAlchemyBroadcastReplyRepository``).

One row per (broadcast chat, Telegram user). Two things are decided here and
nowhere else: whether this question is inside the asker's allowance, and — when
it is not — how long they are muted for this time.

The whole decision is one statement under ``SELECT ... FOR UPDATE``, because two
mentions arriving together must not each read a count of five and each decide
they are the sixth. That lock is per asker, so it never serialises anything but
one person's own burst.

A row that does not exist yet locks nothing, which is the one hole that pattern
leaves: on an asker's very first question two concurrent requests both miss and
both insert, and the unique constraint rejects the loser. So the row is created
first with ``ON CONFLICT DO NOTHING`` and only then locked — the insert costs a
statement once per asker, ever, and after it the lock has something to hold.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert

from broker.constants import (
  BROADCAST_REPLY_ALLOWANCE,
  BROADCAST_REPLY_ALLOWANCE_WINDOW_SECONDS,
  BROADCAST_REPLY_MUTE_SECONDS,
  BROADCAST_REPLY_STRIKE_DECAY_SECONDS,
)
from broker.db.models import BroadcastReplyMute
from broker.domain.broadcast_reply import ReplyQuota, mute_seconds
from broker.db.repository import _session
from broker.logger import get_logger

log = get_logger(__name__)


class SqlAlchemyBroadcastReplyRepository:
  """Reads and writes ``broadcast_reply_mutes``."""

  async def consume(
    self,
    *,
    broadcast_chat_id: str,
    telegram_user_id: int,
    now: datetime | None = None,
  ) -> ReplyQuota:
    """Count one question against its asker's allowance and answer the gate.

    Raises on a database error rather than answering ``allowed``: a gate that
    opens when it cannot be read is not a gate. The caller turns that into a
    "try again in a moment", which is the honest answer and costs the asker a
    retry rather than costing the channel a flood.
    """
    moment = now or datetime.now(timezone.utc)
    async with _session.get_session() as session:
      async with session.begin():
        row = await self._locked_row(session, broadcast_chat_id, telegram_user_id)
        if row is None:
          await self._ensure_row(session, broadcast_chat_id, telegram_user_id)
          row = await self._locked_row(session, broadcast_chat_id, telegram_user_id)
          if row is None:
            # Nothing should be able to delete it between the insert and the
            # lock; raising beats carrying a None into the decision, and the
            # caller already turns a raise into "try again in a moment".
            raise RuntimeError(
              "broadcast_reply_mutes row vanished between insert and lock "
              f"(chat_id={broadcast_chat_id}, telegram_user_id={telegram_user_id})"
            )

        quota = self._decide(row, moment)
        row.last_request_at = moment
        return quota

  @staticmethod
  async def _ensure_row(session, broadcast_chat_id: str, telegram_user_id: int) -> None:
    """Create the asker's row if it is not there, tolerating a concurrent one.

    ``ON CONFLICT DO NOTHING`` rather than an ``INSERT`` that may raise: two
    first questions from the same person can arrive together — the bot allows
    two requests in flight, so a double-tap is enough — and the loser of that
    race would otherwise get an IntegrityError, which :meth:`consume` turns into
    a 503 and the reader reads as "the broker is down". On the very first
    question they ever ask, at that.
    """
    await session.execute(
      pg_insert(BroadcastReplyMute)
      .values(
        id=uuid.uuid4(),
        broadcast_chat_id=broadcast_chat_id,
        telegram_user_id=telegram_user_id,
        request_count=0,
        strikes=0,
        warned=False,
      )
      .on_conflict_do_nothing(index_elements=["broadcast_chat_id", "telegram_user_id"])
    )

  def _decide(self, row: BroadcastReplyMute, now: datetime) -> ReplyQuota:
    """Apply the allowance and the escalation to *row*, in place."""
    # A mute in force refuses before anything is counted: questions asked while
    # muted neither extend the mute nor earn a further strike, so hammering the
    # bot through a mute achieves exactly nothing.
    if row.muted_until is not None and row.muted_until > now:
      notify = not row.warned
      row.warned = True
      return ReplyQuota(
        allowed=False,
        level=min(row.strikes, len(BROADCAST_REPLY_MUTE_SECONDS)),
        muted_until=row.muted_until,
        notify=notify,
      )

    # The mute has run out. Clear it, but keep the strikes: waiting out the
    # clock is not evidence of anything, so the next offence escalates.
    if row.muted_until is not None:
      row.muted_until = None
      row.warned = False

    # Strikes decay a day after the last *offence*, not a day after the last
    # question. Measuring from ``last_request_at`` would mean they never decay
    # for anybody who uses the feature: that column is bumped by every question,
    # refused ones included, so asking once a day would hold a strike from
    # January alive in December and send an accidental burst straight to the top
    # of the ladder.
    if (
      row.strikes
      and row.last_strike_at is not None
      and (now - row.last_strike_at).total_seconds()
      > BROADCAST_REPLY_STRIKE_DECAY_SECONDS
    ):
      row.strikes = 0

    window_open = (
      row.window_started_at is not None
      and (now - row.window_started_at).total_seconds()
      <= BROADCAST_REPLY_ALLOWANCE_WINDOW_SECONDS
    )
    if not window_open:
      row.window_started_at = now
      row.request_count = 0

    row.request_count += 1
    if row.request_count <= BROADCAST_REPLY_ALLOWANCE:
      return ReplyQuota(allowed=True)

    # Over the allowance: the question that tipped it over is itself refused,
    # which is what makes the limit a limit rather than a warning.
    row.strikes += 1
    row.last_strike_at = now
    row.muted_until = now + timedelta(seconds=mute_seconds(row.strikes))
    row.warned = True
    row.request_count = 0
    row.window_started_at = now
    log.info(
      "broadcast reply muted chat_id=%s telegram_user_id=%s strikes=%d until=%s",
      row.broadcast_chat_id,
      row.telegram_user_id,
      row.strikes,
      row.muted_until.isoformat(),
    )
    return ReplyQuota(
      allowed=False,
      level=min(row.strikes, len(BROADCAST_REPLY_MUTE_SECONDS)),
      muted_until=row.muted_until,
      notify=True,
      just_muted=True,
    )

  async def list_muted(
    self, *, broadcast_chat_id: str | None = None, now: datetime | None = None
  ) -> list[BroadcastReplyMute]:
    """Who is muted right now, newest mute first. For the operator's own view."""
    moment = now or datetime.now(timezone.utc)
    async with _session.get_session() as session:
      stmt = select(BroadcastReplyMute).where(
        BroadcastReplyMute.muted_until.is_not(None),
        BroadcastReplyMute.muted_until > moment,
      )
      if broadcast_chat_id:
        stmt = stmt.where(BroadcastReplyMute.broadcast_chat_id == broadcast_chat_id)
      result = await session.execute(
        stmt.order_by(BroadcastReplyMute.muted_until.desc())
      )
      return list(result.scalars().all())

  async def unmute(self, *, broadcast_chat_id: str, telegram_user_id: int) -> bool:
    """Lift a mute by hand and forgive the strikes with it.

    An operator clearing a mute is saying the person is fine, not that they have
    served enough of it, so the escalation goes too — otherwise their next
    double-tap would earn a day.
    """
    try:
      async with _session.get_session() as session:
        async with session.begin():
          row = await self._locked_row(session, broadcast_chat_id, telegram_user_id)
          if row is None:
            return False
          row.muted_until = None
          row.warned = False
          row.strikes = 0
          row.last_strike_at = None
          row.request_count = 0
          row.window_started_at = None
      return True
    except Exception as exc:
      log.exception(
        "Failed to unmute chat_id=%s telegram_user_id=%s: %s",
        broadcast_chat_id,
        telegram_user_id,
        exc,
      )
      return False

  @staticmethod
  async def _locked_row(
    session, broadcast_chat_id: str, telegram_user_id: int
  ) -> Optional[BroadcastReplyMute]:
    result = await session.execute(
      select(BroadcastReplyMute)
      .where(
        BroadcastReplyMute.broadcast_chat_id == broadcast_chat_id,
        BroadcastReplyMute.telegram_user_id == telegram_user_id,
      )
      .with_for_update()
    )
    return result.scalars().first()
