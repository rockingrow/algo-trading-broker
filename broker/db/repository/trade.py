"""
broker/db/repository/trade.py — trades reported by workers on ``TRADE``
(``SqlAlchemyTradeRepository``).
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import ColumnElement, func, literal, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from broker.db.models import (
  Account,
  AccountBotLink,
  Trade,
)
from broker.domain.trade_status import TradeStatusPolicy
from broker.db.repository import _session
from broker.db.repository._ownership import (
  account_owns_trade,
  is_only_gateway,
  select_worker_account,
  stored_gateway,
)
from broker.logger import get_logger
from broker.schemas.account_schema import MarketTypeEnum, compose_worker_id
from broker.schemas.core import BotPlatformTypeEnum
from broker.schemas.trade_event_schema import PositionEvent
from broker.schemas.trade_schema import TradeStatusEnum

log = get_logger(__name__)


def _account_scope(
  account_id: str,
  market: MarketTypeEnum | None,
  gateway: str | None,
  telegram_user_id: int | None,
) -> list[ColumnElement[bool]]:
  """The filters that narrow ``trades`` to one account's rows.

  ``account_id`` alone may name several accounts, so a caller answering for one
  of them passes its ``market`` and ``gateway`` too, the latter ``None`` when
  that account has none on file. ``account_owns_trade`` then decides which
  trades are its own for *telegram_user_id*, the owner asking. With neither,
  every account carrying the id matches.

  Only an account linked to *telegram_user_id* is considered: market and gateway
  do not name one account when the gateway is NULL, and judging somebody else's
  row on this user's behalf would hand them that account's trades.
  """
  clauses: list[ColumnElement[bool]] = [Trade.account_id == account_id]
  if market is not None or gateway is not None:
    platform = BotPlatformTypeEnum.TELEGRAM
    platform_user_id = None if telegram_user_id is None else str(telegram_user_id)
    owner = select(Account.id).where(
      Account.market == market,
      Account.gateway == gateway,
      account_owns_trade(
        Trade.account_id,
        Trade.market,
        Trade.gateway,
        platform=literal(platform, AccountBotLink.platform.type),
        platform_user_id=literal(
          platform_user_id, AccountBotLink.platform_user_id.type
        ),
      ),
    )
    if platform_user_id is not None:
      owner = owner.join(AccountBotLink, AccountBotLink.account_id == Account.id).where(
        AccountBotLink.platform == platform,
        AccountBotLink.platform_user_id == platform_user_id,
      )
    clauses.append(owner.exists())
  return clauses


class SqlAlchemyTradeRepository:
  """Applies worker position events to the ``trades`` table (and refreshes the
  owning ``accounts`` row)."""

  def __init__(self, policy: TradeStatusPolicy | None = None) -> None:
    self._policy = policy or TradeStatusPolicy()

  async def _upsert_account(self, session: AsyncSession, event: PositionEvent) -> None:
    """Upsert the accounts row within an existing session. Always refreshes
    last_activity_at.

    Scoped by account_id + market (see ``upsert_gateway`` for why
    account_id alone isn't enough). ``select_worker_account`` picks the row:
    the exact gateway already on file, or a legacy row whose gateway is still
    NULL when it can only be this worker's.

    An insert here can lose a race against ``upsert_gateway`` on the SYSTEM
    subscription; ``upsert_by_position_event`` retries the whole transaction,
    which is the only place that can, since an ``IntegrityError`` poisons the
    session this runs in.
    """
    market = MarketTypeEnum(event.market)
    result = await session.execute(
      select_worker_account(event.account_id, market, event.gateway)
    )
    row: Optional[Account] = result.scalars().first()
    now = datetime.now(timezone.utc)

    if row is not None:
      if event.account_name is not None:
        row.account_name = event.account_name
      row.market = market
      # None only ever meets a row without one, and replaces a stored blank.
      row.gateway = event.gateway
      if event.account_balance is not None:
        row.account_balance = event.account_balance
      row.last_activity_at = now
    else:
      session.add(
        Account(
          id=uuid.uuid4(),
          account_id=event.account_id,
          account_name=event.account_name,
          account_balance=event.account_balance,
          market=market,
          gateway=event.gateway,
          last_activity_at=now,
        )
      )

  async def upsert_by_position_event(
    self, event: PositionEvent, *, follow_exits: bool = True
  ) -> Trade | None:
    """Apply a PositionEvent received from the worker (via NATS TRADE) to the
    broker's `trades` table. Performs an upsert keyed by (market, gateway,
    account_id, ref_id) — account_id alone doesn't identify an account
    uniquely (see ``uq_accounts_market_gateway_account_id``); updates the row
    if it exists, otherwise inserts a new one. Idempotent. *follow_exits* is
    stored on a new row only (``Trade.follow_exits``).

    The transaction is retried once on an ``IntegrityError``: the accounts
    upsert inside it can lose a race against ``AccountRepository.upsert_gateway``
    on the SYSTEM subscription, and the retry then finds the winner's row. It
    has to happen out here, because an ``IntegrityError`` poisons the session
    the inner helpers run in.
    """
    trade_status = self._policy.to_trade_status(event.status)
    if trade_status is None:
      log.warning("upsert_by_position_event: unknown position status=%s", event.status)
      return None

    # TP2 / SL / R_SL all persist as CLOSED and ``action`` keeps the entry
    # direction, so the event's own label is the only record of *how* the trade
    # moved. Stored on the row because the live trade card is re-rendered later
    # with nothing but the row to go on.
    last_action = self._policy.to_last_action(event.status)
    is_running = self._policy.is_open(event.status)
    # A close price of 0 means the worker had none to report (seen on FLATTED
    # events) — no instrument ever closes at 0, so treat it like a missing
    # value and keep the open price rather than persisting a bogus 0.
    price = event.closed_price if event.closed_price else event.opened_price
    market = MarketTypeEnum(event.market)

    for attempt in (1, 2):
      try:
        return await self._apply_position_event(
          event,
          trade_status=trade_status,
          last_action=last_action,
          is_running=is_running,
          price=price,
          market=market,
          follow_exits=follow_exits,
        )
      except IntegrityError:
        if attempt == 1:
          log.debug(
            "upsert_by_position_event raced another writer account_id=%s "
            "ref_id=%s — retrying",
            event.account_id,
            event.ref_source_id,
          )
          continue
        # Still raised on the second pass: hand it to the TRADE consumer,
        # which NAKs and lets JetStream redeliver the report.
        raise
    return None

  async def _apply_position_event(
    self,
    event: PositionEvent,
    *,
    trade_status: TradeStatusEnum,
    last_action: str | None,
    is_running: bool,
    price,
    market: MarketTypeEnum,
    follow_exits: bool,
  ) -> Trade | None:
    """One transaction's worth of :meth:`upsert_by_position_event`."""
    # Different gateways can reuse both the account ID and position reference.
    on_gateway = Trade.gateway == event.gateway
    if event.gateway is None:
      on_gateway = stored_gateway(Trade.gateway).is_(None)
    elif is_only_gateway(market, event.gateway):
      on_gateway = or_(on_gateway, Trade.gateway.is_(None))

    async with _session.get_session() as session:
      await self._upsert_account(session, event)

      result = await session.execute(
        select(Trade)
        .where(
          Trade.account_id == event.account_id,
          Trade.ref_id == event.ref_source_id,
          Trade.market == market,
          on_gateway,
        )
        # Exact gateway first, so repeated events for one trade always land on
        # the same row instead of sometimes picking a legacy NULL-gateway one.
        .order_by(Trade.gateway.is_(None))
      )
      row: Optional[Trade] = result.scalars().first()

      if row is not None:
        if self._policy.is_downgrade(trade_status, row.status):
          log.warning(
            "upsert_by_position_event: ignoring status downgrade %s → %s "
            "for account_id=%s ref_id=%s",
            row.status,
            trade_status,
            event.account_id,
            event.ref_source_id,
          )
          return row
        row.status = trade_status
        if event.exit_reason and not is_running:
          row.exit_reason = event.exit_reason[:128]
        if event.realized_pnl is not None:
          row.realized_pnl = event.realized_pnl
        row.last_action = last_action
        row.is_running = is_running
        row.price = price
        row.quantity = event.volume
        row.market = market
        # None only ever meets a row without one, and replaces a stored blank.
        row.gateway = event.gateway
        if event.reject_reason is not None:
          row.reject_reason = event.reject_reason
        if event.comment is not None:
          row.comment = event.comment
        if event.account_balance is not None:
          row.account_balance = event.account_balance
        if event.gateway_return_code is not None:
          row.gateway_return_code = event.gateway_return_code
        await session.flush()
        await session.refresh(row)
        log.debug(
          "trade upserted (update) id=%s account_id=%s ref_id=%s status=%s",
          str(row.id),
          event.account_id,
          event.ref_source_id,
          trade_status,
        )
        return row

      new_row = Trade(
        id=uuid.uuid4(),
        account_id=event.account_id,
        market=market,
        gateway=event.gateway,
        account_leverage=event.account_leverage,
        exit_reason=event.exit_reason[:128]
        if event.exit_reason and not is_running
        else None,
        realized_pnl=event.realized_pnl,
        account_balance_init=event.account_balance,
        account_balance=event.account_balance,
        ref_id=event.ref_source_id,
        comment=event.comment,
        gateway_return_code=event.gateway_return_code,
        strategy=event.strategy,
        strategy_code=event.strategy_code or "",
        symbol=event.symbol,
        action=event.action.upper(),
        price=price,
        quantity=event.volume,
        sl=event.sl,
        tp1=event.tp1,
        tp2=event.tp2,
        tp=event.tp,
        is_running=is_running,
        risk_percent=event.risk_percent,
        status=trade_status,
        last_action=last_action,
        reject_reason=event.reject_reason,
        follow_exits=follow_exits,
      )
      session.add(new_row)
      await session.flush()
      await session.refresh(new_row)
      log.debug(
        "trade upserted (insert) id=%s account_id=%s ref_id=%s status=%s",
        str(new_row.id),
        event.account_id,
        event.ref_source_id,
        trade_status,
      )
      return new_row

  async def list_by_account(
    self,
    account_id: str,
    limit: int,
    offset: int,
    order: str = "desc",
    order_by: str = "updatedAt",
    *,
    market: MarketTypeEnum | None = None,
    gateway: str | None = None,
    telegram_user_id: int | None = None,
  ) -> list[Trade]:
    """Return trades for an account with offset/limit pagination and configurable sort.

    Pass the account's *market* and *gateway*, and the *telegram_user_id*
    asking, whenever the answer goes to its owner (see ``_account_scope``).

    KNOWN LIMITATION: without them this filters by bare ``account_id``, which
    can match trades from more than one account if the id was reused across
    gateways (``uq_accounts_market_gateway_account_id``). The admin-facing callers
    (bot ``/atrades``, ``GET /v1/{account_id}/trades``) still do that.
    """
    _sortable = {
      "updatedAt": Trade.updatedAt,
      "createdAt": Trade.createdAt,
      "status": Trade.status,
      "symbol": Trade.symbol,
    }
    col = _sortable.get(order_by, Trade.updatedAt)
    sort_expr = col.desc() if order == "desc" else col.asc()
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(Trade)
          .where(*_account_scope(account_id, market, gateway, telegram_user_id))
          .order_by(sort_expr)
          .offset(offset)
          .limit(limit)
        )
        return list(result.scalars().all())
    except Exception as exc:
      log.exception("Failed to fetch trades for account_id=%s: %s", account_id, exc)
      return []

  async def list_all_by_account(
    self,
    account_id: str,
    *,
    market: MarketTypeEnum | None,
    gateway: str | None,
    telegram_user_id: int | None,
  ) -> list[Trade]:
    """Every trade of an account, oldest first, for the export.

    Same scoping as ``list_by_account``, which its owner sees page by page. One
    query rather than a loop over pages: a trade reported meanwhile would shift
    them, and a row would be missing or there twice.

    Raises on a database error. An empty list is an answer here ("no trades"),
    and must not also be what a failure looks like.
    """
    async with _session.get_session() as session:
      result = await session.execute(
        select(Trade)
        .where(*_account_scope(account_id, market, gateway, telegram_user_id))
        .order_by(Trade.createdAt, Trade.id)
      )
      return list(result.scalars().all())

  async def get_for_telegram_user(
    self,
    trade_id: uuid.UUID,
    telegram_user_id: int,
    platform: BotPlatformTypeEnum = BotPlatformTypeEnum.TELEGRAM,
  ) -> Trade | None:
    """Return the trade *trade_id* only if the bot user may see it.

    "May see it" means the trade's owning account (``account_owns_trade``) is
    one this user is linked to. Any of their linked accounts qualifies, not
    just the active one: a trade card stays actionable after the owner has
    switched to another account.

    Returning None for both "no such trade" and "not yours" is deliberate —
    the endpoint answers 404 either way rather than confirming that some other
    owner's trade id exists.
    """
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(Trade)
          .join(Account, Account.account_id == Trade.account_id)
          .join(AccountBotLink, AccountBotLink.account_id == Account.id)
          .where(
            Trade.id == trade_id,
            AccountBotLink.platform == platform,
            AccountBotLink.platform_user_id == str(telegram_user_id),
            account_owns_trade(
              Trade.account_id,
              Trade.market,
              Trade.gateway,
              platform=AccountBotLink.platform,
              platform_user_id=AccountBotLink.platform_user_id,
            ),
          )
        )
        return result.scalars().first()
    except Exception as exc:
      log.exception(
        "Failed to fetch trade id=%s for telegram_user_id=%s: %s",
        trade_id,
        telegram_user_id,
        exc,
      )
      return None

  async def count_by_account(
    self,
    account_id: str,
    *,
    market: MarketTypeEnum | None = None,
    gateway: str | None = None,
    telegram_user_id: int | None = None,
  ) -> int:
    """Return the total number of trades for an account.

    Same scoping, and same limitation without it, as ``list_by_account``.
    """
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(func.count())
          .select_from(Trade)
          .where(*_account_scope(account_id, market, gateway, telegram_user_id))
        )
        return result.scalar_one()
    except Exception as exc:
      log.exception("Failed to count trades for account_id=%s: %s", account_id, exc)
      return 0

  async def list_open_by_account(
    self,
    account_id: str,
    *,
    market: MarketTypeEnum | None = None,
    gateway: str | None = None,
    telegram_user_id: int | None = None,
  ) -> list[Trade]:
    """Return currently running (``is_running``) trades for an account, most
    recently updated first. Unpaginated — the number of positions a single
    account can have open at once is small by construction (one per
    symbol/strategy the worker allows).

    Same scoping, and same limitation without it, as ``list_by_account``.
    """
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(Trade)
          .where(*_account_scope(account_id, market, gateway, telegram_user_id))
          .where(Trade.is_running.is_(True))
          .order_by(Trade.updatedAt.desc())
        )
        return list(result.scalars().all())
    except Exception as exc:
      log.exception(
        "Failed to fetch open trades for account_id=%s: %s", account_id, exc
      )
      return []

  async def list_open_strategies(
    self, *, followed_only: bool = False
  ) -> dict[str, list[str]]:
    """The strategy of every running trade, grouped by worker id
    (``<market>-<gateway>-<account_id>``), one entry per trade. *followed_only*
    leaves out those whose exits their worker has no claim to.

    Raises on a failed read, unlike its neighbours: the caller decides from it
    whether a worker still needs an exit signal, and "nothing open" is the one
    answer that must not be made up.
    """
    query = select(Trade.market, Trade.gateway, Trade.account_id, Trade.strategy).where(
      Trade.is_running.is_(True)
    )
    if followed_only:
      query = query.where(Trade.follow_exits.is_(True))
    async with _session.get_session() as session:
      result = await session.execute(query)
      held: dict[str, list[str]] = {}
      for market, gateway, account_id, strategy in result.all():
        held.setdefault(compose_worker_id(market, gateway, account_id), []).append(
          strategy
        )
      return held

  async def follow_open(
    self,
    *,
    market: str,
    gateway: str,
    account_id: str,
    strategies: list[str] | None,
  ) -> None:
    """Have an account's running trades on *strategies* (``None`` for all) keep
    their exits. Raises on a failed write."""
    query = (
      update(Trade)
      .where(Trade.is_running.is_(True))
      .where(Trade.market == MarketTypeEnum(market))
      .where(Trade.gateway == gateway, Trade.account_id == account_id)
      .values(follow_exits=True)
    )
    if strategies is not None:
      query = query.where(Trade.strategy.in_(strategies))
    async with _session.get_session() as session:
      await session.execute(query)

  async def list_open_magics(self) -> dict[str, set[str]]:
    """The magic numbers MT5 positions are open under, each with its strategies.

    As reported by the workers, so it is the number a position really carries,
    whatever the map says by now. Raises on a failed read, like
    :meth:`list_open_strategies`.
    """
    async with _session.get_session() as session:
      result = await session.execute(
        select(Trade.strategy_code, Trade.strategy)
        .where(Trade.is_running.is_(True))
        .where(Trade.market == MarketTypeEnum.FOREX)
        .where(Trade.strategy_code != "")
        .distinct()
      )
      magics: dict[str, set[str]] = {}
      for magic, strategy in result.all():
        magics.setdefault(magic, set()).add(strategy)
      return magics

  async def list_distinct_strategies(self) -> list[str]:
    """Distinct non-empty ``strategy`` values seen on the ``trades`` table,
    alphabetically. Backs the admin FLAT strategy picker — a FLAT scoped to a
    strategy the broker has never observed is worthless, so the picker only
    offers ones a trade has actually carried."""
    try:
      async with _session.get_session() as session:
        result = await session.execute(
          select(Trade.strategy)
          .where(Trade.strategy.is_not(None))
          .where(Trade.strategy != "")
          .distinct()
          .order_by(Trade.strategy.asc())
        )
        return list(result.scalars().all())
    except Exception as exc:
      log.exception("Failed to list distinct strategies: %s", exc)
      return []
