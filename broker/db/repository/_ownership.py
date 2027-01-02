"""
broker/db/repository/_ownership.py — which account a trade, or a worker,
belongs to.

``accounts`` is unique on (market, gateway, account_id), but ``gateway`` may be
missing on either side: on a trade or an account written before the column
existed, or reported by a worker that leaves it out. This is the one rule for
that case, shared by every query that shows an owner a trade, lets them close it
or sends them its card, so those three can never disagree.

``account_owns_trade`` answers it for a stored trade. ``select_worker_account``
answers it for a worker that connects or reports, whose gateway is written onto
the row it finds: the wrong row there would hand its trades to another owner,
and ``account_owns_trade`` could not tell afterwards.
"""

from __future__ import annotations

from sqlalchemy import ColumnElement, Select, and_, case, func, or_, select
from sqlalchemy.orm import aliased

from broker.db.models import Account, AccountBotLink
from broker.schemas.account_schema import (
  GATEWAYS_BY_MARKET,
  MarketTypeEnum,
  clean_gateway,
)
from broker.schemas.core import BotPlatformTypeEnum


def stored_gateway(column: ColumnElement[str | None]) -> ColumnElement[str | None]:
  """A ``gateway`` column with a blank value read as NULL. Earlier versions stored
  the empty string when a worker sent one; nothing writes it any more."""
  return case((func.trim(column) == "", None), else_=column)


def is_only_gateway(market: MarketTypeEnum, gateway: str) -> bool:
  """Only this gateway can safely claim an account or trade missing its gateway."""
  return GATEWAYS_BY_MARKET.get(market) == [gateway.strip().upper()]


def select_worker_account(
  account_id: str, market: MarketTypeEnum, gateway: str | None
) -> Select[tuple[Account]]:
  """The ``Account`` rows a worker on *gateway* may take for its own, best first.

  The row on its exact gateway comes first. A row without a gateway follows only
  if *gateway* is the one gateway its market has (``GATEWAYS_BY_MARKET``): the
  account can then be on no other, so this is its own worker filling in what the
  row never stored. A worker on any other gateway may belong to somebody else who
  has the same account id, and gets a row of its own. That holds for a row nobody
  is linked to as well, because its link token may already have been handed out.
  Workers type the name themselves, so case and outer spaces do not make it another
  gateway here.

  A worker that names no gateway, or a blank one, matches only rows that have
  none.
  """
  gateway = clean_gateway(gateway)
  account_gateway = stored_gateway(Account.gateway)
  on_gateway = account_gateway == gateway
  if gateway and is_only_gateway(market, gateway):
    on_gateway = or_(on_gateway, account_gateway.is_(None))
  return (
    select(Account)
    .where(Account.account_id == account_id, Account.market == market, on_gateway)
    # Without an order the choice is up to Postgres, so repeated calls could pick
    # different rows and leave two of them for one logical account.
    .order_by(account_gateway.is_(None))
  )


def account_owns_trade(
  account_id: ColumnElement[str],
  market: ColumnElement[MarketTypeEnum | None],
  gateway: ColumnElement[str | None],
  *,
  platform: ColumnElement[BotPlatformTypeEnum],
  platform_user_id: ColumnElement[str | None],
) -> ColumnElement[bool]:
  """Whether the ``Account`` row of the enclosing query owns the trade described
  by *account_id*, *market* and *gateway* (``Trade`` columns, or literals), as
  far as the bot user *platform* + *platform_user_id* is concerned.

  The same gateway on both sides settles it. When either side has none, the
  account owns the trade only while no other account with the same id and market
  could, and a trade two of them could own is hidden from both. Another account
  could own it when:

  * it is on the trade's gateway, or on any gateway if the trade has none;
  * it has no gateway itself and is linked to a bot user.

  An account this bot user is linked to as well does not make the trade
  ambiguous: whichever of the two it belongs to, it is theirs. One on the trade's
  own gateway still takes it, so the trade is listed under the right account.

  KNOWN LIMITATION: an unlinked account without a gateway is taken for a
  leftover, because ``_upsert_account`` adds one next to the real row for each
  worker that reports trades without a gateway. A separate account looks the
  same while nobody is linked to it: before its first link, after ``/unlink`` or
  after a token rotation. Until somebody links to it, the trades its worker
  reports without a gateway are shown to the owner of the other account with
  that id and market.
  """
  gateway = stored_gateway(gateway)
  # Aliases, because the enclosing query may join ``account_bot_links`` itself
  # and the subqueries would then read that one row instead of the table. The
  # explicit correlation is for the columns that come from further out than the
  # next query: SQLAlchemy reaches one level by default, and would read all of
  # ``trades`` here rather than the row being judged.
  other = aliased(Account)
  other_link = aliased(AccountBotLink)
  other_is_linked = (
    select(other_link.id).where(other_link.account_id == other.id).exists()
  )
  held_link = aliased(AccountBotLink)
  other_is_held_by_the_user = (
    select(held_link.id)
    .where(
      held_link.account_id == other.id,
      held_link.platform == platform,
      held_link.platform_user_id == platform_user_id,
    )
    .correlate_except(held_link)
    .exists()
  )
  other_claimant = (
    select(other.id)
    .where(
      other.id != Account.id,
      other.account_id == account_id,
      other.market == market,
      or_(
        other.gateway == gateway,
        and_(
          or_(
            and_(other.gateway.is_not(None), gateway.is_(None)),
            and_(other.gateway.is_(None), other_is_linked),
          ),
          ~other_is_held_by_the_user,
        ),
      ),
    )
    .correlate_except(other)
    .exists()
  )
  return and_(
    Account.account_id == account_id,
    Account.market == market,
    or_(
      Account.gateway == gateway,
      and_(or_(Account.gateway.is_(None), gateway.is_(None)), ~other_claimant),
    ),
  )
