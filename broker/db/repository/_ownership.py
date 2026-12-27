"""
broker/db/repository/_ownership.py — which account a trade belongs to.

``accounts`` is unique on (market, gateway, account_id), but ``gateway`` may be
missing on either side: on a trade or an account written before the column
existed, or reported by a worker that leaves it out. This is the one rule for
that case, shared by every query that shows an owner a trade, lets them close it
or sends them its card, so those three can never disagree.
"""

from __future__ import annotations

from sqlalchemy import ColumnElement, and_, or_, select
from sqlalchemy.orm import aliased

from broker.db.models import Account, AccountBotLink
from broker.schemas.account_schema import MarketTypeEnum
from broker.schemas.core import BotPlatformTypeEnum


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
