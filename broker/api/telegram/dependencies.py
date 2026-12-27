"""What the Telegram endpoints share: who is calling, and which trade they own."""

from __future__ import annotations

import uuid

from fastapi import Depends, HTTPException, status

from broker.db.models import Account, Trade
from broker.interfaces import AccountRepository, TradeRepository
from broker.providers import get_account_repository, get_trade_repository

NOT_LINKED_RESPONSE = {404: {"description": "No account linked to this Telegram user."}}
NO_SUCH_TRADE_RESPONSE = {
  404: {
    "description": "No such trade, or it belongs to an account you aren't linked to."
  }
}


async def get_linked_account(
  telegram_user_id: int,
  account_repo: AccountRepository = Depends(get_account_repository),
) -> Account:
  """Resolve the *active* account for ``telegram_user_id`` or raise 404.

  A Telegram user may have several linked accounts; single-account endpoints
  (trades, flat, prevent, unlink, status) all act on whichever one is
  currently active — see ``AccountRepository.get_active_account``.
  """
  account = await account_repo.get_active_account(telegram_user_id)
  if account is None:
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND,
      detail="No account linked to this Telegram user",
    )
  return account


async def get_own_trade(
  telegram_user_id: int,
  trade_id: uuid.UUID,
  trades_repo: TradeRepository = Depends(get_trade_repository),
) -> Trade:
  """Resolve a trade the caller is entitled to act on, or raise 404.

  Unlike :func:`get_linked_account`, this checks the trade against *every*
  account the user is linked to rather than the active one: a trade card sits
  in the chat long after its owner has switched accounts, and its buttons must
  keep working.
  """
  trade = await trades_repo.get_for_telegram_user(trade_id, telegram_user_id)
  if trade is None:
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND,
      detail="Trade not found",
    )
  return trade


def command_scope(account_id: str, *, strategy: str | None, symbol: str | None) -> str:
  parts = [
    f"strategy={strategy}" if strategy else None,
    f"symbol={symbol}" if symbol else None,
    f"account={account_id}",
  ]
  return ", ".join(p for p in parts if p)
