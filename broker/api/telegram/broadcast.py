"""Opt in to or out of live trade-card DMs."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, status

from broker.api.telegram.dependencies import NOT_LINKED_RESPONSE, get_linked_account
from broker.db.models import Account
from broker.interfaces import TradeBroadcastRepository
from broker.openapi import AUTH_RESPONSES
from broker.providers import get_trade_broadcast_repository
from broker.schemas.telegram_schema import (
  BroadcastBulkSubscriptionResponse,
  BroadcastSubscriptionResponse,
)

router = APIRouter()


# ── Trade-card opt-in ────────────────────────────────────────────
# A per-account preference: it follows the caller's *active* account (the one
# ``/switch`` selects) exactly as ``/flat`` or ``/maxorders`` do, so a user
# with accounts A and B can have cards on for A and off for B. That makes
# these account-scoped like the rest — 404 when nothing is linked.
#
# ``…/subscribe-all`` and ``…/unsubscribe-all`` are the bulk form: one switch
# over every account the caller holds, for a user who wants all of them on (or
# off) without a ``/switch`` round per account. They need no active account,
# only at least one link.


def _subscription_response(
  account: Account, subscribed: bool
) -> BroadcastSubscriptionResponse:
  return BroadcastSubscriptionResponse(
    subscribed=subscribed,
    account_id=account.account_id,
    market=account.market,
    gateway=account.gateway,
  )


@router.get(
  "/{telegram_user_id}/broadcast",
  summary="Whether live trade-card DMs are on for the caller's active account",
  response_model=BroadcastSubscriptionResponse,
  responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
)
async def get_broadcast_subscription(
  telegram_user_id: int,
  account: Account = Depends(get_linked_account),
  broadcast_repo: TradeBroadcastRepository = Depends(get_trade_broadcast_repository),
) -> BroadcastSubscriptionResponse:
  subscribed = await broadcast_repo.is_subscribed(telegram_user_id, account.id)
  return _subscription_response(account, subscribed)


@router.post(
  "/{telegram_user_id}/broadcast/subscribe",
  summary="Opt in to live trade-card DMs for the caller's active account",
  response_model=BroadcastSubscriptionResponse,
  responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
)
async def subscribe_broadcast(
  telegram_user_id: int,
  account: Account = Depends(get_linked_account),
  broadcast_repo: TradeBroadcastRepository = Depends(get_trade_broadcast_repository),
) -> BroadcastSubscriptionResponse:
  ok = await broadcast_repo.subscribe(telegram_user_id, account.id)
  if not ok:
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to update broadcast subscription",
    )
  return _subscription_response(account, True)


@router.post(
  "/{telegram_user_id}/broadcast/unsubscribe",
  summary="Opt out of live trade-card DMs for the caller's active account",
  response_model=BroadcastSubscriptionResponse,
  responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
)
async def unsubscribe_broadcast(
  telegram_user_id: int,
  account: Account = Depends(get_linked_account),
  broadcast_repo: TradeBroadcastRepository = Depends(get_trade_broadcast_repository),
) -> BroadcastSubscriptionResponse:
  ok = await broadcast_repo.unsubscribe(telegram_user_id, account.id)
  if not ok:
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to update broadcast subscription",
    )
  return _subscription_response(account, False)


def _bulk_subscription_response(
  links: int | None, subscribed: bool
) -> BroadcastBulkSubscriptionResponse:
  """Map the repository's count to a response: ``None`` is a failed write
  (500), ``0`` means the caller holds no link at all (404)."""
  if links is None:
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to update broadcast subscription",
    )
  if links == 0:
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND,
      detail="No account linked to this Telegram user",
    )
  return BroadcastBulkSubscriptionResponse(subscribed=subscribed, accounts=links)


@router.post(
  "/{telegram_user_id}/broadcast/subscribe-all",
  summary="Opt in to live trade-card DMs for every account the caller holds",
  response_model=BroadcastBulkSubscriptionResponse,
  responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
)
async def subscribe_all_broadcast(
  telegram_user_id: int,
  broadcast_repo: TradeBroadcastRepository = Depends(get_trade_broadcast_repository),
) -> BroadcastBulkSubscriptionResponse:
  links = await broadcast_repo.subscribe_all(telegram_user_id)
  return _bulk_subscription_response(links, True)


@router.post(
  "/{telegram_user_id}/broadcast/unsubscribe-all",
  summary="Opt out of live trade-card DMs for every account the caller holds",
  response_model=BroadcastBulkSubscriptionResponse,
  responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
)
async def unsubscribe_all_broadcast(
  telegram_user_id: int,
  broadcast_repo: TradeBroadcastRepository = Depends(get_trade_broadcast_repository),
) -> BroadcastBulkSubscriptionResponse:
  links = await broadcast_repo.unsubscribe_all(telegram_user_id)
  return _bulk_subscription_response(links, False)
