"""Link, unlink, list and switch the accounts of a Telegram user."""

from __future__ import annotations

import asyncio

from fastapi import APIRouter, Depends, HTTPException, status

from broker.api.telegram.dependencies import NOT_LINKED_RESPONSE, get_linked_account
from broker.db.models import Account
from broker.interfaces import AccountRepository
from broker.openapi import AUTH_RESPONSES
from broker.providers import get_account_repository
from broker.schemas.telegram_schema import (
  LinkedAccountResponse,
  LinkRequest,
  SwitchAccountRequest,
)

router = APIRouter()


@router.post(
  "/link",
  summary="Link a Telegram user to an account via its link token",
  response_model=LinkedAccountResponse,
  responses={**AUTH_RESPONSES, 404: {"description": "Invalid link token."}},
)
async def link_account(
  body: LinkRequest,
  account_repo: AccountRepository = Depends(get_account_repository),
) -> LinkedAccountResponse:
  account = await account_repo.link_telegram(body.token, body.telegram_user_id)
  if account is None:
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND,
      detail="Invalid link token",
    )
  active = await account_repo.get_active_account(body.telegram_user_id)
  resp = LinkedAccountResponse.model_validate(account)
  resp.is_active = active is not None and active.id == account.id
  return resp


@router.get(
  "/{telegram_user_id}",
  summary="Get the account currently active for a Telegram user",
  response_model=LinkedAccountResponse,
  responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
)
async def get_account(
  account: Account = Depends(get_linked_account),
) -> LinkedAccountResponse:
  resp = LinkedAccountResponse.model_validate(account)
  resp.is_active = True
  return resp


@router.get(
  "/{telegram_user_id}/accounts",
  summary="List every account linked to a Telegram user",
  response_model=list[LinkedAccountResponse],
  responses=AUTH_RESPONSES,
)
async def list_accounts(
  telegram_user_id: int,
  account_repo: AccountRepository = Depends(get_account_repository),
) -> list[LinkedAccountResponse]:
  accounts, active = await asyncio.gather(
    account_repo.list_by_telegram_user_id(telegram_user_id),
    account_repo.get_active_account(telegram_user_id),
  )
  result: list[LinkedAccountResponse] = []
  for a in accounts:
    resp = LinkedAccountResponse.model_validate(a)
    resp.is_active = active is not None and active.id == a.id
    result.append(resp)
  return result


@router.post(
  "/{telegram_user_id}/active-account",
  summary="Switch which of a Telegram user's linked accounts is active",
  response_model=LinkedAccountResponse,
  responses={
    **AUTH_RESPONSES,
    404: {"description": "Account not found or not linked to this Telegram user."},
  },
)
async def set_active_account(
  telegram_user_id: int,
  body: SwitchAccountRequest,
  account_repo: AccountRepository = Depends(get_account_repository),
) -> LinkedAccountResponse:
  account = await account_repo.set_active_account(telegram_user_id, body.account_id)
  if account is None:
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND,
      detail="Account not found or not linked to this Telegram user",
    )
  resp = LinkedAccountResponse.model_validate(account)
  resp.is_active = True
  return resp


@router.post(
  "/{telegram_user_id}/unlink",
  summary="Unlink a Telegram user from their account",
  responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
)
async def unlink_account(
  telegram_user_id: int,
  account_repo: AccountRepository = Depends(get_account_repository),
) -> dict[str, str]:
  ok = await account_repo.unlink_telegram(telegram_user_id)
  if not ok:
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND,
      detail="No account linked to this Telegram user",
    )
  return {"status": "unlinked"}
