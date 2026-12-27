"""Trading accounts: register one, rotate its link token, link a Telegram user."""

import uuid as uuid_lib

from fastapi import APIRouter, Depends, HTTPException, status

from broker.interfaces import AccountRepository
from broker.logger import get_logger
from broker.openapi import AUTH_RESPONSES
from broker.providers import get_account_repository
from broker.schemas.account_schema import GATEWAYS_BY_MARKET, AccountResponse
from broker.schemas.admin_schema import (
  AdminLinkTelegramRequest,
  CreateAccountRequest,
  RotateTokenResponse,
)

log = get_logger(__name__)

router = APIRouter()


@router.post(
  "/accounts",
  tags=["accounts"],
  summary="Manually register a trading account",
  description=(
    "Pre-register an account (market, gateway, account_id) before it "
    "has traded or its worker has connected, so an admin can hand a link "
    "token to the end-user right away."
  ),
  status_code=status.HTTP_201_CREATED,
  responses={
    **AUTH_RESPONSES,
    409: {"description": "account_id already exists."},
    422: {"description": "gateway is not valid for market."},
  },
)
async def create_account(
  body: CreateAccountRequest,
  account_repo: AccountRepository = Depends(get_account_repository),
) -> AccountResponse:
  valid_gateways = GATEWAYS_BY_MARKET.get(body.market, [])
  if body.gateway not in valid_gateways:
    raise HTTPException(
      status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
      detail=f"gateway must be one of {valid_gateways} for market={body.market.value}",
    )

  account = await account_repo.create_account(
    body.account_id, body.market, body.gateway, body.account_name
  )
  if account is None:
    raise HTTPException(
      status_code=status.HTTP_409_CONFLICT,
      detail="account_id already exists",
    )
  log.info("Account manually created account_id=%s", body.account_id)
  resp = AccountResponse.model_validate(account)
  # create_account also mints the account's first link token; surface it so
  # the admin can hand it out without a second round trip.
  summary = (await account_repo.get_link_summaries([account.id])).get(account.id)
  if summary is not None:
    resp.link_token = summary.link_token
    resp.linked_user_ids = summary.linked_user_ids
  return resp


@router.post(
  "/accounts/{account_uuid}/link-token/rotate",
  tags=["accounts"],
  summary="Rotate an account's bot link token",
  description=(
    "Issue a fresh link token for the account, revoking every token that "
    "was still valid and unlinking every bot user currently linked to it: the "
    "new token is the only way back in, so hand it to whoever should have "
    "access now. The account is addressed by its row UUID (``accounts.id``, "
    "the ``id`` in ``GET /v1/accounts``) because a bare ``account_id`` may "
    "belong to more than one account."
  ),
  responses={
    **AUTH_RESPONSES,
    404: {"description": "Account not found."},
    422: {"description": "account_uuid is not a UUID."},
  },
)
async def rotate_link_token(
  account_uuid: uuid_lib.UUID,
  account_repo: AccountRepository = Depends(get_account_repository),
) -> RotateTokenResponse:
  rotated = await account_repo.rotate_link_token(account_uuid)
  if rotated is None:
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND,
      detail="Account not found",
    )
  account, new_token = rotated
  log.info(
    "Link token rotated for account_id=%s (uuid=%s)", account.account_id, account.id
  )
  return RotateTokenResponse(
    account_id=account.account_id,
    market=account.market,
    gateway=account.gateway,
    link_token=new_token,
  )


@router.post(
  "/accounts/{account_uuid}/link-telegram",
  tags=["accounts"],
  summary="Admin-link a Telegram user to an account",
  description=(
    "Bind a Telegram user to an account directly, without handing out a link "
    "token. The account is addressed by its row UUID (``accounts.id``) rather "
    "than the reusable bare ``account_id`` so the target is unambiguous. "
    "Additive and idempotent: re-linking the same user is a no-op, and other "
    "linked users are untouched."
  ),
  response_model=AccountResponse,
  responses={
    **AUTH_RESPONSES,
    404: {"description": "Account not found."},
  },
)
async def link_telegram_to_account(
  account_uuid: uuid_lib.UUID,
  body: AdminLinkTelegramRequest,
  account_repo: AccountRepository = Depends(get_account_repository),
) -> AccountResponse:
  account = await account_repo.admin_link_telegram(account_uuid, body.telegram_user_id)
  if account is None:
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND,
      detail="Account not found",
    )
  log.info(
    "Admin linked telegram_user_id=%s to account uuid=%s",
    body.telegram_user_id,
    account_uuid,
  )
  resp = AccountResponse.model_validate(account)
  summary = (await account_repo.get_link_summaries([account.id])).get(account.id)
  if summary is not None:
    resp.link_token = summary.link_token
    resp.linked_user_ids = summary.linked_user_ids
  return resp
