"""Directives for the caller's own worker: FLAT, and block or allow entries."""

from __future__ import annotations

from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, status

from broker.api.telegram.dependencies import (
  NOT_LINKED_RESPONSE,
  command_scope,
  get_linked_account,
)
from broker.constants import ACCOUNT_SETTING_SIGNAL_BLOCKED
from broker.db.models import Account
from broker.interfaces import AccountRepository, SignalBroadcaster, SignalPublisher
from broker.logger import get_logger
from broker.openapi import AUTH_RESPONSES
from broker.providers import (
  get_account_repository,
  get_publisher,
  get_signal_broadcaster,
)
from broker.schemas.publisher_schema import AdminActionEnum
from broker.schemas.telegram_schema import (
  CommandResultResponse,
  FlatCommandRequest,
  PreventCommandRequest,
)
from broker.services.account_settings_service import account_settings_lock

log = get_logger(__name__)

router = APIRouter()


@router.post(
  "/{telegram_user_id}/commands/flat",
  summary="Flat (close) positions for the caller's account",
  response_model=CommandResultResponse,
  responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
)
async def flat(
  body: FlatCommandRequest,
  account: Account = Depends(get_linked_account),
  publisher: SignalPublisher = Depends(get_publisher),
  broadcaster: SignalBroadcaster = Depends(get_signal_broadcaster),
) -> CommandResultResponse:
  flatted_at = datetime.now(timezone.utc)
  await publisher.publish_admin_signal(
    action=AdminActionEnum.FLAT,
    timestamp=flatted_at,
    strategy=body.strategy,
    symbol=body.symbol,
    account_id=account.account_id,
    market=account.market,
    gateway=account.gateway,
  )
  await broadcaster.record_admin_flat(
    timestamp=flatted_at,
    strategy=body.strategy,
    symbol=body.symbol,
    account_id=account.account_id,
    market=account.market,
    gateway=account.gateway,
  )
  scope = command_scope(account.account_id, strategy=body.strategy, symbol=body.symbol)
  log.info("Telegram FLAT published scope=%s", scope)
  return CommandResultResponse(action=AdminActionEnum.FLAT.value, scope=scope)


@router.post(
  "/{telegram_user_id}/commands/prevent",
  summary="Block or allow new entries for the caller's account",
  response_model=CommandResultResponse,
  responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
)
async def prevent(
  body: PreventCommandRequest,
  account: Account = Depends(get_linked_account),
  publisher: SignalPublisher = Depends(get_publisher),
  account_repo: AccountRepository = Depends(get_account_repository),
) -> CommandResultResponse:
  action = (
    AdminActionEnum.BLOCK_SIGNAL if body.enabled else AdminActionEnum.ALLOW_SIGNAL
  )
  # Persist before publishing, not after. The ADMIN signal only reaches a
  # worker that is connected *right now*; ``accounts.settings`` is what the
  # WORKER_CONNECTED_ACK replays on every (re)connect, so it — not the
  # publish — is what makes the command stick. Doing it in this order means a
  # DB failure fails the command outright (nothing published, nothing half
  # applied), while a NATS failure still leaves the intent recorded for the
  # worker to pick up when it comes back.
  # Under the lock, so that no settings block composed before this write is pushed
  # after it.
  async with account_settings_lock(account.account_id, account.market, account.gateway):
    settings = await account_repo.update_settings(
      account.id, {ACCOUNT_SETTING_SIGNAL_BLOCKED: body.enabled}
    )
    if settings is None:
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to persist account settings",
      )

    await publisher.publish_admin_signal(
      action=action,
      timestamp=datetime.now(timezone.utc),
      account_id=account.account_id,
      market=account.market,
      gateway=account.gateway,
    )
  scope = command_scope(account.account_id, strategy=None, symbol=None)
  log.info("Telegram %s published scope=%s settings=%s", action.value, scope, settings)
  return CommandResultResponse(action=action.value, scope=scope, settings=settings)
