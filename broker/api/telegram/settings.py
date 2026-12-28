"""Settings the owner of an account keeps for it."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, status

from broker.api.telegram.dependencies import NOT_LINKED_RESPONSE, get_linked_account
from broker.constants import (
  ACCOUNT_SETTING_MAX_OPEN_ORDERS,
  ACCOUNT_SETTING_RISK_LEVEL,
  MAX_OPEN_ORDERS_KEY,
)
from broker.db.models import Account
from broker.interfaces import AccountRepository, SettingRepository, SignalPublisher
from broker.logger import get_logger
from broker.openapi import AUTH_RESPONSES
from broker.providers import (
  get_account_repository,
  get_publisher,
  get_setting_repository,
)
from broker.schemas.account_schema import AccountSettings
from broker.schemas.telegram_schema import (
  MaxOpenOrdersRequest,
  MaxOpenOrdersResponse,
  RiskLevelBody,
  RiskLevelRequest,
)
from broker.services.account_settings_service import (
  account_settings_lock,
  parse_account_settings,
  parse_global_max_open_orders,
  push_worker_settings_update,
  resolve_account_settings,
)

log = get_logger(__name__)

router = APIRouter()


# ── Per-account settings ─────────────────────────────────────────
# The owner's own copy of a setting the broker otherwise defaults globally.
# Unlike /prevent — a directive that happens to be remembered — these are
# plain stored values, so they live under /settings rather than /commands.


async def _store_and_push(
  account: Account,
  patch: dict,
  *,
  account_repo: AccountRepository,
  setting_repo: SettingRepository,
  publisher: SignalPublisher,
) -> tuple[AccountSettings, int]:
  """Merge *patch* into the account's settings and push the block to its worker.

  Returns the block and the broker-wide cap it was resolved with. That cap is read
  before the write, so a database that cannot answer fails the command with nothing
  changed, instead of pushing the built-in cap over the configured one.

  The whole resolved block goes out, not just the field that changed: the worker
  applies it through the same code path as the handshake, and that path reads every
  setting it knows.
  """
  async with account_settings_lock(account.account_id, account.market, account.gateway):
    try:
      raw_cap = await setting_repo.get_strict(MAX_OPEN_ORDERS_KEY)
    except Exception as exc:
      log.exception("Could not read %s: %s", MAX_OPEN_ORDERS_KEY, exc)
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to read broker settings; nothing was changed",
      ) from exc
    stored = await account_repo.update_settings(account.id, patch)
    if stored is None:
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to persist account settings",
      )
    global_value = parse_global_max_open_orders(raw_cap)
    resolved = resolve_account_settings(
      parse_account_settings(stored, account.account_id),
      global_max_open_orders=global_value,
    )
    await push_worker_settings_update(
      publisher,
      account_id=account.account_id,
      market=account.market,
      gateway=account.gateway,
      settings=resolved,
    )
  return resolved, global_value


@router.get(
  "/{telegram_user_id}/settings/max-open-orders",
  summary="Read the open-position cap for the caller's account",
  response_model=MaxOpenOrdersResponse,
  responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
)
async def get_max_open_orders(
  account: Account = Depends(get_linked_account),
  setting_repo: SettingRepository = Depends(get_setting_repository),
) -> MaxOpenOrdersResponse:
  """Return the cap this account's worker runs on, and where it came from.

  Reads the account row rather than the resolved block so it can tell the two
  apart: the bot needs to show whether the number is the owner's own or
  inherited, and whether there is an override to clear.
  """
  global_value = parse_global_max_open_orders(
    await setting_repo.get(MAX_OPEN_ORDERS_KEY)
  )
  own = parse_account_settings(account.settings, account.account_id).max_open_orders
  return MaxOpenOrdersResponse(
    max_open_orders=global_value if own is None else own,
    source="global" if own is None else "account",
    global_max_open_orders=global_value,
  )


@router.post(
  "/{telegram_user_id}/settings/max-open-orders",
  summary="Set the open-position cap for the caller's account",
  response_model=MaxOpenOrdersResponse,
  responses={
    **AUTH_RESPONSES,
    **NOT_LINKED_RESPONSE,
    500: {"description": "Failed to persist account settings."},
  },
)
async def set_max_open_orders(
  body: MaxOpenOrdersRequest,
  account: Account = Depends(get_linked_account),
  account_repo: AccountRepository = Depends(get_account_repository),
  setting_repo: SettingRepository = Depends(get_setting_repository),
  publisher: SignalPublisher = Depends(get_publisher),
) -> MaxOpenOrdersResponse:
  """Store the owner's cap for this account and push it to their worker.

  Persist before publishing, for the same reason ``/prevent`` does: the stored
  value is what the WORKER_CONNECTED_ACK replays on every (re)connect, so it —
  not the push — is what makes the setting stick. A DB failure therefore fails
  the command outright, while a failed push leaves the value recorded for the
  worker's next handshake.

  ``max_open_orders: null`` writes the key back as null, which reads as "this
  account has no override" and hands it back to the global default. The blob
  is a JSONB merge, so the key stays present with a null value rather than
  being removed — both spell the same thing to
  :func:`resolve_account_settings`.
  """
  resolved, global_value = await _store_and_push(
    account,
    {ACCOUNT_SETTING_MAX_OPEN_ORDERS: body.max_open_orders},
    account_repo=account_repo,
    setting_repo=setting_repo,
    publisher=publisher,
  )

  log.info(
    "Telegram max_open_orders account_id=%s -> %s (global=%s)",
    account.account_id,
    body.max_open_orders,
    global_value,
  )
  return MaxOpenOrdersResponse(
    max_open_orders=resolved.max_open_orders,
    source="global" if body.max_open_orders is None else "account",
    global_max_open_orders=global_value,
  )


@router.get(
  "/{telegram_user_id}/settings/risk-level",
  summary="Read the risk level of the caller's account",
  response_model=RiskLevelBody,
  responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
)
async def get_risk_level(
  account: Account = Depends(get_linked_account),
) -> RiskLevelBody:
  """Return the level the owner picked, ``0`` when they left it on default.

  What a worker runs on can still differ: on default it may follow its own
  ``.env``, which the broker does not know.
  """
  settings = parse_account_settings(account.settings, account.account_id)
  return RiskLevelBody(risk_level=settings.risk_level)


@router.post(
  "/{telegram_user_id}/settings/risk-level",
  summary="Set the risk level of the caller's account",
  response_model=RiskLevelBody,
  responses={
    **AUTH_RESPONSES,
    **NOT_LINKED_RESPONSE,
    409: {"description": "`account_id` is not the active account."},
    500: {"description": "Failed to persist account settings."},
  },
)
async def set_risk_level(
  body: RiskLevelRequest,
  account: Account = Depends(get_linked_account),
  account_repo: AccountRepository = Depends(get_account_repository),
  setting_repo: SettingRepository = Depends(get_setting_repository),
  publisher: SignalPublisher = Depends(get_publisher),
) -> RiskLevelBody:
  """Store the owner's risk level and push it to their worker.

  Persisted before it is published, and pushed as the whole resolved block, for
  the reasons given on :func:`set_max_open_orders`. ``account_id`` is the account the
  bot showed: the owner may have switched to another one since.
  """
  if body.account_id is not None and body.account_id != account.id:
    raise HTTPException(
      status_code=status.HTTP_409_CONFLICT,
      detail="Another account is active now; nothing was changed",
    )
  resolved, _ = await _store_and_push(
    account,
    {ACCOUNT_SETTING_RISK_LEVEL: body.risk_level},
    account_repo=account_repo,
    setting_repo=setting_repo,
    publisher=publisher,
  )

  log.info(
    "Telegram risk_level account_id=%s -> %s", account.account_id, body.risk_level
  )
  return RiskLevelBody(risk_level=resolved.risk_level)
