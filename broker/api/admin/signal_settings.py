"""Settings that decide which signals go through, and how they are announced."""

from fastapi import APIRouter, Depends, HTTPException, status

from broker.api.admin.worker_push import push_crypto_leverage_init
from broker.constants import (
  CRYPTO_ALLOWED_SYMBOL_KEY,
  NOTIFICATION_INCLUDE_SIGNAL_RAW,
  SIGNAL_BLOCKED,
  SILENT_SIGNAL,
)
from broker.helpers import emoji_constants as em
from broker.interfaces import (
  AccountRepository,
  Notifier,
  SettingRepository,
  SignalPublisher,
)
from broker.logger import get_logger
from broker.openapi import AUTH_RESPONSES
from broker.providers import (
  get_account_repository,
  get_admin_notifier,
  get_publisher,
  get_setting_repository,
)
from broker.schemas.admin_schema import (
  CryptoAllowedSymbolRequest,
  SettingToggleResponse,
  SettingValueResponse,
)

log = get_logger(__name__)

router = APIRouter()


@router.get(
  "/settings",
  tags=["settings"],
  summary="Read broker toggle settings",
  response_model=list[SettingToggleResponse],
  responses=AUTH_RESPONSES,
)
async def get_settings(
  setting_repo: SettingRepository = Depends(get_setting_repository),
) -> list[SettingToggleResponse]:
  """Return the current state of the runtime broker toggles (unset = '0')."""
  keys = (SIGNAL_BLOCKED, SILENT_SIGNAL, NOTIFICATION_INCLUDE_SIGNAL_RAW)
  results: list[SettingToggleResponse] = []
  for key in keys:
    value = await setting_repo.get(key) or "0"
    state_label = "ENABLED" if value == "1" else "DISABLED"
    results.append(SettingToggleResponse(setting=key, value=value, state=state_label))
  return results


@router.post(
  "/settings/block-signal",
  tags=["settings"],
  summary="Toggle signal blocking",
  responses={
    **AUTH_RESPONSES,
    500: {"description": "Failed to persist the setting."},
  },
)
async def toggle_block_signal(
  setting_repo: SettingRepository = Depends(get_setting_repository),
  notifier: Notifier = Depends(get_admin_notifier),
) -> SettingToggleResponse:
  """Toggle SIGNAL_BLOCKED between '1' (enabled) and '0' (disabled)."""
  current = await setting_repo.get(SIGNAL_BLOCKED)
  new_value = "0" if current == "1" else "1"

  ok = await setting_repo.set(SIGNAL_BLOCKED, new_value)
  if not ok:
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to update broker setting",
    )

  state_label = "ENABLED" if new_value == "1" else "DISABLED"
  log.info("SIGNAL_BLOCKED toggled: %s -> %s", current, new_value)

  await notifier.send_message(
    f"{em.GEAR} <b>Broker setting changed</b>\n"
    f"Setting: <code>{SIGNAL_BLOCKED}</code>\n"
    f"Signal blocked: <b>{state_label}</b>\n"
  )

  return SettingToggleResponse(
    setting=SIGNAL_BLOCKED, value=new_value, state=state_label
  )


@router.post(
  "/settings/silent-signal",
  tags=["settings"],
  summary="Toggle silent signal",
  responses={
    **AUTH_RESPONSES,
    500: {"description": "Failed to persist the setting."},
  },
)
async def toggle_silent_signal(
  setting_repo: SettingRepository = Depends(get_setting_repository),
  notifier: Notifier = Depends(get_admin_notifier),
) -> SettingToggleResponse:
  """Toggle SILENT_SIGNAL between '1' (enabled) and '0' (disabled)."""
  current = await setting_repo.get(SILENT_SIGNAL)
  new_value = "0" if current == "1" else "1"

  ok = await setting_repo.set(SILENT_SIGNAL, new_value)
  if not ok:
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to update broker setting",
    )

  state_label = "ENABLED" if new_value == "1" else "DISABLED"
  log.info("SILENT_SIGNAL toggled: %s -> %s", current, new_value)

  await notifier.send_message(
    f"{em.GEAR} <b>Broker setting changed</b>\n"
    f"Setting: <code>{SILENT_SIGNAL}</code>\n"
    f"Silent signal: <b>{state_label}</b>\n"
  )

  return SettingToggleResponse(
    setting=SILENT_SIGNAL, value=new_value, state=state_label
  )


@router.post(
  "/settings/include-signal-raw",
  tags=["settings"],
  summary="Toggle raw signal inclusion in notifications",
  responses={
    **AUTH_RESPONSES,
    500: {"description": "Failed to persist the setting."},
  },
)
async def toggle_include_signal_raw(
  setting_repo: SettingRepository = Depends(get_setting_repository),
  notifier: Notifier = Depends(get_admin_notifier),
) -> SettingToggleResponse:
  """Toggle NOTIFICATION_INCLUDE_SIGNAL_RAW between '1' (enabled) and '0' (disabled)."""
  current = await setting_repo.get(NOTIFICATION_INCLUDE_SIGNAL_RAW)
  new_value = "0" if current == "1" else "1"

  ok = await setting_repo.set(NOTIFICATION_INCLUDE_SIGNAL_RAW, new_value)
  if not ok:
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to update broker setting",
    )

  state_label = "ENABLED" if new_value == "1" else "DISABLED"
  log.info("NOTIFICATION_INCLUDE_SIGNAL_RAW toggled: %s -> %s", current, new_value)

  await notifier.send_message(
    f"{em.GEAR} <b>Broker setting changed</b>\n"
    f"Setting: <code>{NOTIFICATION_INCLUDE_SIGNAL_RAW}</code>\n"
    f"Include signal raw: <b>{state_label}</b>\n"
  )

  return SettingToggleResponse(
    setting=NOTIFICATION_INCLUDE_SIGNAL_RAW, value=new_value, state=state_label
  )


@router.get(
  "/settings/crypto-allowed-symbol",
  tags=["settings"],
  summary="Get the crypto allowed-symbol list",
  response_model=SettingValueResponse,
  responses=AUTH_RESPONSES,
)
async def get_crypto_allowed_symbol(
  setting_repo: SettingRepository = Depends(get_setting_repository),
) -> SettingValueResponse:
  """Current CRYPTO_ALLOWED_SYMBOL_KEY value (empty string if unset)."""
  value = await setting_repo.get(CRYPTO_ALLOWED_SYMBOL_KEY) or ""
  return SettingValueResponse(setting=CRYPTO_ALLOWED_SYMBOL_KEY, value=value)


@router.post(
  "/settings/crypto-allowed-symbol",
  tags=["settings"],
  summary="Set the crypto allowed-symbol list",
  responses={
    **AUTH_RESPONSES,
    500: {"description": "Failed to persist the setting."},
  },
)
async def set_crypto_allowed_symbol(
  body: CryptoAllowedSymbolRequest,
  setting_repo: SettingRepository = Depends(get_setting_repository),
  notifier: Notifier = Depends(get_admin_notifier),
  publisher: SignalPublisher = Depends(get_publisher),
  account_repo: AccountRepository = Depends(get_account_repository),
) -> SettingValueResponse:
  """Set CRYPTO_ALLOWED_SYMBOL_KEY and push SYSTEM CRYPTO_LEVERAGE_INIT to each
  crypto worker (they also pick it up on their next connect)."""
  symbols = list(dict.fromkeys(s.strip().upper() for s in body.symbols if s.strip()))
  if not symbols:
    raise HTTPException(
      status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
      detail="symbols must contain at least one non-empty value",
    )
  value = ",".join(symbols)

  ok = await setting_repo.set(CRYPTO_ALLOWED_SYMBOL_KEY, value)
  if not ok:
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to update broker setting",
    )

  log.info("%s updated -> %s", CRYPTO_ALLOWED_SYMBOL_KEY, value)
  await notifier.send_message(
    f"{em.GEAR} <b>Broker setting changed</b>\n"
    f"Setting: <code>{CRYPTO_ALLOWED_SYMBOL_KEY}</code>\n"
    f"Symbols: <b>{value}</b>\n"
  )

  await push_crypto_leverage_init(publisher, setting_repo, account_repo)

  return SettingValueResponse(setting=CRYPTO_ALLOWED_SYMBOL_KEY, value=value)
