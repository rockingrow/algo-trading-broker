"""Settings the workers trade by: leverage, open-position cap and magic numbers."""

import json

from fastapi import APIRouter, Depends, HTTPException, status

from broker.api.admin.worker_push import push_crypto_leverage_init, push_max_open_orders
from broker.api.worker_keys import strategy_announcer
from broker.constants import (
  CRYPTO_MAX_LEVERAGE_KEY,
  MAX_OPEN_ORDERS_KEY,
  STRATEGY_MAGIC_MAP_KEY,
)
from broker.helpers import emoji_constants as em
from broker.interfaces import (
  AccountRepository,
  Notifier,
  SettingRepository,
  SignalPublisher,
  TradeRepository,
)
from broker.logger import get_logger
from broker.openapi import AUTH_RESPONSES
from broker.providers import (
  get_account_repository,
  get_admin_notifier,
  get_publisher,
  get_setting_repository,
  get_trade_repository,
  get_worker_key_service,
)
from broker.schemas.admin_schema import (
  CryptoMaxLeverageRequest,
  MaxOpenOrdersRequest,
  SettingValueResponse,
  StrategyMagicMapRequest,
)
from broker.services.account_settings_service import parse_global_max_open_orders
from broker.services.nats_service import parse_strategy_magic_map
from broker.services.worker_key_service import WorkerKeyService

log = get_logger(__name__)

router = APIRouter()


@router.get(
  "/settings/crypto-max-leverage",
  tags=["settings"],
  summary="Get the default crypto leverage",
  response_model=SettingValueResponse,
  responses=AUTH_RESPONSES,
)
async def get_crypto_max_leverage(
  setting_repo: SettingRepository = Depends(get_setting_repository),
) -> SettingValueResponse:
  """Current CRYPTO_MAX_LEVERAGE_KEY value (empty string if unset)."""
  value = await setting_repo.get(CRYPTO_MAX_LEVERAGE_KEY) or ""
  return SettingValueResponse(setting=CRYPTO_MAX_LEVERAGE_KEY, value=value)


@router.post(
  "/settings/crypto-max-leverage",
  tags=["settings"],
  summary="Set the default crypto leverage",
  responses={
    **AUTH_RESPONSES,
    500: {"description": "Failed to persist the setting."},
  },
)
async def set_crypto_max_leverage(
  body: CryptoMaxLeverageRequest,
  setting_repo: SettingRepository = Depends(get_setting_repository),
  notifier: Notifier = Depends(get_admin_notifier),
  publisher: SignalPublisher = Depends(get_publisher),
  account_repo: AccountRepository = Depends(get_account_repository),
) -> SettingValueResponse:
  """Set CRYPTO_MAX_LEVERAGE_KEY and push SYSTEM CRYPTO_LEVERAGE_INIT to each
  crypto worker (they also pick it up on their next connect). Must be a
  positive integer (enforced by CryptoMaxLeverageRequest)."""
  value = str(body.default_leverage)

  ok = await setting_repo.set(CRYPTO_MAX_LEVERAGE_KEY, value)
  if not ok:
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to update broker setting",
    )

  log.info("%s updated -> %s", CRYPTO_MAX_LEVERAGE_KEY, value)
  await notifier.send_message(
    f"{em.GEAR} <b>Broker setting changed</b>\n"
    f"Setting: <code>{CRYPTO_MAX_LEVERAGE_KEY}</code>\n"
    f"Default leverage: <b>{value}</b>\n"
  )

  await push_crypto_leverage_init(publisher, setting_repo, account_repo)

  return SettingValueResponse(setting=CRYPTO_MAX_LEVERAGE_KEY, value=value)


@router.get(
  "/settings/max-open-orders",
  tags=["settings"],
  summary="Get the broker-wide open-position cap",
  response_model=SettingValueResponse,
  responses=AUTH_RESPONSES,
)
async def get_max_open_orders(
  setting_repo: SettingRepository = Depends(get_setting_repository),
) -> SettingValueResponse:
  """Current MAX_OPEN_ORDERS_KEY value, reported as the default it resolves
  to when unset — an admin reading this wants the cap accounts actually
  inherit, not an empty string that hides it."""
  value = parse_global_max_open_orders(await setting_repo.get(MAX_OPEN_ORDERS_KEY))
  return SettingValueResponse(setting=MAX_OPEN_ORDERS_KEY, value=str(value))


@router.post(
  "/settings/max-open-orders",
  tags=["settings"],
  summary="Set the broker-wide open-position cap",
  responses={
    **AUTH_RESPONSES,
    500: {"description": "Failed to persist the setting."},
  },
)
async def set_max_open_orders(
  body: MaxOpenOrdersRequest,
  setting_repo: SettingRepository = Depends(get_setting_repository),
  notifier: Notifier = Depends(get_admin_notifier),
  publisher: SignalPublisher = Depends(get_publisher),
  account_repo: AccountRepository = Depends(get_account_repository),
) -> SettingValueResponse:
  """Set MAX_OPEN_ORDERS_KEY and push the resolved settings block to every
  worker (they also pick it up on their next connect).

  This is the default an account *inherits*, so it changes nothing for an
  account whose owner set their own cap from the bot — theirs wins until they
  clear it. Must be 0 or more, where 0 disables the cap (enforced by
  MaxOpenOrdersRequest)."""
  value = str(body.max_open_orders)

  ok = await setting_repo.set(MAX_OPEN_ORDERS_KEY, value)
  if not ok:
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to update broker setting",
    )

  log.info("%s updated -> %s", MAX_OPEN_ORDERS_KEY, value)
  await notifier.send_message(
    f"{em.GEAR} <b>Broker setting changed</b>\n"
    f"Setting: <code>{MAX_OPEN_ORDERS_KEY}</code>\n"
    f"Max open orders: <b>{value}</b>\n"
    "Accounts with their own cap are unaffected.\n"
  )

  await push_max_open_orders(publisher, setting_repo, account_repo)

  return SettingValueResponse(setting=MAX_OPEN_ORDERS_KEY, value=value)


@router.get(
  "/settings/strategy-magic-map",
  tags=["settings"],
  summary="Get the strategy → magic-number map",
  response_model=SettingValueResponse,
  responses=AUTH_RESPONSES,
)
async def get_strategy_magic_map(
  setting_repo: SettingRepository = Depends(get_setting_repository),
) -> SettingValueResponse:
  """Return the current strategy_magic_map JSON text ('{}' when unset)."""
  value = await setting_repo.get(STRATEGY_MAGIC_MAP_KEY)
  return SettingValueResponse(
    setting=STRATEGY_MAGIC_MAP_KEY, value=value if value is not None else "{}"
  )


@router.post(
  "/settings/strategy-magic-map",
  tags=["settings"],
  summary="Set the strategy → magic-number map",
  responses={
    **AUTH_RESPONSES,
    409: {"description": "A number is in use by another strategy's position."},
    500: {"description": "Failed to persist the setting."},
  },
)
async def set_strategy_magic_map(
  body: StrategyMagicMapRequest,
  setting_repo: SettingRepository = Depends(get_setting_repository),
  notifier: Notifier = Depends(get_admin_notifier),
  publisher: SignalPublisher = Depends(get_publisher),
  worker_keys: WorkerKeyService = Depends(get_worker_key_service),
  trade_repo: TradeRepository = Depends(get_trade_repository),
) -> SettingValueResponse:
  """Set STRATEGY_MAGIC_MAP_KEY (validated as a JSON object of str→int by
  StrategyMagicMapRequest), store it as canonical JSON text and send every
  worker with a key the entries of its strategies: an MT5 worker refuses a
  strategy it has no magic number for. Workers on the shared token are not
  known here and pick the map up on their next WORKER_CONNECTED handshake.

  Giving a strategy the number another one has a position open under is
  refused. The worker would hold it back from its new owner until no such
  position is left, which may be never."""
  current = parse_strategy_magic_map(await setting_repo.get(STRATEGY_MAGIC_MAP_KEY))
  open_magics = await trade_repo.list_open_magics()
  taken = [
    f"{strategy} cannot have {magic}: {', '.join(sorted(holders))} has a "
    "position open under it"
    for strategy, magic in body.magic_map.items()
    if current.get(strategy) != magic
    and (holders := open_magics.get(str(magic), set()) - {strategy})
  ]
  if taken:
    raise HTTPException(
      status_code=status.HTTP_409_CONFLICT,
      detail="; ".join(taken) + ". Give it a number that was never used",
    )
  value = json.dumps(body.magic_map)

  ok = await setting_repo.set(STRATEGY_MAGIC_MAP_KEY, value)
  if not ok:
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to update broker setting",
    )

  log.info("%s updated -> %s", STRATEGY_MAGIC_MAP_KEY, value)
  untold = await worker_keys.announce_all(strategy_announcer(publisher, setting_repo))
  await notifier.send_message(
    f"{em.GEAR} <b>Broker setting changed</b>\n"
    f"Setting: <code>{STRATEGY_MAGIC_MAP_KEY}</code>\n"
    f"Strategies mapped: <b>{len(body.magic_map)}</b>\n"
    + (
      f"{em.ERROR_ALERT} Not sent to: <code>{', '.join(untold)}</code>. "
      "They get it when they restart, or when you set it again.\n"
      if untold
      else ""
    )
  )

  return SettingValueResponse(setting=STRATEGY_MAGIC_MAP_KEY, value=value)
