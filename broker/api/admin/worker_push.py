"""Pushes a changed setting to the workers that are already connected."""

from broker.constants import (
  CRYPTO_ALLOWED_SYMBOL_KEY,
  CRYPTO_MAX_LEVERAGE_KEY,
  MAX_OPEN_ORDERS_KEY,
)
from broker.interfaces import AccountRepository, SettingRepository, SignalPublisher
from broker.logger import get_logger
from broker.schemas.account_schema import MarketTypeEnum, compose_worker_id
from broker.schemas.publisher_schema import SystemActionEnum
from broker.services.account_settings_service import (
  account_settings_lock,
  parse_account_settings,
  parse_global_max_open_orders,
  push_worker_settings_update,
  resolve_account_settings,
)

log = get_logger(__name__)


async def push_crypto_leverage_init(
  publisher: SignalPublisher,
  setting_repo: SettingRepository,
  account_repo: AccountRepository,
) -> None:
  """Push the current crypto config to each known crypto worker.

  After an admin changes ``crypto_allowed_symbol`` or ``crypto_max_leverage``,
  send a ``CRYPTO_LEVERAGE_INIT`` on the shared SYSTEM subject addressed to every
  crypto account by its ``<market>-<gateway>-<account_id>`` worker id, so workers
  apply the new configuration right away instead of waiting for their next
  ``WORKER_CONNECTED`` handshake (up to ``CRYPTO_SETTINGS_CACHE_TTL_SECONDS``).

  Both settings are read back from the DB in one ``get_many`` — the caller has
  already persisted its own change, so the payload always reflects the committed
  settings and stays atomic. Mirrors ``SystemEventConsumer``'s validation, but
  best-effort: the setting is the source of truth and reaches workers on their
  next handshake regardless, so a payload we cannot build (the complementary
  setting is missing or invalid) or a publish that fails is logged, never
  surfaced to the admin caller.
  """
  values = await setting_repo.get_many(
    [CRYPTO_ALLOWED_SYMBOL_KEY, CRYPTO_MAX_LEVERAGE_KEY]
  )
  symbols_raw = values.get(CRYPTO_ALLOWED_SYMBOL_KEY)
  leverage_raw = values.get(CRYPTO_MAX_LEVERAGE_KEY)

  if symbols_raw is None or leverage_raw is None:
    log.warning(
      "CRYPTO_LEVERAGE_INIT push skipped: missing settings (%s=%r, %s=%r)",
      CRYPTO_ALLOWED_SYMBOL_KEY,
      symbols_raw,
      CRYPTO_MAX_LEVERAGE_KEY,
      leverage_raw,
    )
    return

  symbols = [s.strip() for s in symbols_raw.split(",") if s.strip()]
  try:
    default_leverage = int(leverage_raw)
  except ValueError:
    log.error(
      "CRYPTO_LEVERAGE_INIT push skipped: %s is not an integer: %r",
      CRYPTO_MAX_LEVERAGE_KEY,
      leverage_raw,
    )
    return

  if default_leverage <= 0:
    log.error(
      "CRYPTO_LEVERAGE_INIT push skipped: %s must be positive, got %r",
      CRYPTO_MAX_LEVERAGE_KEY,
      leverage_raw,
    )
    return

  accounts = await account_repo.get_by_market(MarketTypeEnum.CRYPTO)
  if not accounts:
    log.info("CRYPTO_LEVERAGE_INIT push: no crypto accounts to notify")
    return

  for account in accounts:
    if not account.gateway:
      log.warning(
        "CRYPTO_LEVERAGE_INIT push skipped for account_id=%s: gateway not set",
        account.account_id,
      )
      continue

    worker_id = compose_worker_id(account.market, account.gateway, account.account_id)
    try:
      await publisher.publish_system_signal(
        action=SystemActionEnum.CRYPTO_LEVERAGE_INIT,
        account_id=worker_id,
        symbols=symbols,
        default_leverage=default_leverage,
      )
    except Exception as exc:
      log.exception("Failed to push CRYPTO_LEVERAGE_INIT to %s: %s", worker_id, exc)


async def push_max_open_orders(
  publisher: SignalPublisher,
  setting_repo: SettingRepository,
  account_repo: AccountRepository,
) -> None:
  """Push the resolved settings block to every known worker after the
  broker-wide ``max_open_orders`` default changed.

  Every account is pushed, not only the ones that inherit the default: each gets
  its own resolved block, so an account whose owner set their own cap simply
  receives the value it already had. Filtering those out would mean reasoning
  about each row twice to save one message on a subject the worker is already
  subscribed to.

  Each block is read and sent under the account's own lock. The rows of one early
  ``get_all`` would be stale by the last account, and lift a ``/prevent`` sent since.

  Best-effort, like the crypto push: the setting is committed and reaches every
  worker on its next handshake regardless, so a failure is logged rather than
  surfaced to the admin caller. An account that cannot be read is skipped, because
  its worker is better off with the settings it has than with defaults.
  """
  accounts = await account_repo.get_all()
  if not accounts:
    log.info("WORKER_SETTINGS_UPDATE push: no accounts to notify")
    return

  for account in accounts:
    if not account.gateway:
      log.info(
        "WORKER_SETTINGS_UPDATE push skipped for account_id=%s: gateway not set yet",
        account.account_id,
      )
      continue
    async with account_settings_lock(
      account.account_id, account.market, account.gateway
    ):
      try:
        raw_cap = await setting_repo.get_strict(MAX_OPEN_ORDERS_KEY)
        raw_settings = await account_repo.get_settings(
          account.account_id, account.market, account.gateway
        )
      except Exception as exc:
        log.exception(
          "WORKER_SETTINGS_UPDATE push skipped for account_id=%s: %s",
          account.account_id,
          exc,
        )
        continue
      await push_worker_settings_update(
        publisher,
        account_id=account.account_id,
        market=account.market,
        gateway=account.gateway,
        settings=resolve_account_settings(
          parse_account_settings(raw_settings, account.account_id),
          global_max_open_orders=parse_global_max_open_orders(raw_cap),
        ),
      )
