import json
import uuid as uuid_lib
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, status

from broker.constants import (
  CLOSED_MESSAGE_EXPIRY_KEY,
  CLOSED_MESSAGE_TTL_KEY,
  CRYPTO_ALLOWED_SYMBOL_KEY,
  CRYPTO_MAX_LEVERAGE_KEY,
  MAX_OPEN_ORDERS_KEY,
  NOTIFICATION_INCLUDE_SIGNAL_RAW,
  NOTIFICATION_TIMEZONE_KEY,
  PRIVATE_REPLY_NOTIFY_KEY,
  BROADCAST_REPLY_CHAT_IDS_KEY,
  BROADCAST_REPLY_MUTE_SECONDS,
  PUBLIC_BROADCAST_CHAT_IDS_KEY,
  PUBLIC_REPLY_NOTIFY_KEY,
  SIGNAL_BLOCKED,
  SILENT_SIGNAL,
  STRATEGY_MAGIC_MAP_KEY,
)
from broker.domain.broadcast_expiry import resolve_ttl_seconds
from broker.helpers import emoji_constants as em
from broker.helpers.timezone_helper import (
  format_offset_value,
  format_utc_label,
  parse_offset_hours,
)
from broker.providers import (
  get_account_repository,
  get_admin_notifier,
  get_broadcast_cleaner,
  get_broadcast_reply_repository,
  get_publisher,
  get_setting_repository,
  get_signal_lookup,
  get_signal_broadcaster,
  get_trade_repository,
)
from broker.interfaces import (
  AccountRepository,
  BroadcastReplyRepository,
  Notifier,
  SettingRepository,
  SignalBroadcaster,
  SignalPublisher,
  TradeRepository,
)
from broker.schemas.account_schema import (
  AccountResponse,
  GATEWAYS_BY_MARKET,
  MarketTypeEnum,
  compose_worker_id,
)
from broker.schemas.admin_schema import (
  AdminLinkTelegramRequest,
  AdminResponse,
  BroadcastCleanRequest,
  BroadcastCleanRunResponse,
  BroadcastMessagesResponse,
  BroadcastSignalChatResponse,
  BroadcastSignalResponse,
  ClosedMessageExpiryRequest,
  ClosedMessageTtlRequest,
  CreateAccountRequest,
  CryptoAllowedSymbolRequest,
  CryptoMaxLeverageRequest,
  MaxOpenOrdersRequest,
  NotificationTimezoneRequest,
  BroadcastReplyChatIdsRequest,
  BroadcastReplyMuteEntry,
  BroadcastReplyMutesResponse,
  BroadcastReplyUnmuteRequest,
  PublicBroadcastChatIdsRequest,
  ReplyNotifyRequest,
  RotateTokenResponse,
  SettingToggleResponse,
  SettingValueResponse,
  StrategyMagicMapRequest,
  FlatRequest,
  TelegramMessageCountResponse,
)
from broker.schemas.core import BroadcastAudienceEnum
from broker.schemas.publisher_schema import (
  AdminActionEnum,
  SystemActionEnum,
)
from broker.services.broadcast_clean_service import (
  BroadcastCleanService,
  CleanInProgressError,
  CleanUnavailableError,
)
from broker.services.signal_lookup_service import SignalLookupService
from broker.services.account_settings_service import (
  parse_account_settings,
  parse_global_max_open_orders,
  push_worker_settings_update,
  resolve_account_settings,
)
from broker.logger import get_logger
from broker.openapi import AUTH_RESPONSES
from broker.security.ensure_api_key import ensure_api_key

log = get_logger(__name__)


def _normalise_chat_ids(raw: str | None) -> list[str]:
  """De-duplicated, whitespace-trimmed chat ids for the public broadcast setting.

  Callers pass an already-comma-joined string (either from the request body or
  the stored setting), and get back the ordered entries that survive: blanks
  and the ``"-"`` placeholder are dropped so a trailing comma never turns into
  a bogus target. Kept local to this endpoint because it is the only place we
  round-trip the setting through the ``list[str]`` shape the admin API uses.
  """
  if not raw:
    return []
  ids = [part.strip() for part in raw.split(",")]
  return list(dict.fromkeys(i for i in ids if i and i != "-"))


async def _default_on_state(
  setting_repo: SettingRepository, key: str
) -> SettingToggleResponse:
  """Current enabled/disabled state of a switch that is on until turned off.

  The reply-notify settings and the closed-message expiry. Unlike the
  ``/settings`` toggles (unset = disabled), these default to *enabled*.
  """
  enabled = await setting_repo.get(key) != "0"
  state_label = "ENABLED" if enabled else "DISABLED"
  return SettingToggleResponse(
    setting=key, value="1" if enabled else "0", state=state_label
  )


async def _set_default_on(
  setting_repo: SettingRepository,
  notifier: Notifier,
  key: str,
  enabled: bool,
  *,
  label: str,
) -> SettingToggleResponse:
  value = "1" if enabled else "0"
  ok = await setting_repo.set(key, value)
  if not ok:
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to update broker setting",
    )

  state_label = "ENABLED" if enabled else "DISABLED"
  log.info("%s set -> %s", key, value)
  await notifier.send_message(
    f"{em.GEAR} <b>Broker setting changed</b>\n"
    f"Setting: <code>{key}</code>\n"
    f"{label}: <b>{state_label}</b>\n"
  )
  return SettingToggleResponse(setting=key, value=value, state=state_label)


async def _push_crypto_leverage_init(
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


async def _push_max_open_orders(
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

  Best-effort, like the crypto push: the setting is committed and reaches every
  worker on its next handshake regardless, so a failure is logged rather than
  surfaced to the admin caller.
  """
  global_value = parse_global_max_open_orders(
    await setting_repo.get(MAX_OPEN_ORDERS_KEY)
  )

  accounts = await account_repo.get_all()
  if not accounts:
    log.info("WORKER_SETTINGS_UPDATE push: no accounts to notify")
    return

  for account in accounts:
    resolved = resolve_account_settings(
      parse_account_settings(account.settings, account.account_id),
      global_max_open_orders=global_value,
    )
    await push_worker_settings_update(
      publisher,
      account_id=account.account_id,
      market=account.market,
      gateway=account.gateway,
      settings=resolved,
    )


def get_admin_router() -> APIRouter:
  router = APIRouter(dependencies=[Depends(ensure_api_key)])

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

    await _push_crypto_leverage_init(publisher, setting_repo, account_repo)

    return SettingValueResponse(setting=CRYPTO_ALLOWED_SYMBOL_KEY, value=value)

  @router.get(
    "/settings/public-broadcast-chat-ids",
    tags=["settings"],
    summary="Get the public signal-broadcast chats",
    response_model=SettingValueResponse,
    responses=AUTH_RESPONSES,
  )
  async def get_public_broadcast_chat_ids(
    setting_repo: SettingRepository = Depends(get_setting_repository),
  ) -> SettingValueResponse:
    """Current PUBLIC_BROADCAST_CHAT_IDS_KEY value (comma-separated, empty when
    the public broadcast is off)."""
    value = await setting_repo.get(PUBLIC_BROADCAST_CHAT_IDS_KEY) or ""
    return SettingValueResponse(setting=PUBLIC_BROADCAST_CHAT_IDS_KEY, value=value)

  @router.post(
    "/settings/public-broadcast-chat-ids",
    tags=["settings"],
    summary="Set the public signal-broadcast chats",
    responses={
      **AUTH_RESPONSES,
      500: {"description": "Failed to persist the setting."},
    },
  )
  async def set_public_broadcast_chat_ids(
    body: PublicBroadcastChatIdsRequest,
    setting_repo: SettingRepository = Depends(get_setting_repository),
    notifier: Notifier = Depends(get_admin_notifier),
  ) -> SettingValueResponse:
    """Replace the chats the public signal broadcast is delivered to.

    Unlike the private audience (an env var, a deployment concern), the public
    one is edited at runtime — from here or the bot's /admin_public_chats — so
    it lives in ``broker_settings``. An empty list is accepted on purpose: it
    is how the public broadcast is turned off.

    Chats already holding a message keep it; the dispatcher simply stops
    editing a chat once it is no longer a target, and a chat added mid-trade
    gets the full cycle history on the next signal.
    """
    value = ",".join(_normalise_chat_ids(",".join(body.chat_ids)))

    ok = await setting_repo.set(PUBLIC_BROADCAST_CHAT_IDS_KEY, value)
    if not ok:
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to update broker setting",
      )

    log.info("%s updated -> %s", PUBLIC_BROADCAST_CHAT_IDS_KEY, value)
    await notifier.send_message(
      f"{em.GEAR} <b>Broker setting changed</b>\n"
      f"Setting: <code>{PUBLIC_BROADCAST_CHAT_IDS_KEY}</code>\n"
      f"Chats: <b>{value or '(none — public broadcast off)'}</b>\n"
    )

    return SettingValueResponse(setting=PUBLIC_BROADCAST_CHAT_IDS_KEY, value=value)

  @router.get(
    "/settings/broadcast-reply-chat-ids",
    tags=["settings"],
    summary="Get the chats allowed to query the broadcast",
    response_model=SettingValueResponse,
    responses=AUTH_RESPONSES,
  )
  async def get_broadcast_reply_chat_ids(
    setting_repo: SettingRepository = Depends(get_setting_repository),
  ) -> SettingValueResponse:
    """Current BROADCAST_REPLY_CHAT_IDS_KEY value (comma-separated, empty when
    the reader lookups are off)."""
    value = await setting_repo.get(BROADCAST_REPLY_CHAT_IDS_KEY) or ""
    return SettingValueResponse(setting=BROADCAST_REPLY_CHAT_IDS_KEY, value=value)

  @router.post(
    "/settings/broadcast-reply-chat-ids",
    tags=["settings"],
    summary="Set the chats allowed to query the broadcast",
    responses={
      **AUTH_RESPONSES,
      500: {"description": "Failed to persist the setting."},
    },
  )
  async def set_broadcast_reply_chat_ids(
    body: BroadcastReplyChatIdsRequest,
    setting_repo: SettingRepository = Depends(get_setting_repository),
    notifier: Notifier = Depends(get_admin_notifier),
  ) -> SettingValueResponse:
    """Replace the chats whose members may read the broadcast back by mentioning
    the bot.

    This list is the whole authorisation of the reader lookups. It is
    deliberately not derived from the chats the broker broadcasts to: being
    broadcast to is not permission to interrogate, and a chat answers questions
    only once it is named here. Each entry also decides *which* broadcast its
    questions are answered about, which is what lets a channel's discussion
    group ask about the channel (``<reply_chat_id>=<broadcast_chat_id>``).

    An empty list is accepted on purpose: it is how the lookups are turned off.
    Nothing already posted is affected — the answers already in a chat are
    deleted on their own timers.
    """
    value = ",".join(_normalise_chat_ids(",".join(body.chat_ids)))

    ok = await setting_repo.set(BROADCAST_REPLY_CHAT_IDS_KEY, value)
    if not ok:
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to update broker setting",
      )

    log.info("%s updated -> %s", BROADCAST_REPLY_CHAT_IDS_KEY, value)
    await notifier.send_message(
      f"{em.GEAR} <b>Broker setting changed</b>\n"
      f"Setting: <code>{BROADCAST_REPLY_CHAT_IDS_KEY}</code>\n"
      f"Chats: <b>{value or '(none — broadcast replies off)'}</b>\n"
    )

    return SettingValueResponse(setting=BROADCAST_REPLY_CHAT_IDS_KEY, value=value)

  @router.get(
    "/settings/broadcast-reply-mutes",
    tags=["settings"],
    summary="List the readers currently barred from the lookups",
    response_model=BroadcastReplyMutesResponse,
    responses=AUTH_RESPONSES,
  )
  async def get_broadcast_reply_mutes(
    broadcast_chat_id: str | None = None,
    reply_repo: BroadcastReplyRepository = Depends(get_broadcast_reply_repository),
  ) -> BroadcastReplyMutesResponse:
    """Who is muted right now, optionally for one broadcast only.

    Only mutes still in force: a row whose ``muted_until`` has passed is history,
    and the strikes it left behind are not something an operator acts on.
    """
    rows = await reply_repo.list_muted(broadcast_chat_id=broadcast_chat_id)
    return BroadcastReplyMutesResponse(
      mutes=[
        BroadcastReplyMuteEntry(
          broadcast_chat_id=row.broadcast_chat_id,
          telegram_user_id=row.telegram_user_id,
          level=min(row.strikes, len(BROADCAST_REPLY_MUTE_SECONDS)),
          strikes=row.strikes,
          muted_until=row.muted_until,
        )
        for row in rows
        if row.muted_until is not None
      ]
    )

  @router.post(
    "/settings/broadcast-reply-mutes/lift",
    tags=["settings"],
    summary="Lift one reader's mute",
    responses={
      **AUTH_RESPONSES,
      404: {"description": "That reader is not on record for this broadcast."},
    },
  )
  async def lift_broadcast_reply_mute(
    body: BroadcastReplyUnmuteRequest,
    reply_repo: BroadcastReplyRepository = Depends(get_broadcast_reply_repository),
    notifier: Notifier = Depends(get_admin_notifier),
  ) -> BroadcastReplyMutesResponse:
    """Clear a mute by hand, and the strikes behind it.

    The escalation tops out at a day, which is a long time to be wrong about
    somebody — a reader who tripped the allowance by pasting a list of ids, or
    one muted by a burst that was not theirs, has no way back on their own. This
    is that way back, and it is deliberately the operator's to use rather than
    anything automatic.

    Answers with the mutes still in force for that broadcast, so the caller sees
    the list it was reading update rather than having to ask again.
    """
    lifted = await reply_repo.unmute(
      broadcast_chat_id=body.broadcast_chat_id,
      telegram_user_id=body.telegram_user_id,
    )
    if not lifted:
      raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail="No broadcast-reply record for that reader",
      )

    log.info(
      "broadcast reply mute lifted chat_id=%s telegram_user_id=%s",
      body.broadcast_chat_id,
      body.telegram_user_id,
    )
    await notifier.send_message(
      f"{em.GEAR} <b>Broadcast reply mute lifted</b>\n"
      f"Broadcast: <code>{body.broadcast_chat_id}</code>\n"
      f"Reader: <code>{body.telegram_user_id}</code>\n"
      "Their strikes were forgiven with it."
    )

    rows = await reply_repo.list_muted(broadcast_chat_id=body.broadcast_chat_id)
    return BroadcastReplyMutesResponse(
      mutes=[
        BroadcastReplyMuteEntry(
          broadcast_chat_id=row.broadcast_chat_id,
          telegram_user_id=row.telegram_user_id,
          level=min(row.strikes, len(BROADCAST_REPLY_MUTE_SECONDS)),
          strikes=row.strikes,
          muted_until=row.muted_until,
        )
        for row in rows
        if row.muted_until is not None
      ]
    )

  @router.get(
    "/settings/private-reply-notify",
    tags=["settings"],
    summary="Get whether private broadcast events get a reply notice",
    response_model=SettingToggleResponse,
    responses=AUTH_RESPONSES,
  )
  async def get_private_reply_notify(
    setting_repo: SettingRepository = Depends(get_setting_repository),
  ) -> SettingToggleResponse:
    """Current PRIVATE_REPLY_NOTIFY_KEY state (unset = ENABLED)."""
    return await _default_on_state(setting_repo, PRIVATE_REPLY_NOTIFY_KEY)

  @router.post(
    "/settings/private-reply-notify",
    tags=["settings"],
    summary="Set whether private broadcast events get a reply notice",
    responses={
      **AUTH_RESPONSES,
      500: {"description": "Failed to persist the setting."},
    },
  )
  async def set_private_reply_notify(
    body: ReplyNotifyRequest,
    setting_repo: SettingRepository = Depends(get_setting_repository),
    notifier: Notifier = Depends(get_admin_notifier),
  ) -> SettingToggleResponse:
    """Set PRIVATE_REPLY_NOTIFY_KEY. When disabled, the private broadcast
    message keeps being edited in place — only the reply notice under it, the
    thing that actually notifies a reader, is silenced."""
    return await _set_default_on(
      setting_repo,
      notifier,
      PRIVATE_REPLY_NOTIFY_KEY,
      body.enabled,
      label="Reply notify",
    )

  @router.get(
    "/settings/public-reply-notify",
    tags=["settings"],
    summary="Get whether public broadcast events get a reply notice",
    response_model=SettingToggleResponse,
    responses=AUTH_RESPONSES,
  )
  async def get_public_reply_notify(
    setting_repo: SettingRepository = Depends(get_setting_repository),
  ) -> SettingToggleResponse:
    """Current PUBLIC_REPLY_NOTIFY_KEY state (unset = ENABLED)."""
    return await _default_on_state(setting_repo, PUBLIC_REPLY_NOTIFY_KEY)

  @router.post(
    "/settings/public-reply-notify",
    tags=["settings"],
    summary="Set whether public broadcast events get a reply notice",
    responses={
      **AUTH_RESPONSES,
      500: {"description": "Failed to persist the setting."},
    },
  )
  async def set_public_reply_notify(
    body: ReplyNotifyRequest,
    setting_repo: SettingRepository = Depends(get_setting_repository),
    notifier: Notifier = Depends(get_admin_notifier),
  ) -> SettingToggleResponse:
    """Set PUBLIC_REPLY_NOTIFY_KEY. When disabled, the public broadcast
    message keeps being edited in place — only the reply notice under it, the
    thing that actually notifies a reader, is silenced."""
    return await _set_default_on(
      setting_repo,
      notifier,
      PUBLIC_REPLY_NOTIFY_KEY,
      body.enabled,
      label="Reply notify",
    )

  @router.get(
    "/settings/closed-message-expiry",
    tags=["settings"],
    summary="Get whether closed broadcast messages expire",
    response_model=SettingToggleResponse,
    responses=AUTH_RESPONSES,
  )
  async def get_closed_message_expiry(
    setting_repo: SettingRepository = Depends(get_setting_repository),
  ) -> SettingToggleResponse:
    """Current CLOSED_MESSAGE_EXPIRY_KEY state (unset = ENABLED)."""
    return await _default_on_state(setting_repo, CLOSED_MESSAGE_EXPIRY_KEY)

  @router.post(
    "/settings/closed-message-expiry",
    tags=["settings"],
    summary="Set whether closed broadcast messages expire",
    responses={
      **AUTH_RESPONSES,
      500: {"description": "Failed to persist the setting."},
    },
  )
  async def set_closed_message_expiry(
    body: ClosedMessageExpiryRequest,
    setting_repo: SettingRepository = Depends(get_setting_repository),
    notifier: Notifier = Depends(get_admin_notifier),
  ) -> SettingToggleResponse:
    """Set CLOSED_MESSAGE_EXPIRY_KEY.

    While enabled, a trade that closes has its broadcast message cut down to
    the compact closed body and stamped with a deadline, and a job edits the
    message down to a single line at the first midnight after that deadline
    (notification timezone). Only the public chats are collapsed; the private
    ones keep the whole trade. Disabling it stops both: later closes are left
    as they are, and messages already stamped keep their body until it is
    enabled again."""
    return await _set_default_on(
      setting_repo,
      notifier,
      CLOSED_MESSAGE_EXPIRY_KEY,
      body.enabled,
      label="Closed message expiry",
    )

  @router.get(
    "/settings/closed-message-ttl",
    tags=["settings"],
    summary="Get how long a closed broadcast message keeps its body",
    response_model=SettingValueResponse,
    responses=AUTH_RESPONSES,
  )
  async def get_closed_message_ttl(
    setting_repo: SettingRepository = Depends(get_setting_repository),
  ) -> SettingValueResponse:
    """Seconds a closed message keeps its body: CLOSED_MESSAGE_TTL_KEY, or
    ``BROADCAST_CLOSED_MESSAGE_TTL_SECONDS`` while it is unset."""
    seconds = resolve_ttl_seconds(await setting_repo.get(CLOSED_MESSAGE_TTL_KEY))
    return SettingValueResponse(setting=CLOSED_MESSAGE_TTL_KEY, value=str(seconds))

  @router.post(
    "/settings/closed-message-ttl",
    tags=["settings"],
    summary="Set how long a closed broadcast message keeps its body",
    responses={
      **AUTH_RESPONSES,
      500: {"description": "Failed to persist the setting."},
    },
  )
  async def set_closed_message_ttl(
    body: ClosedMessageTtlRequest,
    setting_repo: SettingRepository = Depends(get_setting_repository),
    notifier: Notifier = Depends(get_admin_notifier),
  ) -> SettingValueResponse:
    """Set CLOSED_MESSAGE_TTL_KEY, in seconds.

    The deadline is stamped when a trade closes, so a new value applies to
    trades that close from now on; messages already waiting keep theirs."""
    value = str(body.seconds)

    ok = await setting_repo.set(CLOSED_MESSAGE_TTL_KEY, value)
    if not ok:
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to update broker setting",
      )

    log.info("%s updated -> %s", CLOSED_MESSAGE_TTL_KEY, value)
    await notifier.send_message(
      f"{em.GEAR} <b>Broker setting changed</b>\n"
      f"Setting: <code>{CLOSED_MESSAGE_TTL_KEY}</code>\n"
      f"Closed message TTL: <b>{value}s</b>\n"
    )

    return SettingValueResponse(setting=CLOSED_MESSAGE_TTL_KEY, value=value)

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

    await _push_crypto_leverage_init(publisher, setting_repo, account_repo)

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

    await _push_max_open_orders(publisher, setting_repo, account_repo)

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
      500: {"description": "Failed to persist the setting."},
    },
  )
  async def set_strategy_magic_map(
    body: StrategyMagicMapRequest,
    setting_repo: SettingRepository = Depends(get_setting_repository),
    notifier: Notifier = Depends(get_admin_notifier),
  ) -> SettingValueResponse:
    """Set STRATEGY_MAGIC_MAP_KEY (validated as a JSON object of str→int by
    StrategyMagicMapRequest) and store it as canonical JSON text. Workers pick
    up the new map on their next WORKER_CONNECTED handshake, each filtered to
    the strategies it announces — there is no live push, since the broker does
    not persist which strategies each connected worker holds."""
    value = json.dumps(body.magic_map)

    ok = await setting_repo.set(STRATEGY_MAGIC_MAP_KEY, value)
    if not ok:
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to update broker setting",
      )

    log.info("%s updated -> %s", STRATEGY_MAGIC_MAP_KEY, value)
    await notifier.send_message(
      f"{em.GEAR} <b>Broker setting changed</b>\n"
      f"Setting: <code>{STRATEGY_MAGIC_MAP_KEY}</code>\n"
      f"Strategies mapped: <b>{len(body.magic_map)}</b>\n"
    )

    return SettingValueResponse(setting=STRATEGY_MAGIC_MAP_KEY, value=value)

  @router.get(
    "/settings/notification-timezone",
    tags=["settings"],
    summary="Get the notification display timezone",
    response_model=SettingValueResponse,
    responses=AUTH_RESPONSES,
  )
  async def get_notification_timezone(
    setting_repo: SettingRepository = Depends(get_setting_repository),
  ) -> SettingValueResponse:
    """Current NOTIFICATION_TIMEZONE_KEY UTC offset (in hours), falling back
    to UTC+7 when unset — the same default `format_notification_time` uses."""
    hours = parse_offset_hours(await setting_repo.get(NOTIFICATION_TIMEZONE_KEY))
    return SettingValueResponse(
      setting=NOTIFICATION_TIMEZONE_KEY, value=format_offset_value(hours)
    )

  @router.post(
    "/settings/notification-timezone",
    tags=["settings"],
    summary="Set the notification display timezone",
    responses={
      **AUTH_RESPONSES,
      500: {"description": "Failed to persist the setting."},
    },
  )
  async def set_notification_timezone(
    body: NotificationTimezoneRequest,
    setting_repo: SettingRepository = Depends(get_setting_repository),
    notifier: Notifier = Depends(get_admin_notifier),
  ) -> SettingValueResponse:
    """Set NOTIFICATION_TIMEZONE_KEY, the UTC offset (in hours) applied to the
    "Time:" line of Telegram notifications. Falls back to UTC+7 when unset."""
    value = format_offset_value(body.utc_offset_hours)

    ok = await setting_repo.set(NOTIFICATION_TIMEZONE_KEY, value)
    if not ok:
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to update broker setting",
      )

    log.info("%s updated -> %s", NOTIFICATION_TIMEZONE_KEY, value)
    await notifier.send_message(
      f"{em.GEAR} <b>Broker setting changed</b>\n"
      f"Setting: <code>{NOTIFICATION_TIMEZONE_KEY}</code>\n"
      f"Notification timezone: <b>{format_utc_label(body.utc_offset_hours)}</b>\n"
    )

    return SettingValueResponse(setting=NOTIFICATION_TIMEZONE_KEY, value=value)

  @router.get(
    "/broadcast-messages",
    tags=["broadcast"],
    summary="Signal messages still showing in full on Telegram",
    description=(
      "How many signal messages still show a whole trade in the public broadcast "
      "chats, per clean scope, and how the latest clean run is doing. The private "
      "chats are never collapsed, so they are not counted."
    ),
    response_model=BroadcastMessagesResponse,
    responses={
      **AUTH_RESPONSES,
      503: {"description": "The messages could not be counted."},
    },
  )
  async def get_broadcast_messages(
    cleaner: BroadcastCleanService = Depends(get_broadcast_cleaner),
  ) -> BroadcastMessagesResponse:
    # Taken before the counting, not after: a cycle broadcast while the query
    # runs is newer than the stamp, and a clean bounded by it leaves that cycle
    # alone rather than collapsing a message nobody was shown.
    counted_at = datetime.now(timezone.utc)
    try:
      counts = await cleaner.counts()
    except Exception as exc:
      log.exception("Failed to count the broadcast messages on Telegram: %s", exc)
      raise HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Failed to count the broadcast messages",
      ) from exc
    run = cleaner.latest_run
    return BroadcastMessagesResponse(
      counted_at=counted_at,
      trades_per_run=cleaner.trades_per_run,
      scopes={
        scope: TelegramMessageCountResponse.model_validate(count)
        for scope, count in counts.items()
      },
      run=BroadcastCleanRunResponse.model_validate(run) if run else None,
    )

  @router.post(
    "/broadcast-messages/clean",
    tags=["broadcast"],
    summary="Cut signal messages down to one line",
    description=(
      "Start cutting the signal messages still in the **public** broadcast chats "
      "down to the single line `[CLOSED]Signal: <uxid>`, for closed trades "
      "(CLOSED) or for every trade (ALL, which reaches the running ones too). The "
      "private chats are never touched — they keep the whole trade. The messages "
      "are edited, not deleted — Telegram refuses a bot's delete 48 hours after a "
      "message was posted, which is most of what a clean covers. "
      "**The body cannot be restored** in the chat, and nothing more is posted "
      "about a trade a clean has covered. The edit removes charts from Rich "
      "Messages. Legacy photos keep their pictures with a one-line caption. "
      "Existing reply notices remain.\n\n"
      "One run takes at most `trades_per_run` trades, the oldest first, and "
      "answers `capped` when it left some out.\n\n"
      "Answers as soon as the run has started; follow it with "
      "`GET /admin/broadcast-messages`. Pass that endpoint's `counted_at` as "
      "`created_before` to cover exactly what was counted there."
    ),
    status_code=status.HTTP_202_ACCEPTED,
    response_model=BroadcastCleanRunResponse,
    responses={
      **AUTH_RESPONSES,
      409: {
        "description": "A run is already in progress, or Telegram is switched off."
      },
      503: {"description": "The messages to collapse could not be listed."},
    },
  )
  async def clean_broadcast_messages(
    body: BroadcastCleanRequest,
    cleaner: BroadcastCleanService = Depends(get_broadcast_cleaner),
  ) -> BroadcastCleanRunResponse:
    try:
      run = await cleaner.start_clean(
        body.scope, created_before=body.created_before, limit=body.limit
      )
    except CleanInProgressError as exc:
      raise HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail="A clean run is already in progress",
      ) from exc
    except CleanUnavailableError as exc:
      raise HTTPException(
        status_code=status.HTTP_409_CONFLICT, detail=str(exc)
      ) from exc
    except Exception as exc:
      log.exception("Failed to start a broadcast clean run: %s", exc)
      raise HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Failed to list the broadcast messages",
      ) from exc
    return BroadcastCleanRunResponse.model_validate(run)

  @router.get(
    "/broadcast-messages/{signal_uxid}",
    tags=["broadcast"],
    summary="One trade, by the signal id its message carries",
    description=(
      "The trade behind a `signal_uxid` — the id every broadcast carries, and "
      "all that is left of a message collapsed to `[CLOSED]Signal: <uxid>`.\n\n"
      "Answers the private body, re-rendered whole from the trade's stored "
      "events however it ended and whatever its messages were cut down to, and "
      "one entry per chat it was broadcast to with a `t.me` link straight to "
      "that chat's copy. Nothing is posted and nothing is changed.\n\n"
      "The id is matched case-insensitively. Requires the `X-API-KEY` header."
    ),
    response_model=BroadcastSignalResponse,
    responses={
      **AUTH_RESPONSES,
      404: {"description": "No trade carries that signal id."},
      503: {"description": "The trade could not be looked up."},
    },
  )
  async def get_broadcast_signal(
    signal_uxid: str,
    lookup: SignalLookupService = Depends(get_signal_lookup),
  ) -> BroadcastSignalResponse:
    try:
      found = await lookup.find(signal_uxid)
    except Exception as exc:
      log.exception("Failed to look up signal_uxid=%s: %s", signal_uxid, exc)
      raise HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Failed to look up the signal",
      ) from exc
    if found is None:
      raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=f"No broadcast found for signal {signal_uxid}",
      )
    cycle = found.cycle
    return BroadcastSignalResponse(
      signal_uxid=cycle.signal_uxid,
      symbol=cycle.symbol,
      strategy=cycle.strategy,
      timeframe=cycle.timeframe,
      status=cycle.status,
      latest_action=cycle.latest_action,
      created_at=getattr(cycle, "createdAt", None),
      expires_at=cycle.expires_at,
      cleaned_at=cycle.cleaned_at,
      body=found.body(BroadcastAudienceEnum.PRIVATE),
      chats=[BroadcastSignalChatResponse.model_validate(chat) for chat in found.chats],
    )

  @router.get(
    "/strategies",
    tags=["trading"],
    summary="List known strategy names",
    description=(
      "Return the distinct ``strategy`` values the broker has ever recorded on "
      "a trade, alphabetically. Backs the Telegram admin FLAT strategy picker — "
      "an empty list simply means no trades have been observed yet."
    ),
    response_model=list[str],
    responses=AUTH_RESPONSES,
  )
  async def list_strategies(
    trade_repo: TradeRepository = Depends(get_trade_repository),
  ) -> list[str]:
    return await trade_repo.list_distinct_strategies()

  @router.post(
    "/flat",
    tags=["trading"],
    summary="Flat positions",
    description=(
      "Publish a FLAT directive. Pass strategy and/or symbol to narrow scope. To scope to one "
      "account, account_id, market, and gateway are all REQUIRED together (422 if only "
      "account_id is given) — account_id alone no longer identifies a single account. Omit "
      "all three (strategy/symbol still allowed) to flat everything.\n\n"
      "When scoped to an account, the FLAT is delivered on the private subject "
      "ADMIN.<market>.<gateway>.<account_id> that only that account's worker is subscribed "
      "to — no other worker sees the account_id, keeping each worker isolated to its own "
      "account. Unscoped FLATs are broadcast on the shared ADMIN subject to every worker, "
      "which filters for itself client-side (worker code, outside this repo)."
    ),
    responses={
      **AUTH_RESPONSES,
      422: {"description": "account_id given without market and gateway."},
    },
  )
  async def flat_positions(
    body: FlatRequest,
    publisher: SignalPublisher = Depends(get_publisher),
    notifier: Notifier = Depends(get_admin_notifier),
    broadcaster: SignalBroadcaster = Depends(get_signal_broadcaster),
  ) -> AdminResponse:
    flatted_at = datetime.now(timezone.utc)
    await publisher.publish_admin_signal(
      action=AdminActionEnum.FLAT,
      timestamp=flatted_at,
      strategy=body.strategy,
      symbol=body.symbol,
      account_id=body.account_id,
      market=body.market,
      gateway=body.gateway,
    )
    await broadcaster.record_admin_flat(
      timestamp=flatted_at,
      strategy=body.strategy,
      symbol=body.symbol,
      account_id=body.account_id,
      market=body.market,
      gateway=body.gateway,
    )

    scope_parts = [
      f"strategy={body.strategy}" if body.strategy else None,
      f"symbol={body.symbol}" if body.symbol else None,
      f"account={body.account_id}" if body.account_id else None,
      f"market={body.market.value}" if body.market else None,
      f"gateway={body.gateway}" if body.gateway else None,
    ]
    scope = ", ".join(p for p in scope_parts if p) or "ALL"
    log.info("FLAT published scope=%s", scope)

    await notifier.send_message(
      f"{em.ADMIN_FLAT} <b>[ADMIN]FLAT</b>\nScope: <code>{scope}</code>\n"
    )

    return AdminResponse(action="FLAT", scope=scope)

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
    "/accounts/{account_id}/link-token/rotate",
    tags=["accounts"],
    summary="Rotate an account's bot link token",
    description=(
      "Issue a fresh link token for the account, revoking every token that "
      "was still valid. Hand the new token to the end-user so they can link "
      "the bot. Already-linked users keep their access — a token only grants "
      "the initial claim."
    ),
    responses={
      **AUTH_RESPONSES,
      404: {"description": "Account not found."},
    },
  )
  async def rotate_link_token(
    account_id: str,
    account_repo: AccountRepository = Depends(get_account_repository),
  ) -> RotateTokenResponse:
    new_token = await account_repo.rotate_link_token(account_id)
    if new_token is None:
      raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail="Account not found",
      )
    log.info("Link token rotated for account_id=%s", account_id)
    return RotateTokenResponse(account_id=account_id, link_token=new_token)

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
    account = await account_repo.admin_link_telegram(
      account_uuid, body.telegram_user_id
    )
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

  return router
