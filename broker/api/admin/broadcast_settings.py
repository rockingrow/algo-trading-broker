"""Settings of the Telegram broadcast: its chats, reply notices and message expiry."""

from fastapi import APIRouter, Depends, HTTPException, status

from broker.constants import (
  CLOSED_MESSAGE_EXPIRY_KEY,
  CLOSED_MESSAGE_TTL_KEY,
  PRIVATE_REPLY_NOTIFY_KEY,
  PUBLIC_BROADCAST_CHAT_IDS_KEY,
  PUBLIC_REPLY_NOTIFY_KEY,
  PUBLIC_REPLY_TTL_KEY,
)
from broker.domain.broadcast_expiry import (
  resolve_notice_ttl_seconds,
  resolve_ttl_seconds,
)
from broker.helpers import emoji_constants as em
from broker.interfaces import BroadcastMessageRepository, Notifier, SettingRepository
from broker.logger import get_logger
from broker.openapi import AUTH_RESPONSES
from broker.providers import (
  get_admin_notifier,
  get_broadcast_message_repository,
  get_setting_repository,
)
from broker.schemas.admin_schema import (
  ClosedMessageExpiryRequest,
  ClosedMessageTtlRequest,
  ClosedMessageTtlResponse,
  PublicBroadcastChatIdsRequest,
  PublicReplyTtlRequest,
  ReplyNotifyRequest,
  SettingToggleResponse,
  SettingValueResponse,
)

log = get_logger(__name__)

router = APIRouter()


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
  "/settings/public-reply-ttl",
  tags=["settings"],
  summary="Get how long a reply notice stays in the public chats",
  response_model=SettingValueResponse,
  responses=AUTH_RESPONSES,
)
async def get_public_reply_ttl(
  setting_repo: SettingRepository = Depends(get_setting_repository),
) -> SettingValueResponse:
  """Seconds in force: PUBLIC_REPLY_TTL_KEY, or one day while it is unset.
  ``0`` means the replies are never deleted."""
  seconds = resolve_notice_ttl_seconds(await setting_repo.get(PUBLIC_REPLY_TTL_KEY))
  return SettingValueResponse(setting=PUBLIC_REPLY_TTL_KEY, value=str(seconds))


@router.post(
  "/settings/public-reply-ttl",
  tags=["settings"],
  summary="Set how long a reply notice stays in the public chats",
  responses={
    **AUTH_RESPONSES,
    500: {"description": "Failed to persist the setting."},
  },
)
async def set_public_reply_ttl(
  body: PublicReplyTtlRequest,
  setting_repo: SettingRepository = Depends(get_setting_repository),
  notifier: Notifier = Depends(get_admin_notifier),
) -> SettingValueResponse:
  """Set PUBLIC_REPLY_TTL_KEY, in seconds; ``0`` keeps the replies.

  Read by every hourly sweep, so it also applies to the replies already posted
  and still waiting. Private chats always keep theirs."""
  value = str(body.seconds)
  if not await setting_repo.set(PUBLIC_REPLY_TTL_KEY, value):
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to update broker setting",
    )
  log.info("%s updated -> %s", PUBLIC_REPLY_TTL_KEY, value)
  await notifier.send_message(
    f"{em.GEAR} <b>Broker setting changed</b>\n"
    f"Setting: <code>{PUBLIC_REPLY_TTL_KEY}</code>\n"
    f"Public reply lifetime: <b>{f'{value}s' if body.seconds else 'kept'}</b>\n"
  )
  return SettingValueResponse(setting=PUBLIC_REPLY_TTL_KEY, value=value)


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
    500: {
      "description": (
        "Failed to persist the setting, or to apply it to the trades already "
        "closed. Safe to send again."
      )
    },
  },
)
async def set_closed_message_ttl(
  body: ClosedMessageTtlRequest,
  setting_repo: SettingRepository = Depends(get_setting_repository),
  broadcast_repo: BroadcastMessageRepository = Depends(
    get_broadcast_message_repository
  ),
  notifier: Notifier = Depends(get_admin_notifier),
) -> ClosedMessageTtlResponse:
  """Set CLOSED_MESSAGE_TTL_KEY, in seconds.

  Applies to trades that close from now on and to the closed ones still
  waiting to be collapsed, whose deadline is counted again from their close.
  A shorter value can make some of them due at the next midnight. Messages
  already collapsed stay as they are."""
  value = str(body.seconds)

  ok = await setting_repo.set(CLOSED_MESSAGE_TTL_KEY, value)
  if not ok:
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to update broker setting",
    )

  # After the setting: saving it waits for the closes that read the old value
  # (``_stamp_expiry``), so they are committed and moved here, and later ones
  # read the new value. Only the very first save has no row to wait on.
  rescheduled = await broadcast_repo.reschedule_expiry(ttl_seconds=body.seconds)
  if rescheduled is None:
    # The new value is already in force for later closes, so it is announced.
    await notifier.send_message(
      f"{em.GEAR} <b>Broker setting changed</b>\n"
      f"Setting: <code>{CLOSED_MESSAGE_TTL_KEY}</code>\n"
      f"Closed message TTL: <b>{value}s</b>\n"
      "Closed trades rescheduled: <b>failed</b>, they keep their old deadline\n"
    )
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="The setting was saved but not applied to closed trades; send it again",
    )

  log.info(
    "%s updated -> %s rescheduled=%d", CLOSED_MESSAGE_TTL_KEY, value, rescheduled
  )
  await notifier.send_message(
    f"{em.GEAR} <b>Broker setting changed</b>\n"
    f"Setting: <code>{CLOSED_MESSAGE_TTL_KEY}</code>\n"
    f"Closed message TTL: <b>{value}s</b>\n"
    f"Closed trades rescheduled: <b>{rescheduled}</b>\n"
  )

  return ClosedMessageTtlResponse(
    setting=CLOSED_MESSAGE_TTL_KEY, value=value, rescheduled=rescheduled
  )
