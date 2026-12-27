"""The timezone Telegram notifications show their times in."""

from fastapi import APIRouter, Depends, HTTPException, status

from broker.constants import NOTIFICATION_TIMEZONE_KEY
from broker.helpers import emoji_constants as em
from broker.helpers.timezone_helper import (
  format_offset_value,
  format_utc_label,
  parse_offset_hours,
)
from broker.interfaces import Notifier, SettingRepository
from broker.logger import get_logger
from broker.openapi import AUTH_RESPONSES
from broker.providers import get_admin_notifier, get_setting_repository
from broker.schemas.admin_schema import (
  NotificationTimezoneRequest,
  SettingValueResponse,
)

log = get_logger(__name__)

router = APIRouter()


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
