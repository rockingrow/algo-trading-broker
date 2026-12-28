"""
broker/services/signal_lookup_service.py — Showing a trade back by its uxid.

A reader holds one handle on a trade: the ``signal_uxid`` the broadcast carries,
which is also all that is left of a message collapsed to
``[CLOSED]Signal: <uxid>``. Two commands ask for a trade by it — ``/signal``,
for the trade itself, and ``/admin_signal``, for the way back to the message
that still shows it in full — so the lookup lives here once: read the cycle,
re-render its body from the stored events, and work out which chats hold a copy
and how to reach each one.

Nothing is posted and nothing is written; both callers only read. The body is
rendered with ``compact_closed=False``, because the message of a closed trade is
cut down on purpose and the detail it dropped is exactly what is being asked
for, and per audience, because the private copy carries the strategy name, the
worker table and the raw payload while the public one carries neither.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from broker.constants import (
  CLOSED_MESSAGE_EXPIRY_KEY,
  NOTIFICATION_INCLUDE_SIGNAL_RAW,
  NOTIFICATION_TIMEZONE_KEY,
)
from broker.db.models import BroadcastMessage
from broker.domain.broadcast_expiry import is_expiry_enabled
from broker.helpers.message_formatter import format_broadcast_message
from broker.helpers.telegram_link import message_link
from broker.interfaces import BroadcastMessageRepository, SettingRepository
from broker.schemas.core import BroadcastAudienceEnum, BroadcastTelegramStateEnum


@dataclass(frozen=True)
class SignalChatCopy:
  """One chat's copy of the trade, and the link that opens it."""

  audience: BroadcastAudienceEnum
  chat_id: str
  message_id: str | None
  telegram_state: BroadcastTelegramStateEnum
  #: ``None`` when Telegram publishes no link to this chat (a conversation with
  #: the bot) or when there is no message to link to yet.
  link: str | None
  #: When the broker cut this message down to its one line, if it has.
  collapsed_at: datetime | None = None


@dataclass(frozen=True)
class SignalLookup:
  """A trade as it was asked for by its uxid: the cycle, its body, its copies."""

  cycle: BroadcastMessage
  #: The body per audience, rendered whole however the trade ended.
  bodies: dict[BroadcastAudienceEnum, str]
  chats: list[SignalChatCopy]
  #: Whether the nightly job acts on ``cycle.expires_at`` at the moment.
  expiry_enabled: bool = True

  def body(self, audience: BroadcastAudienceEnum) -> str:
    return self.bodies[audience]

  def reached_a_public_chat(self) -> bool:
    """Whether this trade was ever put in front of the subscribers.

    What ``/signal`` may answer: the public body of a trade the public channel
    was given. A broker with no public chat configured broadcasts to the
    operator alone, and those trades are not a linked user's to read back — the
    uxid is unguessable, but it is not an authorisation either.

    ``NOT_SENT`` does not count: the row was written when the chat was
    configured, not when a message reached it. Every other state means the
    message was posted — collapsed, deleted by hand or unconfirmed included.
    """
    return any(
      chat.audience == BroadcastAudienceEnum.PUBLIC
      and chat.telegram_state != BroadcastTelegramStateEnum.NOT_SENT
      for chat in self.chats
    )


class SignalLookupService:
  """Reads back the trade behind a ``signal_uxid``."""

  def __init__(
    self,
    repository: BroadcastMessageRepository,
    setting_repository: SettingRepository,
  ):
    self._repository = repository
    self._settings = setting_repository

  async def find(self, signal_uxid: str) -> SignalLookup | None:
    """The trade that uxid names, or None when no cycle carries it.

    The id is upper-cased first: a stored uxid is always 16 uppercase hex
    characters, and whoever is asking has typed or pasted this one by hand.

    Raises whatever the database raises: a lookup that could not run must not
    read as "no such signal".
    """
    signal_uxid = (signal_uxid or "").strip().upper()
    if not signal_uxid:
      return None

    view = await self._repository.find_cycle_by_uxid(signal_uxid)
    if view is None:
      return None

    settings_values = await self._settings.get_many(
      [
        NOTIFICATION_TIMEZONE_KEY,
        NOTIFICATION_INCLUDE_SIGNAL_RAW,
        CLOSED_MESSAGE_EXPIRY_KEY,
      ]
    )
    timezone_offset = settings_values.get(NOTIFICATION_TIMEZONE_KEY)
    include_raw = settings_values.get(NOTIFICATION_INCLUDE_SIGNAL_RAW) == "1"
    bodies = {
      BroadcastAudienceEnum.PRIVATE: format_broadcast_message(
        view.message,
        workers=view.workers,
        timezone_offset=timezone_offset,
        include_raw=include_raw,
        include_meta=True,
        compact_closed=False,
      ),
      BroadcastAudienceEnum.PUBLIC: format_broadcast_message(
        view.message,
        timezone_offset=timezone_offset,
        compact_closed=False,
      ),
    }
    chats = [
      SignalChatCopy(
        audience=chat.audience,
        chat_id=chat.chat_id,
        message_id=chat.message_id,
        telegram_state=chat.telegram_state,
        link=message_link(chat.chat_id, chat.message_id),
        collapsed_at=chat.collapsed_at,
      )
      for chat in view.chats
    ]
    return SignalLookup(
      cycle=view.message,
      bodies=bodies,
      chats=chats,
      expiry_enabled=is_expiry_enabled(settings_values.get(CLOSED_MESSAGE_EXPIRY_KEY)),
    )
