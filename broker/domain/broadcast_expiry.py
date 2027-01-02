"""
broker/domain/broadcast_expiry.py — How long a closed cycle's message stays in
full.

Pure functions, no I/O: how the feature's two ``broker_settings`` values are
read, when a cycle is due to be collapsed, and which of a cycle's chat messages
a collapse may still cut down. Shared by the repository (which stamps
``expires_at`` and lists the cycles), the dispatcher and the nightly job (which
act on it) and the admin API (which reports it), so none of them can read the
same row differently.

"Expiry" is about the *body*, not the message: what expires is the trade's
detail, which is edited down to one line (:func:`
broker.helpers.message_formatter.format_collapsed_body`). The message itself
stays, because Telegram only lets a bot delete a message for 48 hours after it
was posted and a closed trade is collapsed days later.
"""

from __future__ import annotations

from datetime import datetime

from broker.constants import (
  DEFAULT_PUBLIC_REPLY_TTL_SECONDS,
  MAX_CLOSED_MESSAGE_TTL_SECONDS,
  MAX_PUBLIC_REPLY_TTL_SECONDS,
  MIN_CLOSED_MESSAGE_TTL_SECONDS,
  MIN_PUBLIC_REPLY_TTL_SECONDS,
)
from broker.schemas.core import (
  BroadcastAudienceEnum,
  BroadcastStatusEnum,
  BroadcastTelegramStateEnum,
)
from broker.settings import settings

#: Chat states that mean the message is down to its one line already. Both are
#: collapses; they differ only in who asked for it — the nightly job
#: (``EXPIRED``) or an operator's clean run (``CLEANED``).
COLLAPSED_STATES = (
  BroadcastTelegramStateEnum.EXPIRED,
  BroadcastTelegramStateEnum.CLEANED,
)


def is_expiry_enabled(raw: str | None) -> bool:
  """Whether the stored switch leaves the feature on. Unset means on."""
  return raw != "0"


def resolve_ttl_seconds(raw: str | None) -> int:
  """Seconds a closed message keeps its full body, from the stored override or
  the env default.

  A row that is not a whole number within bounds is ignored rather than raised
  on: it is read while a trade is being closed, and a bad setting must not stop
  the close from being recorded.
  """
  default = settings.broadcast.CLOSED_MESSAGE_TTL_SECONDS
  if raw is None:
    return default
  try:
    seconds = int(raw.strip())
  except ValueError:
    return default
  if not MIN_CLOSED_MESSAGE_TTL_SECONDS <= seconds <= MAX_CLOSED_MESSAGE_TTL_SECONDS:
    return default
  return seconds


def is_valid_notice_ttl(seconds: int) -> bool:
  """Whether *seconds* may be stored as the reply notices' lifetime; 0 is off."""
  return seconds == 0 or (
    MIN_PUBLIC_REPLY_TTL_SECONDS <= seconds <= MAX_PUBLIC_REPLY_TTL_SECONDS
  )


def resolve_notice_ttl_seconds(raw: str | None) -> int:
  """Seconds a public reply notice stays in the chat; 0 when it is never deleted.

  An unusable stored value reads as the default, like the closed-message one.
  """
  try:
    seconds = int((raw or "").strip())
  except ValueError:
    return DEFAULT_PUBLIC_REPLY_TTL_SECONDS
  return seconds if is_valid_notice_ttl(seconds) else DEFAULT_PUBLIC_REPLY_TTL_SECONDS


def is_closed(cycle) -> bool:
  status = getattr(cycle, "status", None)
  return getattr(status, "value", status) == BroadcastStatusEnum.CLOSED.value


def is_expired(cycle, now: datetime) -> bool:
  """True for a closed cycle whose body is due to be cut down to one line.

  The status is checked as well as the time: a reopened cycle is a live trade
  again, whatever deadline its earlier close left behind.
  """
  expires_at = getattr(cycle, "expires_at", None)
  return expires_at is not None and is_closed(cycle) and expires_at <= now


def is_collapsed_chat(chat) -> bool:
  """Whether this chat's message has already been cut down to its one line."""
  state = getattr(chat, "telegram_state", None)
  value = getattr(state, "value", state)
  return value in {collapsed.value for collapsed in COLLAPSED_STATES}


def is_public_chat(chat) -> bool:
  """Whether this chat row belongs to the public audience."""
  audience = getattr(chat, "audience", None)
  value = getattr(audience, "value", audience)
  return value == BroadcastAudienceEnum.PUBLIC.value


def is_collapsible_chat(chat) -> bool:
  """Whether this chat's message is one a collapse may still cut down.

  Public, posted, and not down to its line already. **The private chats are
  never collapsed** — not by the nightly job and not by an operator's clean
  run. The public channel is cleared of trades nobody acts on any more; the
  private chats are the operator's own record of the trade, the one a
  ``/admin_signal`` link leads back into, and an edit cannot be undone.
  """
  return (
    is_public_chat(chat)
    and bool(getattr(chat, "message_id", None))
    and not is_collapsed_chat(chat)
  )
