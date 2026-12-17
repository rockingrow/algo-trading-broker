"""
broker/domain/broadcast_expiry.py — How long the message of a closed cycle lives.

Pure functions, no I/O: how the feature's two ``broker_settings`` values are
read, and when a cycle counts as expired. Shared by the repository (which stamps
``expires_at``), the dispatcher and the nightly job (which act on it) and the
admin API (which reports it), so none of them can read the same row differently.
"""

from __future__ import annotations

from datetime import datetime

from broker.constants import (
  MAX_CLOSED_MESSAGE_TTL_SECONDS,
  MIN_CLOSED_MESSAGE_TTL_SECONDS,
)
from broker.schemas.core import BroadcastStatusEnum
from broker.settings import settings


def is_expiry_enabled(raw: str | None) -> bool:
  """Whether the stored switch leaves the feature on. Unset means on."""
  return raw != "0"


def resolve_ttl_seconds(raw: str | None) -> int:
  """Seconds a closed message lives, from the stored override or the env default.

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


def is_closed(cycle) -> bool:
  status = getattr(cycle, "status", None)
  return getattr(status, "value", status) == BroadcastStatusEnum.CLOSED.value


def is_expired(cycle, now: datetime) -> bool:
  """True for a closed cycle whose deletion time has passed.

  The status is checked as well as the time: a reopened cycle is a live trade
  again, whatever deadline its earlier close left behind.
  """
  expires_at = getattr(cycle, "expires_at", None)
  return expires_at is not None and is_closed(cycle) and expires_at <= now
