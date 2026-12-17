"""
broker/domain/broadcast_clean.py — Rules of an operator's clean run.

An operator can delete the Telegram messages of past and running trades in one
go (see ``broker/services/broadcast_clean_service.py``). Which trades a scope
covers, and whether a trade has been cleaned already, are asked by the clean run
and by the dispatcher alike, so both answers live here.
"""

from __future__ import annotations


from broker.schemas.core import (
  BroadcastCleanScopeEnum,
  BroadcastStatusEnum,
  BroadcastTelegramStateEnum,
)

_SCOPE_STATUSES: dict[BroadcastCleanScopeEnum, tuple[BroadcastStatusEnum, ...]] = {
  BroadcastCleanScopeEnum.CLOSED: (BroadcastStatusEnum.CLOSED,),
  # Running trades included — ``ALL`` is the only scope that reaches them.
  BroadcastCleanScopeEnum.ALL: tuple(BroadcastStatusEnum),
}


def statuses_in(scope: BroadcastCleanScopeEnum) -> tuple[BroadcastStatusEnum, ...]:
  """The cycle statuses *scope* covers."""
  return _SCOPE_STATUSES[scope]


def is_in_scope(cycle, scope: BroadcastCleanScopeEnum) -> bool:
  status = getattr(cycle, "status", None)
  return getattr(status, "value", status) in {
    covered.value for covered in _SCOPE_STATUSES[scope]
  }


def is_cleaned(message) -> bool:
  """Whether an operator has asked for this trade to leave Telegram.

  Read from ``broadcast_messages.cleaned_at``, which is stamped *before* the
  first delete call and never cleared. Taking it from the cycle rather than from
  the chat rows is what covers the three cases a per-chat answer gets wrong: the
  moment between a delete Telegram carried out and the row that records it, a
  chat whose own message could not be deleted, and a run interrupted by a
  restart. From the stamp on, nothing new is posted about the trade in any chat.
  """
  return getattr(message, "cleaned_at", None) is not None


def is_cleaned_chat(chat) -> bool:
  """Whether a clean run has taken this chat's own message off Telegram."""
  state = getattr(chat, "telegram_state", None)
  return getattr(state, "value", state) == BroadcastTelegramStateEnum.CLEANED.value
