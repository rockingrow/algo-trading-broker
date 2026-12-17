"""
broker/domain/broadcast_clean.py — Rules of an operator's clean run.

An operator can cut the Telegram messages of past and running trades down to
their one line in one go (see
``broker/services/broadcast_clean_service.py``). Which trades a scope covers,
and whether a trade has been claimed by a clean already, are asked by the clean
run and by the dispatcher alike, so both answers live here.
"""

from __future__ import annotations


from broker.schemas.core import BroadcastCleanScopeEnum, BroadcastStatusEnum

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
  """Whether an operator has asked for this trade to be cut down to one line.

  Read from ``broadcast_messages.cleaned_at``, which is stamped *before* the
  first edit and never cleared. Taking it from the cycle rather than from the
  chat rows is what covers the three cases a per-chat answer gets wrong: the
  moment between an edit Telegram carried out and the row that records it, a
  chat whose own message could not be edited, and a run interrupted by a
  restart. From the stamp on, nothing new is posted about the trade in any chat
  and its body stays the one line, a reopen included.
  """
  return getattr(message, "cleaned_at", None) is not None
