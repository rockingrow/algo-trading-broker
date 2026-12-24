"""
broker/domain/broadcast_status.py — Lifecycle rules for a broadcast signal cycle.

Pure functions, no I/O: which actions end a cycle, which only take part of it
off, and how a cycle's stored status merges with the status implied by a newly
arrived action. Kept out of the repository and the service so both read the
same rules and so the rules can be unit-tested on their own.
"""

from __future__ import annotations

from broker.schemas.core import BroadcastStatusEnum, SignalActionEnum

#: Actions that end a cycle. TP1 is deliberately absent — a partial take-profit
#: leaves the rest of the position open, so the cycle keeps running.
CLOSING_ACTIONS: frozenset[SignalActionEnum] = frozenset(
  {
    SignalActionEnum.TP2,
    SignalActionEnum.TP,
    SignalActionEnum.SL,
    SignalActionEnum.R_SL,
    SignalActionEnum.FLAT,
  }
)

#: Actions that take part of the position off without ending the cycle. They
#: carry a status of their own so the message header names the level reached
#: instead of still reading ``RUNNING``.
PARTIAL_ACTIONS: frozenset[SignalActionEnum] = frozenset({SignalActionEnum.TP1})

#: How far along its lifecycle each status sits. A cycle only ever moves
#: forward through this order, which is what :func:`merge_status` enforces.
_STATUS_ORDER: dict[BroadcastStatusEnum, int] = {
  BroadcastStatusEnum.RUNNING: 0,
  BroadcastStatusEnum.TP1: 1,
  BroadcastStatusEnum.CLOSED: 2,
}


def _as_status(value) -> BroadcastStatusEnum:
  """Coerce a stored status to an enum member.

  A row read back from Postgres hands over the member, but a fake, a partially
  loaded row or a value written by an older revision can be the bare string —
  and anything unrecognised is treated as a cycle that has not moved yet,
  because the merge below is what then carries it forward.
  """
  try:
    return BroadcastStatusEnum(getattr(value, "value", value))
  except ValueError:
    return BroadcastStatusEnum.RUNNING


def status_for_action(action: SignalActionEnum) -> BroadcastStatusEnum:
  """Status a cycle takes when *action* is its most recent signal."""
  if action in CLOSING_ACTIONS:
    return BroadcastStatusEnum.CLOSED
  if action in PARTIAL_ACTIONS:
    return BroadcastStatusEnum.TP1
  return BroadcastStatusEnum.RUNNING


#: ``source`` of the event the broker appends when every worker holding a cycle
#: has left it, so the stored history tells it apart from the strategy's own
#: exit and from an operator FLAT (``"ADMIN"``).
WORKERS_CLOSE_SOURCE = "WORKERS"


#: Marks the event that takes a cycle back from a workers' close: an account
#: took the trade *after* every earlier holder had left it (a worker that
#: reconnected and got the signal replayed, a report redelivered late). The
#: event names the status the cycle returns to under ``"status"``, because
#: the forward-only fold below could not otherwise step back from CLOSED.
REOPEN_KEY = "reopen"


def is_reopen_event(event) -> bool:
  """True for the event that undid a workers' close (see :data:`REOPEN_KEY`)."""
  return isinstance(event, dict) and event.get(REOPEN_KEY) is True


def fold_status(events) -> BroadcastStatusEnum | None:
  """The cycle's status after *events*, folded forward; None when none count.

  The one place a reopen is honoured: every other event moves the status only
  forward (:func:`merge_status`), while a reopen sets it back to the status it
  carries. The message body and its reply notices both fold through here, so
  the header and the notice under it agree on a reopened cycle too.
  """
  status: BroadcastStatusEnum | None = None
  for event in events or []:
    if not isinstance(event, dict):
      continue
    if is_reopen_event(event):
      status = _as_status(event.get("status"))
      continue
    raw = event.get("action")
    try:
      action = SignalActionEnum(getattr(raw, "value", raw))
    except ValueError:
      continue
    incoming = status_for_action(action)
    status = incoming if status is None else merge_status(status, incoming)
  return status


def closing_event(events) -> dict | None:
  """The event of the close that still stands; None when the cycle is open.

  The event that took the cycle to CLOSED, not the last one: a late TP1 after
  the exit does not move the close, and a reopen cancels the one before it.
  """
  history = [event for event in events or [] if isinstance(event, dict)]
  closing = None
  for count, event in enumerate(history, 1):
    if fold_status(history[:count]) is not BroadcastStatusEnum.CLOSED:
      closing = None
    elif closing is None:
      closing = event
  return closing


#: Worker close actions that are also strategy actions: when every account that
#: held the position left it the same one of these ways, the cycle is closed
#: with that action. Every other way out — ``TERMINAL_CLOSED`` (broker or
#: terminal), ``FORCED_CLOSED`` (worker-side), ``FLATTED`` — has no strategy
#: action of its own and reads as ``FLAT``.
_WORKER_CLOSING_ACTIONS: dict[str, SignalActionEnum] = {
  "TP2": SignalActionEnum.TP2,
  "TP": SignalActionEnum.TP,
  "SL": SignalActionEnum.SL,
  "R_SL": SignalActionEnum.R_SL,
}


def closing_action_for_workers(actions) -> SignalActionEnum:
  """The action a cycle is closed with once every worker holding it is out.

  *actions* are the ``latest_action`` values of the workers that took the
  cycle. One shared ``TP2`` / ``TP`` / ``SL`` / ``R_SL`` is kept, so the message says
  how the trade ended; anything else — a terminal or forced close, a FLAT, or
  accounts that left in different ways — is ``FLAT``, the one action that
  claims nothing about the price the trade ended at.
  """
  distinct = {str(getattr(action, "value", action) or "") for action in actions}
  if len(distinct) == 1:
    return _WORKER_CLOSING_ACTIONS.get(distinct.pop(), SignalActionEnum.FLAT)
  return SignalActionEnum.FLAT


def merge_status(
  current: BroadcastStatusEnum, incoming: BroadcastStatusEnum
) -> BroadcastStatusEnum:
  """Fold *incoming* into a cycle's *current* status.

  The lifecycle only runs forward. ``CLOSED`` is terminal: once a trade is
  out, a late or replayed signal (a TP1 arriving after the SL, a JetStream
  redelivery) must not advertise the position as live again. ``TP1`` is sticky
  for the same reason in the other direction: a scale-in entry arriving after
  the partial take-profit must not take the header back to ``RUNNING``, which
  would read as a trade that has given nothing back yet.
  """
  current_status = _as_status(current)
  incoming_status = _as_status(incoming)
  if _STATUS_ORDER[incoming_status] < _STATUS_ORDER[current_status]:
    return current_status
  return incoming_status
