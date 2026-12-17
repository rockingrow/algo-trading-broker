"""
broker/domain/trade_status.py — Business rules for how a worker's position
status maps onto the broker's trade lifecycle.

This is pure domain logic: no I/O, no SQLAlchemy. Keeping it here (rather than
inside the repository) means the persistence layer stays a thin data-access
wrapper, and these rules can be unit-tested in isolation.
"""

from __future__ import annotations

from broker.schemas.trade_schema import TradeStatusEnum


class TradeStatusPolicy:
  """Encapsulates the mapping and ordering rules between worker position
  statuses (OPENED/TP1/SL/…) and broker trade statuses."""

  # Map worker position status → broker trade status.
  _POSITION_STATUS_TO_TRADE_STATUS: dict[str, TradeStatusEnum] = {
    "OPENED": TradeStatusEnum.OPENED,
    # Emitted when the worker refuses to act on a SIGNAL. Two triggers today:
    #   * its MAX ORDER limit is reached, or
    #   * it already holds an open position for that symbol/strategy, so the
    #     broker's new SIGNAL cannot be taken.
    # Either way the worker persists the rejection worker-side and fires a
    # TRADE event, so the broker records it as a terminal, non-running trade
    # carrying the worker's reject reason.
    "REJECTED": TradeStatusEnum.REJECTED,
    "TP1": TradeStatusEnum.PARTIALLY_CLOSED,
    "TP2": TradeStatusEnum.CLOSED,
    "TP": TradeStatusEnum.CLOSED,
    "SL": TradeStatusEnum.CLOSED,
    "R_SL": TradeStatusEnum.CLOSED,
    "TERMINAL_CLOSED": TradeStatusEnum.CLOSED,
    "FORCED_CLOSED": TradeStatusEnum.CLOSED,
    "FLATTED": TradeStatusEnum.FLAT,
  }

  # Position statuses that represent a still-running trade.
  _OPEN_STATUSES = {"OPENED", "TP1"}

  # Worker position statuses whose name differs from the action an operator
  # knows the event by. Only FLATTED does today — it is the admin FLAT
  # directive landing back — so every other status is already its own label.
  _LAST_ACTION_LABELS: dict[str, str] = {
    "FLATTED": "FLAT",
  }

  # Monotonic lifecycle order; a transition to a lower rank is a downgrade.
  _STATUS_ORDER: dict[TradeStatusEnum, int] = {
    TradeStatusEnum.OPENED: 0,
    TradeStatusEnum.PARTIALLY_CLOSED: 1,
    TradeStatusEnum.CLOSED: 2,
    TradeStatusEnum.FLAT: 2,
    TradeStatusEnum.REJECTED: -1,
  }

  def to_trade_status(self, position_status: str) -> TradeStatusEnum | None:
    """Translate a worker position status into a broker trade status, or None
    if the status is unknown."""
    return self._POSITION_STATUS_TO_TRADE_STATUS.get(position_status)

  def to_last_action(self, position_status: str) -> str | None:
    """Label the event that moved the trade to its status, as the action an
    operator recognises: ``TP1`` / ``TP2`` / ``TP`` / ``SL`` / ``R_SL`` / ``FLAT`` /
    ``TERMINAL_CLOSED`` / ``FORCED_CLOSED``. None for an unknown status."""
    if position_status not in self._POSITION_STATUS_TO_TRADE_STATUS:
      return None
    return self._LAST_ACTION_LABELS.get(position_status, position_status)

  def is_open(self, position_status: str) -> bool:
    """Whether the given position status means the trade is still running."""
    return position_status in self._OPEN_STATUSES

  def is_downgrade(
    self, new_status: TradeStatusEnum, current_status: TradeStatusEnum
  ) -> bool:
    """Whether moving from *current_status* to *new_status* would regress the
    trade lifecycle (e.g. CLOSED → OPENED), which must be ignored."""
    return self._STATUS_ORDER.get(new_status, 0) < self._STATUS_ORDER.get(
      current_status, 0
    )


# ── Workers table labels ───────────────────────────────────────────────
#
# How a worker row reads in the broadcast's Workers table
# (``broker/helpers/message_formatter.py``). Module-level rather than methods
# on the policy above: the formatter is a pure render module that holds no
# policy instance, and these are display labels, not lifecycle rules. They
# deliberately do not touch ``to_last_action``, which feeds the persisted
# ``trades.last_action`` column and the trade card built from it.

#: What the ``Status`` column shows, per broker trade status. A reader of the
#: table asks one question — is this account still in the trade? — so every
#: way of ending it collapses onto ``CLOSED``, a partial take-profit included
#: in ``OPENED`` because the rest of the position is still live. ``REJECTED``
#: stands apart: that worker never held the position, and calling it closed
#: would claim a trade it never took.
_WORKER_TABLE_STATUS: dict[TradeStatusEnum, str] = {
  TradeStatusEnum.OPENED: "OPENED",
  TradeStatusEnum.PARTIALLY_CLOSED: "OPENED",
  TradeStatusEnum.CLOSED: "CLOSED",
  TradeStatusEnum.FLAT: "CLOSED",
  TradeStatusEnum.REJECTED: "REJECTED",
}

#: What the ``Last`` column shows, per worker position status: the action an
#: operator recognises. TP1/TP2/TP/SL/R_SL already are their own word; the three
#: closes the worker names after its own internals are renamed to what
#: happened to the position — an operator reads ``MANUAL`` and ``TERMINATED``,
#: not ``FORCED_CLOSED`` and ``TERMINAL_CLOSED``.
_WORKER_TABLE_ACTIONS: dict[str, str] = {
  "TP1": "TP1",
  "TP2": "TP2",
  "TP": "TP",
  "SL": "SL",
  "R_SL": "R_SL",
  "FLATTED": "FLAT",
  "FORCED_CLOSED": "MANUAL",
  "TERMINAL_CLOSED": "TERMINATED",
}

#: Statuses that name no action of their own, so the ``Last`` column stays
#: blank for them: an entry is the position itself (the body's header already
#: carries its LONG/SHORT), and a refusal is read off the ``Status`` column.
_WORKER_TABLE_ACTIONLESS = frozenset({"OPENED", "REJECTED"})


def worker_table_status(latest_status) -> str:
  """``OPENED`` / ``CLOSED`` / ``REJECTED`` for one worker row.

  Accepts the enum member a row hands back as well as the bare string a fake
  or a partially loaded row can carry. A value that is no trade status at all
  reads ``OPENED``, the state that claims the least — a row wrongly shown as
  closed would tell a reader the account is out when it may still be in.

  A status the enum *does* know but this table has no label for prints its own
  name instead: a member added later and not mapped here has to stand out,
  where falling back to ``OPENED`` would quietly advertise an ended position
  as live and no test would fail.
  """
  raw = getattr(latest_status, "value", latest_status)
  try:
    status = TradeStatusEnum(raw)
  except ValueError:
    return "OPENED"
  return _WORKER_TABLE_STATUS.get(status, status.value)


def worker_table_action(latest_action) -> str:
  """The ``Last`` column for one worker row, blank when there is none yet.

  *latest_action* is the worker's own position status as it reported it, kept
  raw on the row so it is relabelled here at render time — rows written before
  these labels existed read the same way as the ones written after.
  """
  raw = str(getattr(latest_action, "value", latest_action) or "")
  if not raw or raw in _WORKER_TABLE_ACTIONLESS:
    return ""
  return _WORKER_TABLE_ACTIONS.get(raw, raw)
