from broker.domain.trade_status import (
  _WORKER_TABLE_STATUS,
  TradeStatusPolicy,
  worker_table_action,
  worker_table_status,
)
from broker.schemas.trade_schema import TradeStatusEnum


policy = TradeStatusPolicy()


def test_known_status_maps():
  assert policy.to_trade_status("OPENED") == TradeStatusEnum.OPENED
  assert policy.to_trade_status("REJECTED") == TradeStatusEnum.REJECTED
  assert policy.to_trade_status("TP1") == TradeStatusEnum.PARTIALLY_CLOSED
  assert policy.to_trade_status("TP2") == TradeStatusEnum.CLOSED
  assert policy.to_trade_status("FLATTED") == TradeStatusEnum.FLAT


def test_unknown_status_returns_none():
  assert policy.to_trade_status("NOPE") is None


def test_is_open():
  assert policy.is_open("OPENED") is True
  assert policy.is_open("TP1") is True
  assert policy.is_open("TP2") is False
  assert policy.is_open("SL") is False


def test_is_downgrade_blocks_regression():
  # CLOSED -> OPENED is a downgrade and must be flagged.
  assert policy.is_downgrade(TradeStatusEnum.OPENED, TradeStatusEnum.CLOSED) is True


def test_is_downgrade_allows_progression():
  assert policy.is_downgrade(TradeStatusEnum.CLOSED, TradeStatusEnum.OPENED) is False
  # Same rank (CLOSED == FLAT) is not a downgrade.
  assert policy.is_downgrade(TradeStatusEnum.FLAT, TradeStatusEnum.CLOSED) is False


def test_all_worker_statuses_map():
  expected = {
    "OPENED": TradeStatusEnum.OPENED,
    "REJECTED": TradeStatusEnum.REJECTED,
    "TP1": TradeStatusEnum.PARTIALLY_CLOSED,
    "TP2": TradeStatusEnum.CLOSED,
    "SL": TradeStatusEnum.CLOSED,
    "R_SL": TradeStatusEnum.CLOSED,
    "TERMINAL_CLOSED": TradeStatusEnum.CLOSED,
    "FORCED_CLOSED": TradeStatusEnum.CLOSED,
    "FLATTED": TradeStatusEnum.FLAT,
  }
  for worker_status, trade_status in expected.items():
    assert policy.to_trade_status(worker_status) == trade_status


def test_is_open_only_for_opened_and_tp1():
  assert policy.is_open("OPENED") is True
  assert policy.is_open("TP1") is True
  for closed in (
    "REJECTED",
    "TP2",
    "SL",
    "R_SL",
    "TERMINAL_CLOSED",
    "FORCED_CLOSED",
    "FLATTED",
  ):
    assert policy.is_open(closed) is False
  # Unknown statuses are not open.
  assert policy.is_open("WHATEVER") is False


def test_to_last_action_labels_every_worker_status():
  expected = {
    "OPENED": "OPENED",
    "REJECTED": "REJECTED",
    "TP1": "TP1",
    "TP2": "TP2",
    "SL": "SL",
    "R_SL": "R_SL",
    "TERMINAL_CLOSED": "TERMINAL_CLOSED",
    "FORCED_CLOSED": "FORCED_CLOSED",
    # The admin FLAT directive is known as FLAT, not by the worker's past tense.
    "FLATTED": "FLAT",
  }
  for worker_status, label in expected.items():
    assert policy.to_last_action(worker_status) == label


def test_to_last_action_unknown_status_returns_none():
  assert policy.to_last_action("NOPE") is None
  assert policy.to_last_action("") is None


def test_partially_closed_to_closed_is_progression():
  assert (
    policy.is_downgrade(TradeStatusEnum.CLOSED, TradeStatusEnum.PARTIALLY_CLOSED)
    is False
  )


def test_closed_to_partially_closed_is_downgrade():
  assert (
    policy.is_downgrade(TradeStatusEnum.PARTIALLY_CLOSED, TradeStatusEnum.CLOSED)
    is True
  )


def test_rejected_is_lowest_rank():
  # REJECTED ranks below OPENED: moving to REJECTED from a live status is a
  # downgrade, while leaving REJECTED for a live status is progression.
  assert policy.is_downgrade(TradeStatusEnum.REJECTED, TradeStatusEnum.OPENED) is True
  assert policy.is_downgrade(TradeStatusEnum.OPENED, TradeStatusEnum.REJECTED) is False


# ── Workers table labels ───────────────────────────────────────────────


def test_worker_table_status_collapses_every_close_onto_closed():
  assert worker_table_status(TradeStatusEnum.OPENED) == "OPENED"
  # A partial take-profit leaves the rest of the position live.
  assert worker_table_status(TradeStatusEnum.PARTIALLY_CLOSED) == "OPENED"
  assert worker_table_status(TradeStatusEnum.CLOSED) == "CLOSED"
  assert worker_table_status(TradeStatusEnum.FLAT) == "CLOSED"
  # A worker that refused the entry never held the position, so it is not
  # "closed" — it is apart from the two states a position has.
  assert worker_table_status(TradeStatusEnum.REJECTED) == "REJECTED"


def test_worker_table_status_accepts_a_bare_string():
  assert worker_table_status("PARTIALLY_CLOSED") == "OPENED"
  assert worker_table_status("CLOSED") == "CLOSED"


def test_worker_table_status_claims_the_least_for_an_unknown_value():
  """Shown as closed, a row would say the account is out when it may be in."""
  assert worker_table_status("NOPE") == "OPENED"
  assert worker_table_status(None) == "OPENED"


def test_worker_table_status_shows_an_unmapped_member_as_itself(monkeypatch):
  """A trade status added to the enum later and never mapped here has to stand
  out: read as OPENED it would advertise an ended position as live."""
  monkeypatch.delitem(_WORKER_TABLE_STATUS, TradeStatusEnum.FLAT)
  assert worker_table_status(TradeStatusEnum.FLAT) == "FLAT"


def test_worker_table_action_labels_every_worker_status():
  expected = {
    "TP1": "TP1",
    "TP2": "TP2",
    "SL": "SL",
    "R_SL": "R_SL",
    "FLATTED": "FLAT",
    # The worker names these two after its own internals; an operator reads
    # what happened to the position.
    "FORCED_CLOSED": "MANUAL",
    "TERMINAL_CLOSED": "TERMINATED",
  }
  for worker_status, label in expected.items():
    assert worker_table_action(worker_status) == label


def test_worker_table_action_is_blank_when_there_is_no_action_yet():
  # The entry is the position itself, and a refusal is the Status column's
  # own word: neither is repeated under Last.
  assert worker_table_action("OPENED") == ""
  assert worker_table_action("REJECTED") == ""
  assert worker_table_action(None) == ""
  assert worker_table_action("") == ""


def test_worker_table_action_keeps_an_unknown_status_as_it_came():
  """A status this broker has no label for is still worth reading."""
  assert worker_table_action("NOPE") == "NOPE"


def test_a_single_target_tp_closes_the_trade_and_names_itself():
  assert policy.to_trade_status("TP") == TradeStatusEnum.CLOSED
  assert policy.to_last_action("TP") == "TP"
  assert policy.is_open("TP") is False
  assert worker_table_status(TradeStatusEnum.CLOSED) == "CLOSED"
  assert worker_table_action("TP") == "TP"
