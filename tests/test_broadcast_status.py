"""Lifecycle rules of a broadcast cycle (``broker/domain/broadcast_status.py``)."""

from broker.domain.broadcast_status import closing_action_for_workers, fold_status
from broker.schemas.core import BroadcastStatusEnum, SignalActionEnum


def test_one_shared_strategy_action_is_kept():
  assert closing_action_for_workers(["SL"]) is SignalActionEnum.SL
  assert closing_action_for_workers(["TP2", "TP2"]) is SignalActionEnum.TP2
  assert closing_action_for_workers(["R_SL"]) is SignalActionEnum.R_SL


def test_a_close_with_no_strategy_action_is_flat():
  for action in ("TERMINAL_CLOSED", "FORCED_CLOSED", "FLATTED", None):
    assert closing_action_for_workers([action]) is SignalActionEnum.FLAT


def test_accounts_leaving_in_different_ways_close_as_flat():
  assert closing_action_for_workers(["SL", "TP2"]) is SignalActionEnum.FLAT


def test_no_workers_is_flat():
  assert closing_action_for_workers([]) is SignalActionEnum.FLAT


def test_fold_status_runs_forward():
  events = [{"action": "LONG"}, {"action": "TP1"}, {"action": "LONG"}]
  assert fold_status(events) is BroadcastStatusEnum.TP1
  assert fold_status([*events, {"action": "SL"}]) is BroadcastStatusEnum.CLOSED


def test_a_reopen_steps_back_to_the_status_it_carries():
  events = [
    {"action": "LONG"},
    {"action": "SL", "source": "WORKERS"},
    {"action": "LONG", "source": "WORKERS", "reopen": True, "status": "RUNNING"},
  ]
  assert fold_status(events) is BroadcastStatusEnum.RUNNING
  assert fold_status([*events, {"action": "FLAT"}]) is BroadcastStatusEnum.CLOSED


def test_fold_status_ignores_what_it_cannot_read():
  assert fold_status([]) is None
  assert fold_status([{"action": "NOPE"}, "junk"]) is None


def test_a_single_target_tp_closes_the_cycle():
  events = [{"action": "LONG"}, {"action": "TP"}]
  assert fold_status(events) is BroadcastStatusEnum.CLOSED


def test_workers_leaving_at_the_single_target_close_it_as_tp():
  assert closing_action_for_workers(["TP", "TP"]) is SignalActionEnum.TP
  assert closing_action_for_workers(["TP", "SL"]) is SignalActionEnum.FLAT
