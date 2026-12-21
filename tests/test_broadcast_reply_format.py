"""The signal table a reader gets back, and the buttons that open its rows."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

from broker.helpers.broadcast_reply_format import (
  format_signal_list,
  format_signal_list_keyboard,
)
from broker.db.models import BroadcastMessage
from broker.schemas.core import BroadcastStatusEnum, SignalActionEnum

NOW = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)


def _cycle(
  signal_uxid="4330216F2E02A8B9",
  symbol="XAUUSD",
  *,
  events=None,
  actions="LONG",
  latest=SignalActionEnum.LONG,
  status=BroadcastStatusEnum.RUNNING,
) -> BroadcastMessage:
  record = BroadcastMessage(
    id=uuid.uuid4(),
    strategy="MT5_GOLD_M5_V1",
    signal_uxid=signal_uxid,
    symbol=symbol,
    timeframe="M15",
    actions=actions,
    latest_action=latest,
    status=status,
    events=events
    if events is not None
    else [
      {
        "action": "LONG",
        "price": 2650.5,
        "tp1": 2660.0,
        "tp2": 2670.0,
        "sl": 2640.0,
        "timestamp": NOW.isoformat(),
      }
    ],
    last_seq=1,
  )
  record.createdAt = NOW
  return record


def test_the_table_carries_every_column_asked_for():
  text = format_signal_list([_cycle()], total=1, offset=0)
  for header in ("SIGNAL ID", "SYMBOL", "TF", "ENTRY (TP|TP1|TP2|SL)", "LAST"):
    assert header in text
  assert "4330216F2E02A8B9" in text
  assert "M15" in text


def test_the_entry_column_shows_the_price_and_its_levels():
  text = format_signal_list([_cycle()], total=1, offset=0)
  assert "2650.5 (—|2660|2670|2640)" in text


def test_a_level_the_producer_left_out_keeps_its_slot():
  # Four slots in a fixed order, so two rows can be compared without counting
  # separators.
  cycle = _cycle(events=[{"action": "LONG", "price": 100.0, "sl": 90.0}])
  text = format_signal_list([cycle], total=1, offset=0)
  assert "100 (—|—|—|90)" in text


def test_a_cycle_with_no_recorded_entry_renders_a_dash():
  cycle = _cycle(events=[])
  assert "—" in format_signal_list([cycle], total=1, offset=0)


def test_an_open_trade_with_nothing_yet_reads_as_running():
  # Repeating the entry action in Last tells a reader nothing the entry column
  # does not already show.
  text = format_signal_list([_cycle()], total=1, offset=0)
  assert "RUNNING" in text


def test_an_open_trade_that_has_moved_shows_its_last_action():
  cycle = _cycle(
    actions="LONG,TP1", latest=SignalActionEnum.TP1, status=BroadcastStatusEnum.TP1
  )
  assert "TP1" in format_signal_list([cycle], total=1, offset=0)


def test_the_heading_says_which_slice_is_shown():
  text = format_signal_list([_cycle(), _cycle("AA30216F2E02A8B9")], total=9, offset=4)
  assert "5–6 / 9" in text


def test_row_numbers_continue_across_pages():
  # The buttons are numbered with the rows, so page two starts at nine.
  text = format_signal_list([_cycle()], total=20, offset=8)
  assert "\n9  " in text


def test_a_symbol_filter_is_named_in_the_heading():
  assert "XAUUSD" in format_signal_list([_cycle()], total=1, offset=0, symbol="XAUUSD")


def test_an_empty_list_says_so_without_a_table():
  text = format_signal_list([], total=0, offset=0)
  assert "<pre>" not in text
  assert "No broadcast trades" in text


def test_an_empty_filtered_list_names_the_symbol():
  text = format_signal_list([], total=0, offset=0, symbol="EURUSD")
  assert "EURUSD" in text


def test_cells_are_escaped():
  cycle = _cycle(symbol="A<B>")
  text = format_signal_list([cycle], total=1, offset=0)
  assert "A&lt;B&gt;" in text


# ── Buttons ─────────────────────────────────────────────────────────


def test_each_row_gets_a_view_button_carrying_its_id():
  keyboard = format_signal_list_keyboard([_cycle()], total=1, offset=0, limit=8)
  button = keyboard["inline_keyboard"][0][0]
  assert button["callback_data"] == "bqv:4330216F2E02A8B9"
  assert button["text"] == "🔍 1"


def test_buttons_wrap_at_four_to_a_row():
  cycles = [_cycle(f"{index:016X}") for index in range(6)]
  keyboard = format_signal_list_keyboard(cycles, total=6, offset=0, limit=8)
  assert [len(row) for row in keyboard["inline_keyboard"]] == [4, 2]


def test_the_first_page_offers_next_but_not_prev():
  keyboard = format_signal_list_keyboard([_cycle()], total=20, offset=0, limit=8)
  labels = [b["text"] for b in keyboard["inline_keyboard"][-1]]
  assert labels == ["Next ▶️"]


def test_the_last_page_offers_prev_but_not_next():
  keyboard = format_signal_list_keyboard([_cycle()], total=9, offset=8, limit=8)
  nav = keyboard["inline_keyboard"][-1]
  assert [b["text"] for b in nav] == ["◀️ Prev"]
  assert nav[0]["callback_data"] == "bqp:0"


def test_a_symbol_filter_survives_a_page_turn():
  keyboard = format_signal_list_keyboard(
    [_cycle()], total=20, offset=0, limit=8, symbol="XAUUSD"
  )
  assert keyboard["inline_keyboard"][-1][0]["callback_data"] == "bqp:8:XAUUSD"


def test_a_single_page_gets_no_nav_row():
  keyboard = format_signal_list_keyboard([_cycle()], total=1, offset=0, limit=8)
  assert len(keyboard["inline_keyboard"]) == 1


def test_an_empty_list_gets_no_keyboard():
  assert format_signal_list_keyboard([], total=0, offset=0, limit=8) is None


def test_callback_data_stays_inside_telegrams_limit():
  keyboard = format_signal_list_keyboard(
    [_cycle()], total=20, offset=0, limit=8, symbol="XAUUSDMICRO"
  )
  for row in keyboard["inline_keyboard"]:
    for button in row:
      assert len(button["callback_data"].encode()) <= 64
