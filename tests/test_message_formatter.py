from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from broker.helpers import emoji_constants as em
from broker.helpers.closed_body import is_closed_body
from broker.helpers.message_formatter import (
  format_blocked_message,
  format_rejected_signal_message,
  format_broadcast_message,
  format_broadcast_update_notice,
  worker_label,
)
from broker.schemas.account_schema import MarketTypeEnum
from broker.schemas.trade_schema import TradeStatusEnum
from broker.schemas.core import BroadcastStatusEnum, SignalActionEnum
from broker.schemas.webhook_schema import PositionSchema, WebhookPayload


#: What follows the direction word in a headline: symbol, then timeframe "60".
HEAD = "OANDA:XAUUSD · H1"


def _payload(**overrides) -> WebhookPayload:
  base = dict(
    strategy="strat",
    symbol="OANDA:XAUUSD",
    timeframe="60",
    timestamp=datetime(2026, 1, 1, 12, 30, 0, tzinfo=timezone.utc),
    position=PositionSchema(
      action=SignalActionEnum.LONG,
      price=100.0,
      quantity=1.0,
      sl=95.0,
      tp1=110.0,
      tp2=120.0,
    ),
    token="secret",
  )
  base.update(overrides)
  return WebhookPayload(**base)


def _event(action="LONG", **overrides) -> dict:
  base = {
    "action": action,
    "price": 100.0,
    "quantity": 1.0,
    "sl": 95.0,
    "tp1": 110.0,
    "tp2": 120.0,
    "risk_percent": 2.0,
    "timestamp": "2026-01-01T12:30:00+00:00",
    "attempt": None,
  }
  base.update(overrides)
  return base


def _record(events=None, status=BroadcastStatusEnum.RUNNING, **overrides):
  """Stand-in for a ``broadcast_messages`` row (the formatter is duck-typed)."""
  base = dict(
    symbol="OANDA:XAUUSD",
    timeframe="60",
    strategy="strat",
    signal_uxid="9f2c4b7e18a3d605",
    status=status,
    events=events if events is not None else [_event()],
  )
  base.update(overrides)
  return SimpleNamespace(**base)


# ── Header ─────────────────────────────────────────────────────────


def test_headline_reads_direction_outcome_then_the_trade():
  msg = format_broadcast_message(_record())
  # Timeframe "60" -> H1. The two glyphs come first so a scrolled channel can be
  # read by colour and shape alone: the entry's square, then how far it got.
  assert msg.splitlines()[0] == f"{em.LONG}{em.CYCLE_RUNNING} LONG OANDA:XAUUSD · H1"


def test_a_short_headline_leads_with_the_short_square():
  msg = format_broadcast_message(_record(events=[_event("SHORT")]))
  assert msg.splitlines()[0] == f"{em.SHORT}{em.CYCLE_RUNNING} SHORT OANDA:XAUUSD · H1"


def test_the_headline_escapes_what_the_producer_sent():
  msg = format_broadcast_message(_record(symbol="A<B"))
  assert msg.splitlines()[0].startswith(f"{em.LONG}{em.CYCLE_RUNNING} LONG A&lt;B")


def test_header_shows_strategy_and_cycle_id():
  msg = format_broadcast_message(_record(), include_meta=True)
  assert "Strategy: strat" in msg
  assert "Signal: 9f2c4b7e18a3d605" in msg


def test_header_omits_strategy_without_include_meta():
  """The public audience gets the bare body — no strategy internals."""
  msg = format_broadcast_message(_record())
  assert "Strategy:" not in msg


def test_public_body_still_carries_the_signal_uxid():
  """The uxid is how a reader refers to a cycle, so it is not an internal."""
  msg = format_broadcast_message(_record())
  assert "Signal: 9f2c4b7e18a3d605" in msg


def test_the_signal_uxid_is_not_repeated_for_the_private_audience():
  """Private shows it in the "Signal info" box; it must not appear twice."""
  msg = format_broadcast_message(_record(), include_meta=True)
  assert msg.count("Signal: ") == 1


def test_running_cycle_shows_the_running_icon_and_no_result():
  msg = format_broadcast_message(_record())
  assert msg.startswith(f"{em.LONG}{em.CYCLE_RUNNING} LONG")
  assert " · " in msg.splitlines()[0] and msg.splitlines()[0].endswith("H1")


def test_a_stop_out_shows_the_cross_and_names_the_stop():
  msg = format_broadcast_message(
    _record(events=[_event(), _event("SL")], status=BroadcastStatusEnum.CLOSED)
  )
  assert msg.splitlines()[0] == f"{em.LONG}{em.SL} LONG {HEAD} · SL"


def test_a_stop_after_a_partial_take_profit_is_not_drawn_as_a_loss():
  """Part of the trade was banked, so a bare cross would read as a lost trade."""
  msg = format_broadcast_message(
    _record(
      events=[_event(), _event("TP1"), _event("SL")],
      status=BroadcastStatusEnum.CLOSED,
    )
  )
  assert msg.splitlines()[0] == f"{em.LONG}{em.PARTIAL_STOP} LONG {HEAD} · TP1 → SL"


@pytest.mark.parametrize(
  ("action", "glyph"),
  [
    ("TP2", em.TP2),
    ("TP", em.TP),
    ("SL", em.SL),
    ("R_SL", em.R_SL),
    ("FLAT", em.FLAT),
  ],
)
def test_every_closing_action_has_its_own_headline(action, glyph):
  msg = format_broadcast_message(
    _record(events=[_event(), _event(action)], status=BroadcastStatusEnum.CLOSED)
  )
  assert msg.splitlines()[0] == f"{em.LONG}{glyph} LONG {HEAD} · {action}"


def test_a_win_and_a_loss_do_not_share_a_headline_glyph():
  assert em.TP2 != em.SL
  assert em.LONG not in (em.TP2, em.SL) and em.SHORT not in (em.TP2, em.SL)


def test_a_closed_row_without_a_closing_event_still_says_closed():
  msg = format_broadcast_message(
    _record(events=[_event()], status=BroadcastStatusEnum.CLOSED)
  )
  assert msg.splitlines()[0] == f"{em.LONG}{em.CYCLE_CLOSED} LONG {HEAD} · CLOSED"


def test_tp1_cycle_shows_the_tp1_icon_and_word():
  """A partial take-profit is the third header state — the position is still
  live, so neither RUNNING (nothing taken off) nor CLOSED (trade out) says it."""
  msg = format_broadcast_message(
    _record(events=[_event(), _event("TP1")], status=BroadcastStatusEnum.TP1)
  )
  assert msg.splitlines()[0] == f"{em.LONG}{em.TP1} LONG {HEAD} · TP1"


def test_tp2_cycle_still_shows_closed():
  """TP2 takes the rest of the position off, so it keeps the closing header
  rather than getting one of its own."""
  msg = format_broadcast_message(
    _record(events=[_event(), _event("TP2")], status=BroadcastStatusEnum.CLOSED)
  )
  assert msg.splitlines()[0] == f"{em.LONG}{em.TP2} LONG {HEAD} · TP2"


def test_header_catches_up_with_a_cycle_recorded_before_the_tp1_status():
  """A row written before the TP1 status existed still says RUNNING, but its
  events say the partial fill happened — and the reply notice under the body
  is rendered from those events, so the body has to agree with it."""
  msg = format_broadcast_message(
    _record(events=[_event(), _event("TP1")], status=BroadcastStatusEnum.RUNNING)
  )
  assert msg.startswith(f"{em.LONG}{em.TP1} LONG")


def test_header_keeps_the_entry_emoji_after_the_cycle_closes():
  """The icon identifies the trade direction, so a SL must not turn a long
  cycle's header red."""
  msg = format_broadcast_message(
    _record(events=[_event("SHORT"), _event("TP2")], status=BroadcastStatusEnum.CLOSED)
  )
  assert msg.splitlines()[0].startswith(em.SHORT)


def test_missing_timeframe_is_omitted():
  msg = format_broadcast_message(_record(timeframe=None))
  assert "()" not in msg


# ── Timeline ───────────────────────────────────────────────────────


def test_every_event_appears_in_order():
  msg = format_broadcast_message(
    _record(events=[_event(), _event("TP1"), _event("SL")])
  )
  # The entry names the direction in the header; its follow-ups are listed
  # in the Actions box, in the order they arrived.
  assert msg.index("LONG") < msg.index(f"{em.TP1} TP1") < msg.index(f"{em.SL} SL")


def test_entry_event_renders_price_size_risk_and_levels():
  msg = format_broadcast_message(_record())
  assert "Price: 100" in msg
  assert "Quantity: 1 | Risk: 2%" in msg
  assert "SL: 95 | TP1: 110 | TP2: 120" in msg


def test_follow_up_event_does_not_repeat_the_levels():
  """The brackets belong to the entry box; an action line carries only what
  that action did."""
  msg = format_broadcast_message(_record(events=[_event(), _event("TP1", price=110.0)]))
  actions = msg.split("Actions:", 1)[1]
  assert "TP2: 120" not in actions
  assert "Price: 110" in actions


def test_position_flags_render_on_the_entry():
  msg = format_broadcast_message(
    _record(
      events=[
        _event(
          tp1_percent=50.0,
          move_sl_to_be=False,
          is_running=True,
          is_scale_position=True,
          scale_strategy="pullback",
        )
      ]
    ),
    include_meta=True,
  )
  assert "TP1%: 50%" in msg
  assert f"SL→BE: {em.FLAG_OFF}" in msg
  assert f"Running: {em.FLAG_ON}" in msg
  assert "pullback" in msg


def test_flags_absent_when_the_strategy_sent_none():
  msg = format_broadcast_message(_record())
  assert "Running:" not in msg
  assert "SL→BE:" not in msg


def test_unknown_action_falls_back_to_the_default_emoji():
  """With no recorded entry there is no direction to show, so no guess is made."""
  msg = format_broadcast_message(_record(events=[_event("SOMETHING_NEW")]))
  assert msg.splitlines()[0] == f"{em.DEFAULT_SIGNAL}{em.CYCLE_RUNNING} {HEAD}"


def test_empty_cycle_still_renders_a_header():
  msg = format_broadcast_message(_record(events=[]))
  assert msg.splitlines()[0] == f"{em.DEFAULT_SIGNAL}{em.CYCLE_RUNNING} {HEAD}"


# ── Time formatting ────────────────────────────────────────────────


def test_time_defaults_to_utc_plus_7():
  msg = format_broadcast_message(_record(events=[_event(), _event("TP1")]))
  assert "2026-01-01 19:30:00 (UTC+7)" in msg


def test_time_honors_custom_timezone_offset():
  msg = format_broadcast_message(
    _record(events=[_event(), _event("TP1")]), timezone_offset="-5"
  )
  assert "2026-01-01 07:30:00 (UTC-5)" in msg


def test_naive_timestamp_is_read_as_utc():
  msg = format_broadcast_message(
    _record(events=[_event(), _event("TP1", timestamp="2026-01-01T12:30:00")])
  )
  assert "2026-01-01 19:30:00 (UTC+7)" in msg


def test_unparseable_timestamp_is_shown_as_is():
  msg = format_broadcast_message(
    _record(events=[_event(), _event("TP1", timestamp="whenever")])
  )
  assert "whenever" in msg


# ── Retry marker ───────────────────────────────────────────────────


def test_no_retry_marker_on_a_first_attempt():
  msg = format_broadcast_message(_record())
  assert em.CYCLE_RETRY not in msg


def test_retry_marker_shows_the_attempt_number():
  msg = format_broadcast_message(_record(events=[_event(), _event("TP1", attempt=3)]))
  assert f"{em.CYCLE_RETRY} attempt 3" in msg


# ── Raw section (indicators / inputs) ──────────────────────────────


def test_raw_section_excluded_by_default():
  msg = format_broadcast_message(
    _record(events=[_event(indicators={"wt1": 1.23}, inputs={"bb_len": 20})])
  )
  assert "Indicators:" not in msg
  assert "Inputs:" not in msg


def test_raw_section_included_when_flag_on():
  msg = format_broadcast_message(
    _record(events=[_event(indicators={"wt1": 1.23}, inputs={"bb_len": 20})]),
    include_raw=True,
    include_meta=True,
  )
  assert "wt1: 1.23" in msg
  assert "bb_len: 20" in msg


def test_raw_section_needs_include_meta_too():
  """The raw dump is operator-facing; the public body never carries it,
  ``include_raw`` alone is not enough."""
  msg = format_broadcast_message(
    _record(events=[_event(indicators={"wt1": 1.23}, inputs={"bb_len": 20})]),
    include_raw=True,
  )
  assert "wt1: 1.23" not in msg


def test_raw_section_skips_none_values():
  msg = format_broadcast_message(
    _record(events=[_event(indicators={"wt1": 1.0, "wt2": None})]),
    include_raw=True,
    include_meta=True,
  )
  assert "wt1: 1.0" in msg
  assert "wt2" not in msg


def test_raw_section_uses_only_the_latest_event():
  """A cycle would otherwise repeat a full indicator dump per action."""
  msg = format_broadcast_message(
    _record(
      events=[
        _event(indicators={"wt1": 1.0}),
        _event("TP1", indicators={"wt1": 99.0}),
      ]
    ),
    include_raw=True,
    include_meta=True,
  )
  assert "wt1: 99.0" in msg
  assert "wt1: 1.0" not in msg


# ── Execution table (public audience) ──────────────────────────────


def _worker(
  account_id="12345678",
  gateway="MT5",
  status=TradeStatusEnum.OPENED,
  action="OPENED",
):
  return SimpleNamespace(
    account_id=account_id,
    gateway=gateway,
    market=MarketTypeEnum.FOREX,
    latest_status=status,
    latest_action=action,
    worker_id=f"FOREX-{gateway}-{account_id}",
  )


def _worker_rows(message: str) -> list[str]:
  """The Workers table's rows, header excluded."""
  lines = message.splitlines()
  # The box this table opens carries the <pre> that closes the previous one.
  start = next(index for index, line in enumerate(lines) if "Workers (" in line)
  return lines[start + 2 :]


def test_no_execution_table_without_workers():
  assert "Workers" not in format_broadcast_message(_record())


def test_no_execution_table_without_include_meta():
  """Passing workers alone is not enough — the public body never shows them."""
  msg = format_broadcast_message(
    _record(), workers=[_worker(), _worker("87654321", status=TradeStatusEnum.CLOSED)]
  )
  assert "Workers" not in msg


def test_execution_table_lists_worker_status_and_last_action():
  msg = format_broadcast_message(
    _record(),
    workers=[
      _worker(),
      _worker("87654321", status=TradeStatusEnum.CLOSED, action="SL"),
    ],
    include_meta=True,
  )
  assert "Workers (2)" in msg
  assert "MT5 ****5678" in msg
  assert "MT5 ****4321" in msg
  assert "OPENED" in msg
  assert "CLOSED" in msg
  # The body is boxed once at send time (BroadcastNotifier) and each later
  # section closes that box before opening its own, because Telegram
  # disallows a <pre> nested inside another.
  assert "<pre>" not in msg.replace("</pre>\n<pre>", "")
  name_column = "Name".ljust(len("MT5 ****5678"))
  assert f"{name_column}  Status  Last" in msg
  assert _worker_rows(msg) == [
    f"{'MT5 ****5678'.ljust(len(name_column))}  OPENED",
    f"{'MT5 ****4321'.ljust(len(name_column))}  CLOSED  SL",
  ]


def test_execution_table_status_is_only_open_closed_or_rejected():
  """Five ways of ending a trade, one question the column answers: is this
  account still in it? A partial take-profit leaves it in."""
  msg = format_broadcast_message(
    _record(),
    workers=[
      _worker("11111111", status=TradeStatusEnum.PARTIALLY_CLOSED, action="TP1"),
      _worker("22222222", status=TradeStatusEnum.FLAT, action="FLATTED"),
      _worker("33333333", status=TradeStatusEnum.REJECTED, action="REJECTED"),
    ],
    include_meta=True,
  )
  statuses = [row.split()[2] for row in _worker_rows(msg)]
  assert statuses == ["OPENED", "CLOSED", "REJECTED"]
  assert "PARTIALLY_CLOSED" not in msg


def test_execution_table_renames_the_worker_s_own_close_statuses():
  """``FORCED_CLOSED`` / ``TERMINAL_CLOSED`` name the worker's internals; the
  table says what happened to the position instead."""
  msg = format_broadcast_message(
    _record(),
    workers=[
      _worker("11111111", status=TradeStatusEnum.CLOSED, action="FORCED_CLOSED"),
      _worker("22222222", status=TradeStatusEnum.CLOSED, action="TERMINAL_CLOSED"),
      _worker("33333333", status=TradeStatusEnum.FLAT, action="FLATTED"),
    ],
    include_meta=True,
  )
  assert [row.split()[-1] for row in _worker_rows(msg)] == [
    "MANUAL",
    "TERMINATED",
    "FLAT",
  ]
  assert "FORCED_CLOSED" not in msg
  assert "TERMINAL_CLOSED" not in msg


def test_execution_table_leaves_last_blank_before_any_action():
  """An entry is the position itself and a refusal is the Status column's
  word, so neither repeats itself under ``Last`` — and a blank cell leaves no
  trailing space inside the <pre> box."""
  msg = format_broadcast_message(
    _record(),
    workers=[
      _worker("11111111"),
      _worker("22222222", status=TradeStatusEnum.REJECTED, action="REJECTED"),
      _worker("33333333", status=TradeStatusEnum.CLOSED, action=None),
    ],
    include_meta=True,
  )
  rows = _worker_rows(msg)
  assert [row.split()[-1] for row in rows] == ["OPENED", "REJECTED", "CLOSED"]
  assert not any(row.endswith(" ") for row in rows)


def test_execution_table_columns_line_up_on_the_widest_cell():
  msg = format_broadcast_message(
    _record(),
    workers=[
      _worker("42", status=TradeStatusEnum.REJECTED, action="REJECTED"),
      _worker("1234567890123", status=TradeStatusEnum.CLOSED, action="R_SL"),
    ],
    include_meta=True,
  )
  rows = _worker_rows(msg)
  name_width = len("MT5 1234****0123")
  assert rows == [
    f"{'MT5 42'.ljust(name_width)}  REJECTED",
    f"{'MT5 1234****0123'}  {'CLOSED'.ljust(len('REJECTED'))}  R_SL",
  ]


def test_worker_label_masks_the_account_id():
  """A public channel must not carry anyone's full account number."""
  label = worker_label(_worker(account_id="12345678"))
  assert "12345678" not in label
  assert label == "MT5 ****5678"


def test_worker_label_falls_back_to_the_market_without_a_gateway():
  assert worker_label(_worker(gateway=None)) == "FOREX ****5678"


def test_worker_label_keeps_a_short_account_id_as_is():
  assert worker_label(_worker(account_id="42")) == "MT5 42"


# ── Update notice ──────────────────────────────────────────────────


def test_notice_is_one_headline_ending_with_the_action():
  record = _record(events=[_event(), _event("TP1")], status=BroadcastStatusEnum.TP1)
  notice = format_broadcast_update_notice(record, 1)
  assert notice == f"{em.LONG}{em.TP1} LONG {HEAD} · TP1"
  assert len(notice.splitlines()) == 1


def test_a_notice_names_the_symbol_and_direction_a_phone_shows_on_its_own():
  record = _record(
    events=[_event("SHORT"), _event("SL")], status=BroadcastStatusEnum.CLOSED
  )
  assert format_broadcast_update_notice(record, 1) == (
    f"{em.SHORT}{em.SL} SHORT {HEAD} · SL"
  )


def test_the_notice_of_a_stop_after_tp1_says_so():
  record = _record(
    events=[_event(), _event("TP1"), _event("SL")],
    status=BroadcastStatusEnum.CLOSED,
  )
  assert format_broadcast_update_notice(record, 2) == (
    f"{em.LONG}{em.PARTIAL_STOP} LONG {HEAD} · TP1 → SL"
  )
  assert format_broadcast_update_notice(record, 1) == (
    f"{em.LONG}{em.TP1} LONG {HEAD} · TP1"
  )


def test_notice_of_a_closing_action_says_closed():
  record = _record(events=[_event(), _event("SL")], status=BroadcastStatusEnum.CLOSED)
  expected = f"{em.LONG}{em.SL} LONG {HEAD} · SL"
  assert format_broadcast_update_notice(record, 1) == expected


def test_notice_of_an_earlier_action_is_not_back_dated_to_closed():
  """The row's status is already CLOSED once the trade is out; the
  intermediate TP1 was still announced while the position was live, so its
  notice keeps the status it had at the time."""
  record = _record(
    events=[_event(), _event("TP1"), _event("TP2")],
    status=BroadcastStatusEnum.CLOSED,
  )
  assert format_broadcast_update_notice(record, 1).startswith(f"{em.LONG}{em.TP1} ")
  assert format_broadcast_update_notice(record, 2).startswith(f"{em.LONG}{em.TP2} ")


def test_notice_of_an_unknown_event_index_is_none():
  record = _record(events=[_event()])
  assert format_broadcast_update_notice(record, 1) is None
  assert format_broadcast_update_notice(record, -1) is None


def test_notice_of_an_unknown_action_still_renders():
  record = _record(events=[_event(), _event("MYSTERY")])
  assert (
    format_broadcast_update_notice(record, 1)
    == f"{em.LONG}{em.CYCLE_RUNNING} LONG {HEAD} · MYSTERY"
  )


# ── Blocked message ────────────────────────────────────────────────


def test_blocked_message_contents():
  msg = format_blocked_message(_payload())
  assert em.BLOCKED in msg
  assert "OANDA:XAUUSD" in msg
  assert "signal_blocked" in msg


# ── A cycle reopened by a late holder ──────────────────────────────


def _reopened_record():
  reopen = dict(_event("LONG"), source="WORKERS", reopen=True, status="RUNNING")
  return _record(
    events=[_event(), dict(_event("SL"), source="WORKERS"), reopen],
    status=BroadcastStatusEnum.RUNNING,
  )


def test_a_reopened_cycle_reads_running_again():
  body = format_broadcast_message(_reopened_record())
  assert body.splitlines()[0] == f"{em.LONG}{em.CYCLE_RUNNING} LONG {HEAD}"


def test_the_notices_follow_the_close_and_the_reopen():
  record = _reopened_record()
  assert format_broadcast_update_notice(record, 1).startswith(f"{em.LONG}{em.SL} ")
  assert format_broadcast_update_notice(record, 2).startswith(
    f"{em.LONG}{em.CYCLE_RUNNING} "
  )


def test_a_reopen_is_labelled_rather_than_read_as_a_new_entry():
  body = format_broadcast_message(_reopened_record())
  assert "LONG reopened" in body
  # The entry line in the position box is left as it was.
  assert body.count("LONG reopened") == 1


def test_the_reopen_notice_names_the_reopen():
  notice = format_broadcast_update_notice(_reopened_record(), 2)
  assert notice.endswith("LONG reopened")


def test_a_plain_entry_is_not_labelled_reopened():
  notice = format_broadcast_update_notice(_reopened_record(), 0)
  assert "reopened" not in notice


# ── A symbol Telegram would turn into a link ───────────────────────


def _closed(symbol, events=None):
  return _record(
    events=events or [_event(), _event("TP2")],
    status=BroadcastStatusEnum.CLOSED,
    symbol=symbol,
    expires_at=1,
  )


def test_a_domain_like_symbol_is_kept_from_becoming_a_link_when_sent_bare():
  """Outside a <pre> box Telegram links ``US30.cash``; <code> is skipped."""
  body = format_broadcast_message(_closed("US30.cash"))
  assert body.splitlines()[0] == (
    f"{em.LONG}{em.TP2} LONG <code>US30.cash</code> · H1 · TP2"
  )
  assert format_broadcast_update_notice(_closed("US30.cash"), 1) == (
    f"{em.LONG}{em.TP2} LONG <code>US30.cash</code> · H1 · TP2"
  )


def test_an_ordinary_symbol_is_left_as_it_is():
  body = format_broadcast_message(_closed("OANDA:XAUUSD"))
  assert "<code>" not in body


def test_a_running_body_never_wraps_the_symbol():
  """It sits inside a <pre> box, where nothing is detected."""
  running = _record(symbol="US30.cash")
  assert "<code>" not in format_broadcast_message(running)
  assert "<code>" not in format_broadcast_update_notice(running, 0)


def test_the_symbol_wrapped_for_a_link_is_still_escaped():
  body = format_broadcast_message(_closed("A.b<c"))
  assert "<code>A.b&lt;c</code>" in body


# ── Which bodies go out unboxed ────────────────────────────────────


def test_a_closed_headline_is_a_closed_body():
  for action in ("TP2", "TP", "SL", "R_SL", "FLAT"):
    record = _record(
      events=[_event(), _event(action)], status=BroadcastStatusEnum.CLOSED
    )
    assert is_closed_body(format_broadcast_message(record))
    assert is_closed_body(format_broadcast_update_notice(record, 1))


def test_a_running_or_partial_headline_is_not_a_closed_body():
  running = _record()
  partial = _record(events=[_event(), _event("TP1")], status=BroadcastStatusEnum.TP1)
  assert not is_closed_body(format_broadcast_message(running))
  assert not is_closed_body(format_broadcast_message(partial))
  assert not is_closed_body(format_broadcast_update_notice(partial, 1))


def test_the_collapsed_line_is_a_closed_body():
  assert is_closed_body("[CLOSED]Signal: 9F2C4B7E18A3D605")


def test_rejected_signal_message_carries_the_gate_s_own_reason():
  msg = format_rejected_signal_message(
    _payload(), reason="its timestamp is 125.4s old, past the 60s limit"
  )
  assert "Broker signal rejected" in msg
  assert "its timestamp is 125.4s old, past the 60s limit" in msg
  # The operator needs to know the signal is durable, not merely logged.
  assert "REJECTED" in msg


def test_rejected_signal_message_names_the_cycle_and_the_action():
  payload = _payload()
  msg = format_rejected_signal_message(payload, reason="whatever the gate said")
  assert "LONG" in msg
  assert payload.signal_uxid in msg


def test_single_target_entry_renders_its_one_take_profit():
  entry = _event(tp1=None, tp2=None, tp=110.0)
  msg = format_broadcast_message(_record(events=[entry]))
  assert "SL: 95 | TP: 110" in msg
  assert "TP1:" not in msg and "TP2:" not in msg


def test_single_target_tp_closes_the_message():
  entry = _event(tp1=None, tp2=None, tp=110.0)
  msg = format_broadcast_message(
    _record(
      events=[entry, _event("TP", price=110.0)], status=BroadcastStatusEnum.CLOSED
    )
  )
  assert f"{em.TP} TP" in msg
