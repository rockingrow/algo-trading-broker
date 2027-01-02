"""
app/presenters/messages.py — Render broker API payloads into Telegram HTML.

All dynamic values are HTML-escaped. Keep presentation here so handlers stay
about flow control, not string building.
"""

from __future__ import annotations

import html
from typing import Any, Optional

from app import emojis, paged_lists
from app.utils.pagination import Page
from app.utils.table import ACTIVE_MARK, render_table
from app.utils.timezone import SHORT_TIME_FMT, format_local_time, format_utc_label

# Broker wire action → the bot command that triggered it. Users type /prevent,
# not BLOCK_SIGNAL; echoing the enum back leaks broker vocabulary at them.
_ACTION_LABEL = {
  "FLAT": "Flat",
  "BLOCK_SIGNAL": "Prevent",
  "ALLOW_SIGNAL": "Allow",
}

# Table cells must stay single-width, so the status shows as an abbreviation
# rather than the colour-coded circle a free-form line could afford.
_STATUS_LABEL = {
  "OPENED": "OPEN",
  "CLOSED": "CLOSED",
  "FLAT": "FLAT",
  "REJECTED": "REJECT",
  "PARTIALLY_CLOSED": "PARTIAL",
}


def _esc(value: Any) -> str:
  return html.escape(str(value)) if value is not None else "—"


def _fmt_num(value: Optional[float]) -> str:
  if value is None:
    return "—"
  try:
    return f"{float(value):,.2f}"
  except (TypeError, ValueError):
    return _esc(value)


def _fmt_pnl(realized: Any) -> str:
  """Signed realised PnL reported by the worker, or ``—`` when unknown."""
  if realized is None:
    return "—"
  try:
    pnl = float(realized)
  except (TypeError, ValueError):
    return "—"
  sign = "+" if pnl >= 0 else ""
  return f"{sign}{pnl:,.2f}"


def _trade_row(trade: dict[str, Any], tz_offset_hours: float) -> tuple[str, ...]:
  """One trade as raw table cells — render_table escapes and pads them."""
  status = str(trade.get("status", ""))
  return (
    str(trade.get("symbol") or "—"),
    str(trade.get("action") or "—"),
    _STATUS_LABEL.get(status, status),
    _fmt_num(trade.get("price")),
    _fmt_num(trade.get("quantity")),
    _fmt_num(trade.get("account_balance")),
    _fmt_pnl(trade.get("realized_pnl")),
    format_local_time(
      trade.get("updatedAt"), tz_offset_hours, fmt=SHORT_TIME_FMT, with_label=False
    ),
  )


def _trades_table(data: list[dict[str, Any]], tz_offset_hours: float) -> str:
  """The monospace trade table shared by ``/trades`` and the ``/status``
  open-positions section."""
  return render_table(
    headers=("SYMBOL", "ACTION", "STATUS", "PRICE", "QTY", "BALANCE", "PNL", "TIME"),
    rows=[_trade_row(t, tz_offset_hours) for t in data],
    aligns=("l", "l", "l", "r", "r", "r", "r", "l"),
    max_widths=(12, 6, 7, None, None, None, None, None),
  )


_TELEGRAM_TEXT_LIMIT = 4096

#: What each ``telegram_state`` means to somebody reading ``/admin_signal``.
_TELEGRAM_STATE_LABEL = {
  "NOT_SENT": "never posted",
  "ON_TELEGRAM": "shows the trade",
  "UNCONFIRMED": "posted, unconfirmed",
  "GONE": "deleted from the chat",
  "EXPIRED": "collapsed (expired)",
  "CLEANED": "collapsed (cleaned)",
}


def _public_status(
  trade: dict[str, Any], chat: dict[str, Any], tz_offset_hours: float
) -> Optional[str]:
  """Where a public message stands: ``opened``, ``closed`` or ``cleaned``.

  ``cleaned`` is the message's own state (either collapse, whoever asked for
  it); the other two are the trade's. None when nothing was posted or the
  message is known to be gone.
  """
  state = chat.get("telegram_state")
  if state in ("EXPIRED", "CLEANED"):
    if not chat.get("message_id"):
      # Clean runs used to delete, and a collapsed message can be deleted by
      # hand: the state stays, only the id goes. ``collapsed_at`` cannot tell
      # the two apart, so no time is given.
      return "deleted"
    at = chat.get("collapsed_at")
    return f"cleaned · {format_local_time(at, tz_offset_hours)}" if at else "cleaned"
  if state not in ("ON_TELEGRAM", "UNCONFIRMED"):
    return None
  if trade.get("status") != "CLOSED":
    return "opened"
  # An unconfirmed send has no message id, so the nightly job cannot reach it.
  due = trade.get("expires_at")
  # With collapsing switched off the deadline is on hold: nothing to promise.
  if due and state == "ON_TELEGRAM" and trade.get("expiry_enabled", True):
    return f"closed · cleans after {format_local_time(due, tz_offset_hours)}"
  return "closed"


def _text_units(text: str) -> int:
  return len(text.encode("utf-16-le")) // 2


def _signal_messages(heading: str, body: Any) -> list[str]:
  """Split at the broker's box boundaries, then at lines in oversized boxes.

  Split decoded text so each message has complete entities, emoji and pre
  tags. Charge the full heading including markup to leave a small margin.
  """
  messages = [heading]
  capacity = _TELEGRAM_TEXT_LIMIT - _text_units(heading) - 2
  remaining = capacity
  for box in str(body or "").strip().split("</pre>\n<pre>"):
    text = html.unescape(box)
    while text:
      # Keep the next box together if it fits on a fresh message.
      if remaining != capacity and _text_units(text) > remaining:
        messages.append(heading)
        remaining = capacity
      chunk = text[:remaining]
      if _text_units(chunk) > remaining:
        # A split surrogate pair belongs entirely to the next chunk.
        chunk = chunk.encode("utf-16-le")[: remaining * 2].decode("utf-16-le", "ignore")
      if len(chunk) < len(text):
        boundary = chunk.rfind("\n")
        if boundary > 0:
          chunk = chunk[: boundary + 1]
      separator = "\n\n" if remaining == capacity else "\n"
      messages[-1] += f"{separator}<pre>{html.escape(chunk, quote=False)}</pre>"
      remaining -= _text_units(chunk) + 1
      text = text[len(chunk) :]
  return messages


def _signal_headline(trade: dict[str, Any]) -> str:
  """``XAGUSD · M15 · CLOSED`` — the trade in one line."""
  parts = [_esc(trade.get("symbol"))]
  timeframe = trade.get("timeframe")
  if timeframe:
    value = str(timeframe)
    if value.isdecimal():
      minutes = int(value)
      if minutes and minutes % 1440 == 0:
        value = f"D{minutes // 1440}"
      elif minutes and minutes % 60 == 0:
        value = f"H{minutes // 60}"
      else:
        value = f"M{minutes}"
    parts.append(_esc(value))
  parts.append(_esc(trade.get("status")))
  return " · ".join(parts)


def format_command_result(result: dict[str, Any]) -> str:
  # Unknown actions fall through escaped, so a new broker enum still displays.
  action = _ACTION_LABEL.get(str(result.get("action")), _esc(result.get("action")))
  scope = _esc(result.get("scope"))
  text = (
    f"{emojis.CHECK} Command <b>{action}</b> done\n"
    f"Scope: <code>{scope}</code>\n\n"
    "<i>The command has been dispatched to the worker via the broker.</i>"
  )
  if left_open := result.get("signals_left_open"):
    text += (
      f"\n\n{emojis.WARNING} Signals still open on Telegram that no worker took: "
      f"<b>{_esc(left_open)}</b>. A market or gateway filter does not close them."
    )
  return text


def _account_label(account: dict[str, Any]) -> str:
  """``12345678 (FOREX/MT5)``: an id alone may exist on two gateways."""
  kind = "/".join(
    str(part) for part in (account.get("market"), account.get("gateway")) if part
  )
  return f"<code>{_esc(account.get('account_id'))}</code>" + (
    f" ({_esc(kind)})" if kind else ""
  )


def _prop_line(label: str, value: Any) -> str:
  """One amount or count. Counts come as ``int`` from the broker and amounts of
  money as ``float``, and are shown accordingly.

  Nothing can remain below 0: there the limit has been exceeded, and the line says
  by how much, in the words of the worker's own messages."""
  over = ""
  if label.startswith("Remaining") and value < 0:
    over, value = f" (exceeded by {_fmt_num(-value)})", 0.0
  shown = f"{value:,}" if isinstance(value, int) else _fmt_num(value)
  return f"• {label}: <b>{shown}</b>{over}"


def _prop_block(title: str, *lines: tuple[str, Any]) -> str:
  """A titled list of the lines that have a value."""
  return "\n".join(
    [f"<b>{title}</b>"]
    + [_prop_line(label, value) for label, value in lines if value is not None]
  )


# What to tell the owner for each code the broker answers (``PropErrorEnum``).
_PROP_ERRORS = {
  "PROP_DISABLED": "Prop trading is off on this account's worker, so it keeps no "
  "prop statistics.",
  "NO_WORKER": "No worker has been set up for this account yet.",
  "WORKER_OFFLINE": "The worker is offline. Start it and try again.",
  "WORKER_TIMEOUT": "The worker is connected but did not answer. It may be busy, or "
  "too old to know this command: update it if this keeps happening.",
  "INVALID_REPLY": "The worker's answer could not be read. The broker and the worker "
  "may be on versions that do not match.",
  "INVALID_REQUEST": "The worker did not understand the request. The broker and the "
  "worker may be on versions that do not match.",
  "WRONG_ACCOUNT": "The worker is trading another account than this one.",
  "UNAVAILABLE": "The worker cannot read its statistics right now. Try again later.",
  "BROKER_UNREACHABLE": "The broker could not be reached. Try again later.",
  "BROKER_DISCONNECTED": "The broker has lost its connection to the workers. Try again "
  "in a minute.",
  "ACCOUNT_SWITCHED": "Another account is active now. Run /resetpropstats again.",
}

# Codes after which a reset may have been carried out: the answer is missing, or the
# worker failed on the way. ``UNAVAILABLE`` also stands for every code of a newer
# worker that the broker does not know.
_PROP_RESET_UNSURE = frozenset(
  {"WORKER_TIMEOUT", "INVALID_REPLY", "NO_ANSWER", "UNAVAILABLE"}
)


class UserMessages:
  """Message presenters for end-user (non-admin) handlers."""

  COMMANDS_HINT = (
    "<b>Available commands</b>\n"
    "/trades — Recent trades\n"
    "/exporttrades — All trades as a CSV file\n"
    "/dailyreport — Prop report: total and today\n"
    "/flat — Close all positions\n"
    "/prevent — Block new orders\n"
    "/allow — Allow new orders\n"
    "/maxorders — Max open positions\n"
    "/risk — Risk level of new entries\n"
    "/resetpropstats — Delete the prop statistics\n"
    "/signal — Show a signal by its id\n"
    "/status — Account info + open positions\n"
    "/myaccounts — List linked accounts\n"
    "/link — Add another account\n"
    "/switch — Change active account\n"
    "/unlink — Unlink active account\n"
    "/subscribe — Live trade alerts (active account)\n"
    "/unsubscribe — Stop trade alerts (active account)\n"
    "/subscribeall — Live trade alerts (all accounts)\n"
    "/unsubscribeall — Stop trade alerts (all accounts)"
  )

  @staticmethod
  def format_max_open_orders(state: dict[str, Any], account_id: Any = None) -> str:
    """The cap in force, where it came from, and how to change it.

    ``source`` is spelled out rather than implied by the number: "5" means two
    different things depending on whether the user chose it or inherited it, and
    only one of them is theirs to clear.

    The account is named because the reply that follows is a bare number: the
    user has to be able to see which account they are about to change, and the
    handler re-checks that same account before it writes.
    """
    limit = state.get("max_open_orders")
    inherited = state.get("source") != "account"
    shown = "<b>no limit</b>" if limit == 0 else f"<b>{_esc(limit)}</b>"
    origin = (
      "the broker-wide default" if inherited else "your own setting for this account"
    )
    lines = [
      f"{emojis.GEAR} <b>Max open positions</b>\n",
    ]
    if account_id is not None:
      lines.append(f"Account: <code>{_esc(account_id)}</code>\n")
    lines.append(f"Current: {shown} — {origin}\n")
    if not inherited:
      lines.append(
        f"Default if you clear it: <b>{_esc(state.get('global_max_open_orders'))}</b>\n"
      )
    lines.append(
      "\nThis caps how many positions your account may hold at once. A new entry "
      "beyond it is not placed — it is recorded as rejected and reported back.\n\n"
      "Send a new number (<code>0</code> = no limit), <code>-</code> to go back to "
      "the default, or /cancel to abort."
    )
    return "".join(lines)

  @staticmethod
  def format_max_open_orders_updated(state: dict[str, Any]) -> str:
    limit = state.get("max_open_orders")
    shown = "<b>no limit</b>" if limit == 0 else f"<b>{_esc(limit)}</b>"
    suffix = " (the broker-wide default)" if state.get("source") != "account" else ""
    return (
      f"{emojis.CHECK} <b>Max open positions updated</b>\n"
      f"Now: {shown}{suffix}\n\n"
      "<i>Your worker has been notified, and will apply it on reconnect "
      "regardless.</i>"
    )

  @staticmethod
  def _risk_level_label(level: Any) -> str:
    if not level:
      return "<b>Default</b> (each book's own risk)"
    return f"<b>Level {_esc(level)}</b> ({_esc(level)}% per trade)"

  @staticmethod
  def format_risk_level(state: dict[str, Any], account_id: Any) -> str:
    """The level in force and what picking another one does."""
    return (
      f"{emojis.GEAR} <b>Risk level</b>\n\n"
      f"Account: <code>{_esc(account_id)}</code>\n"
      f"Current: {UserMessages._risk_level_label(state.get('risk_level'))}\n\n"
      "Level N risks N% on every new entry, for all books. A level below the "
      "book's own risk has a closer SL and TP, a level above it has wider ones. "
      "Open positions are not changed.\n\n"
      "<b>Default</b> uses the worker's own .env risk if it is enabled, else the "
      "risk of each book.\n\n"
      f"{emojis.WARNING} Above the book's own risk, the strategy may consider the "
      "trade finished before your SL or TP is hit. From then on only that SL and TP, "
      "or /flat, close it."
    )

  @staticmethod
  def format_risk_level_updated(state: dict[str, Any], account_id: Any) -> str:
    return (
      f"{emojis.CHECK} <b>Risk level updated</b>\n"
      f"Account: <code>{_esc(account_id)}</code>\n"
      f"Now: {UserMessages._risk_level_label(state.get('risk_level'))}\n\n"
      "<i>Applies to new entries. Your worker has been notified, and will apply it "
      "on reconnect regardless.</i>"
    )

  @staticmethod
  def format_export_caption(count: int) -> str:
    return (
      f"{emojis.CHART} <b>{count:,} trade{'' if count == 1 else 's'}</b>, oldest "
      "first. Times are in UTC.\n\n"
      f"{emojis.WARNING} Numbers have a decimal point. A spreadsheet set to decimal "
      "commas reads <code>156.123</code> as 156123: set it to a decimal point before "
      "you open the file."
    )

  @staticmethod
  def format_prop_report(report: dict[str, Any], tz_offset_hours: float) -> str:
    """``/dailyreport``: the worker's totals, then today's row.

    A limit the worker reports as ``null`` is one it does not have or could not
    read. Its line is left out rather than shown empty."""
    total, daily = report.get("total") or {}, report.get("daily") or {}
    currency = f" · {_esc(report['currency'])}" if report.get("currency") else ""
    blocks = [
      f"{emojis.CHART} <b>Prop report</b>\n"
      f"Account: {_account_label(report)}{currency}\n"
      f"As of {_esc(format_local_time(report.get('generated_at'), tz_offset_hours))}",
      _prop_block(
        "TOTAL",
        ("Capital", total.get("capital")),
        ("Balance (sizes entries)", total.get("balance")),
        ("Real balance", total.get("real_balance")),
        ("Trades", total.get("trades")),
        ("Profit", total.get("profit")),
        ("Loss", total.get("loss")),
        ("Max loss", total.get("max_loss")),
        ("Remaining max loss", total.get("remaining_max_loss")),
      ),
      _prop_block(
        f"DAILY · {_esc(daily.get('day'))} (UTC day)",
        ("Balance", daily.get("balance")),
        ("Trades", daily.get("trades")),
        ("Profit", daily.get("profit")),
        ("Loss", daily.get("loss")),
        ("Max daily loss", daily.get("max_daily_loss")),
        ("Remaining daily loss", daily.get("remaining_daily_loss")),
        ("Remaining daily equity", daily.get("remaining_daily_equity")),
      ),
    ]
    unpriced = int(report.get("unpriced_exits") or 0)
    if unpriced > 0:
      exits = "1 closed exit has" if unpriced == 1 else f"{unpriced} closed exits have"
      blocks.append(
        f"{emojis.WARNING} {exits} no PnL from the platform, so the numbers above "
        "may be incomplete. Counted over all days on record, not only today."
      )
    return "\n\n".join(blocks)

  @staticmethod
  def format_prop_reset_confirm(account: dict[str, Any]) -> str:
    return (
      f"{emojis.WARNING} <b>Delete the prop statistics</b> of account "
      f"{_account_label(account)}?\n\n"
      "This deletes every daily row on the worker and sets the totals to 0: "
      "trades, profit and loss start again from nothing. "
      "<b>It cannot be undone.</b>\n\n"
      "Open positions and the trades in /trades are not touched."
    )

  @staticmethod
  def format_prop_reset_done(result: dict[str, Any]) -> str:
    rows = int(result.get("deleted_rows") or 0)
    return (
      f"{emojis.CHECK} <b>Prop statistics deleted</b>\n"
      f"Account: {_account_label(result)}\n"
      f"Rows deleted: <b>{rows:,}</b>\n\n"
      "The totals are back to 0. See /dailyreport."
    )

  @staticmethod
  def format_prop_error(code: Optional[str]) -> str:
    """Why there is no report. The user can act on most of these."""
    return f"{emojis.WARNING} " + _PROP_ERRORS.get(
      str(code), "The report could not be read. Try again later."
    )

  @staticmethod
  def format_prop_reset_error(code: Optional[str]) -> str:
    """Why a reset failed, and whether it may have happened all the same."""
    if code in _PROP_RESET_UNSURE:
      return (
        f"{emojis.WARNING} <b>The reset was not confirmed.</b> The statistics may or "
        "may not have been deleted. Check with /dailyreport before you try again. "
        "An older worker version does not know this command."
      )
    reason = _PROP_ERRORS.get(str(code), "Try again later.")
    return f"{emojis.WARNING} Nothing was deleted. {reason}"

  @staticmethod
  def format_broadcast_subscription(subscribed: bool, account: dict[str, Any]) -> str:
    """Confirm a /subscribe or /unsubscribe, naming the account it applied to.

    The opt-in is per account, so a bare "Subscribed." would leave a user with
    several accounts guessing which one they just changed. *account* is what the
    broker echoed back (``account_id``, ``market``, ``gateway``)."""
    label = _account_label(account)
    if subscribed:
      return (
        f"{emojis.CHECK} <b>Subscribed</b> — {label}\n\n"
        "You'll now get a message here the moment this account opens a trade. "
        "Each message updates itself as the trade moves — partial close, "
        f"close, flat — and carries {emojis.DETAIL} <b>Detail</b> and "
        f"{emojis.CYCLE_CLOSED} <b>Close</b> buttons while the trade is still "
        "running.\n\n"
        "This covers this account only; your other linked accounts are "
        "unchanged (/switch to change one). Use /unsubscribe to stop."
      )
    return (
      f"{emojis.CHECK} <b>Unsubscribed</b> — {label}\n\n"
      "You'll no longer get trade alerts for this account. Trades already "
      "showing in this chat keep updating until they close.\n\n"
      "Your other linked accounts are unchanged (/switch to change one). "
      "Use /subscribe to turn it back on."
    )

  @staticmethod
  def format_broadcast_subscription_all(
    subscribed: bool, result: dict[str, Any]
  ) -> str:
    """Confirm /subscribeall or /unsubscribeall, saying how many accounts it
    covered. *result* is the broker's reply (``accounts`` = links switched).

    The count is stated because the switch covers the accounts linked *now*: one
    linked later starts off, and the reply is where the user is told so."""
    count = int(result.get("accounts") or 0)
    accounts = f"{count} linked account{'' if count == 1 else 's'}"
    if subscribed:
      return (
        f"{emojis.CHECK} <b>Subscribed</b> — all accounts ({count})\n\n"
        f"You'll now get a trade card for each of your {accounts}: a message the "
        "moment one opens a trade, updating itself until it closes.\n\n"
        "An account you link later starts off — /subscribe on it, or run "
        "/subscribeall again. Use /unsubscribeall to stop for all of them, or "
        "/switch and /unsubscribe for just one."
      )
    return (
      f"{emojis.CHECK} <b>Unsubscribed</b> — all accounts ({count})\n\n"
      f"No more trade alerts for any of your {accounts}. Trades already showing "
      "in this chat keep updating until they close.\n\n"
      "Use /subscribeall to turn them all back on, or /switch and /subscribe for "
      "just one."
    )

  HELP_TEXT = (
    f"{emojis.ROBOT} <b>Trading Bot</b>\n\n"
    "This bot helps you track trades and control your account.\n\n"
    "Start with /start and enter the <b>UUID</b> code your admin gave you to link.\n\n"
    + COMMANDS_HINT
  )

  @staticmethod
  def format_account(account: dict[str, Any]) -> str:
    # No link status line: this only ever renders an account the caller is
    # already linked to, so it could never say anything but "linked".
    return (
      f"<b>{emojis.FOLDER} Account</b>\n"
      f"• ID: <code>{_esc(account.get('account_id'))}</code>\n"
      f"• Name: {_esc(account.get('account_name'))}\n"
      f"• Balance: <b>{_fmt_num(account.get('account_balance'))}</b>\n"
      f"• Market: {_esc(account.get('market'))}"
    )

  @staticmethod
  def format_accounts_list(
    page: Page[dict[str, Any]],
    with_switch_hint: bool = True,
  ) -> str:
    """One table row per linked account, starring the currently active one.

    The header states the page's range so a starred account on another page
    isn't mistaken for missing.

    ``with_switch_hint`` appends the "tap to switch" line, relevant only when
    the message is paired with the /switch inline picker keyboard.
    """
    if not page.items:
      return f"{emojis.EMPTY_MAILBOX} No linked accounts."
    table = render_table(
      headers=(ACTIVE_MARK, "MARKET", "GATEWAY", "ACCOUNT"),
      rows=[
        (
          ACTIVE_MARK if a.get("is_active") else "",
          a.get("market"),
          a.get("gateway") or "?",
          a.get("account_id"),
        )
        for a in page.items
      ],
      # ACCOUNT is capped because ids can be long (an email, say) — the rest
      # are short enums that size themselves.
      max_widths=(1, None, None, 24),
    )
    lines = [
      f"<b>{emojis.FOLDER} Your accounts</b> ({page.range_label})",
      "",
      table,
    ]
    if with_switch_hint:
      lines.append("\n<i>Tap an account below to make it active.</i>")
    return "\n".join(lines)

  @staticmethod
  def format_trades(payload: dict[str, Any], tz_offset_hours: float) -> str:
    page = paged_lists.TRADES.page_from_payload(payload)
    data = page.items

    if not data:
      return f"{emojis.EMPTY_MAILBOX} No trades yet."

    # The zone is stated once here rather than repeated on every row.
    header = (
      f"<b>{emojis.CHART} Trades</b> ({page.range_label}) · "
      f"times in {format_utc_label(tz_offset_hours)}"
    )
    return header + "\n\n" + _trades_table(data, tz_offset_hours)

  @staticmethod
  def format_status(
    account: dict[str, Any],
    positions: Optional[dict[str, Any]],
    tz_offset_hours: float,
    page: Optional[Page[dict[str, Any]]] = None,
  ) -> str:
    """``/status``: the account block plus an open-positions count line, and —
    when at least one position is open — the same table ``/trades`` renders,
    filtered to positions that are still running.

    ``positions`` is None when the broker call failed; the count line then
    says so instead of showing a wrong number.

    The table shows one *page* of the positions (the first when not given); the
    count line stays the total.
    """
    if positions is None:
      count_line = f"• Open positions: {emojis.WARNING} failed to load"
      data: list[dict[str, Any]] = []
    else:
      data = positions.get("data") or []
      count_line = f"• Open positions: <b>{positions.get('count', len(data))}</b>"

    blocks = [UserMessages.format_account(account) + "\n" + count_line]
    if data:
      page = page or paged_lists.STATUS_POSITIONS.page(data)
      blocks.append(
        f"<b>{emojis.CHART} Open positions</b> ({page.range_label}) · times in "
        f"{format_utc_label(tz_offset_hours)}\n\n"
        + _trades_table(page.items, tz_offset_hours)
      )
    return "\n\n".join(blocks)

  @staticmethod
  def format_signal(trade: dict[str, Any]) -> list[str]:
    """One trade, shown back to the reader who asked for it by its id.

    The body comes from the broker, re-rendered from the trade's stored events,
    so it carries the position block and the whole action timeline however the
    trade ended — including trades whose message in the channel has been cut
    down to a single line, which is the reason to ask.
    """
    return _signal_messages(
      f"{emojis.DETAIL} <b>Signal {_esc(trade.get('signal_uxid'))}</b>\n"
      f"{_signal_headline(trade)}",
      trade.get("body"),
    )

  @staticmethod
  def format_signal_not_found(signal_uxid: str) -> str:
    return (
      f"{emojis.EMPTY_MAILBOX} No signal <code>{_esc(signal_uxid)}</code>.\n"
      "Check the id on the message you copied it from."
    )

  SIGNAL_USAGE = (
    f"{emojis.DETAIL} <b>Show a signal</b>\n\n"
    "Send the signal id — the <code>Signal: &lt;id&gt;</code> line of a "
    "broadcast, or the whole line of a collapsed one.\n"
    "Example: <code>/signal 4330216F2E02A8B9</code>\n\n"
    "Send /cancel to abort."
  )


class AdminMessages:
  """Message presenters for admin-only handlers."""

  # setting key (from broker) → (display label, toggle endpoint slug).
  # Single source shared with keyboards.settings_keyboard.
  SETTING_META: dict[str, tuple[str, str]] = {
    "signal_blocked": ("Block signal", "block-signal"),
    "silent_signal": ("Mute notifications", "silent-signal"),
    "notification_include_signal_raw": (
      "Include raw in notification",
      "include-signal-raw",
    ),
  }

  @staticmethod
  def format_accounts_admin(page: Page[dict[str, Any]]) -> str:
    """One page of the full account table."""
    if not page.items:
      return f"{emojis.EMPTY_MAILBOX} No accounts yet."
    table = render_table(
      headers=("MARKET", "GATEWAY", "ACCOUNT", "NAME", "BALANCE", "USERS"),
      rows=[
        (
          a.get("market"),
          a.get("gateway") or "?",
          a.get("account_id"),
          a.get("account_name") or "—",
          _fmt_num(a.get("account_balance")),
          # An account may be managed by several people now, so show how many
          # rather than a yes/no mark.
          len(a.get("linked_user_ids") or []),
        )
        for a in page.items
      ],
      aligns=("l", "l", "l", "l", "r", "r"),
      max_widths=(None, None, 24, 20, None, None),
    )
    lines = [
      f"<b>{emojis.FOLDER} Accounts</b> ({page.range_label})",
      "",
      table,
    ]

    return "\n".join(lines)

  @staticmethod
  def format_admin_trades(
    account_id: str, payload: dict[str, Any], tz_offset_hours: float
  ) -> str:
    return (
      f"<b>Account</b> <code>{_esc(account_id)}</code>\n\n"
      + UserMessages.format_trades(payload, tz_offset_hours)
    )

  @staticmethod
  def format_settings(page: Page[dict[str, Any]]) -> str:
    if not page.items:
      return f"{emojis.EMPTY_MAILBOX} No settings found."
    table = render_table(
      headers=("STATE", "SETTING"),
      rows=[
        (
          s.get("state"),
          AdminMessages.SETTING_META.get(
            str(s.get("setting")), (str(s.get("setting")), "")
          )[0],
        )
        for s in page.items
      ],
    )
    return (
      f"<b>{emojis.GEAR} Broker settings</b> ({page.range_label})\n\n{table}\n\n"
      "<i>Tap a button below to toggle.</i>"
    )

  @staticmethod
  def format_new_account_prompt(
    market: str, gateway: str, page: Page[dict[str, Any]]
  ) -> str:
    """Ask for the new account_id, listing one page of the ids already taken."""
    text = f"Market: <b>{_esc(market)}</b> · Gateway: <b>{_esc(gateway)}</b>\n\n"
    if page.items:
      ids = "\n".join(f"• <code>{_esc(a.get('account_id'))}</code>" for a in page.items)
      text += f"Existing account_id(s) for this pair ({page.range_label}):\n{ids}\n\n"
    return text + (
      "Send the account_id to register (no market/gateway prefix — just the "
      "raw id, no ':' or spaces):"
    )

  @staticmethod
  def format_account_created(
    account: dict[str, Any], invite_url: Optional[str] = None
  ) -> str:
    """Fresh account plus its link token, and — when the deep link could be
    built — the one-tap invite URL, saving a trip through /admin_invite_url.

    *invite_url* is None when the bot username wasn't reachable; the raw token
    above still works, so the line is simply omitted rather than erroring."""
    invite = (
      f"{emojis.LINK} Invite link:\n<tg-spoiler>{_esc(invite_url)}</tg-spoiler>\n\n"
      if invite_url
      else ""
    )
    return (
      f"{emojis.CHECK} <b>Account created</b>\n"
      f"• ID: <code>{_esc(account.get('account_id'))}</code>\n"
      f"• Market: {_esc(account.get('market'))}\n"
      f"• Gateway: {_esc(account.get('gateway'))}\n\n"
      f"{emojis.KEY} Link token:\n"
      # No <code> inside the spoiler: Telegram renders code/pre entities through
      # the spoiler overlay, so the token stays readable before it is tapped.
      f"<tg-spoiler>{_esc(account.get('link_token'))}</tg-spoiler>\n\n"
      f"{invite}"
    )

  @staticmethod
  def format_rotate_result(result: dict[str, Any]) -> str:
    return (
      f"{emojis.KEY} New link token for <code>{_esc(result.get('account_id'))}</code> "
      f"({_esc(result.get('market'))}/{_esc(result.get('gateway') or '?')}):\n"
      f"<tg-spoiler><code>{_esc(result.get('link_token'))}</code></tg-spoiler>\n\n"
      "<i>Previous tokens have been revoked and every Telegram user that was "
      "linked to this account has been unlinked. Send this new token to whoever "
      "should have access now — the new token is the only way back in.</i>"
    )

  @staticmethod
  def format_invite_url(url: str, account: Optional[dict[str, Any]] = None) -> str:
    """One-tap invite link. The link token rides inside the URL, so the URL is
    itself the bearer secret — spoilered like the raw tokens above.

    *account* is omitted when the admin passed a bare code, since nothing was
    looked up to name it."""
    who = (
      f"• Account: <code>{_esc(account.get('account_id'))}</code> "
      f"({_esc(account.get('market'))}/{_esc(account.get('gateway'))})\n"
      if account is not None
      else ""
    )
    return (
      f"{emojis.LINK} <b>Invite link</b>\n"
      f"{who}\n"
      f"<tg-spoiler>{_esc(url)}</tg-spoiler>\n\n"
      "<i>Send this to the end user. Opening it starts the bot and links the "
      "account straight away — no UUID to type. It carries the link token, so "
      "share it privately; /admin_rotate revokes it.</i>"
    )

  ADMIN_HELP = (
    f"{emojis.GEAR} <b>Admin commands</b>\n"
    "/admin_accounts — Account list\n"
    "/admin_newaccount — Register a new account\n"
    "/admin_trades — Trades for an account\n"
    "/admin_flat — FLAT with strategy/market/gateway pickers (each has All) / one account\n"
    "/admin_rotate — Rotate token + unlink users\n"
    "/admin_worker_add — New worker: its name, then a key to copy\n"
    "/admin_worker_list — Workers: online, offline or never activated\n"
    "/admin_worker_strategies — Choose which strategies a worker is sent\n"
    "/admin_worker_revoke — Revoke a worker's key and disconnect it\n"
    "/admin_settings — Broker settings\n"
    "/admin_magicmap — Edit strategy magic map\n"
    "/admin_crypto_symbols — Set crypto allowed symbols\n"
    "/admin_crypto_leverage — Set crypto max leverage\n"
    "/admin_max_orders — Set the default max open positions\n"
    "/admin_public_chats — Public broadcast chats\n"
    "/admin_private_reply_notify — Toggle private broadcast reply notify\n"
    "/admin_public_reply_notify — Toggle public broadcast reply notify\n"
    "/admin_public_reply_ttl — Set how long a reply stays in the public chats\n"
    "/admin_closed_expiry — Toggle collapsing closed broadcast messages\n"
    "/admin_closed_ttl — Set how long a closed broadcast message keeps its body\n"
    "/admin_clean_signals — Collapse signal messages in the public chats\n"
    "/admin_signal — Find a signal's messages by its id, with a link to each\n"
    "/admin_linkaccount — Link a Telegram user to an account\n"
    "/admin_invite_url — One-tap invite link for an account"
  )

  @staticmethod
  def format_clean_overview(overview: dict[str, Any]) -> str:
    """What still shows in full on Telegram per scope, above the scope buttons."""
    scopes = overview.get("scopes") or {}
    lines = [
      f"{emojis.BROOM} <b>Collapse signal messages</b>",
      "",
      "Still showing in full in the public broadcast chats:",
    ]
    for scope in ("CLOSED", "ALL"):
      counts = scopes.get(scope) or {}
      lines.append(
        f"{scope}: <b>{counts.get('messages', 0)}</b> message(s) "
        f"of {counts.get('trades', 0)} trade(s)"
      )
    unconfirmed = (scopes.get("ALL") or {}).get("unconfirmed", 0)
    if unconfirmed:
      lines += [
        "",
        f"{unconfirmed} more may be posted without Telegram ever confirming them. "
        "Those can't be edited from here; deal with them by hand.",
      ]
    lines += ["", "Pick what to collapse."]
    return "\n".join(lines)

  @staticmethod
  def format_clean_confirm(
    scope: str, counts: dict[str, Any], trades_per_run: int = 0
  ) -> str:
    """The question asked before a clean run starts."""
    trades = {
      "ALL": "trade(s), running and closed",
      "CLOSED": "closed trade(s)",
    }[scope]
    in_scope = counts.get("trades", 0)
    capped = bool(trades_per_run and in_scope > trades_per_run)
    # The question names what this run collapses, not what is in Telegram: a
    # headline counting every message when only the oldest few hundred trades
    # go is a number nobody agreed to. The totals follow, under the cap.
    asked = (
      f"{emojis.WARNING} Cut the messages of the oldest "
      f"<b>{trades_per_run}</b> {trades} down to one line, in every public "
      "broadcast chat?"
      if capped
      else f"{emojis.WARNING} Cut <b>{counts.get('messages', 0)}</b> "
      f"message(s) of <b>{in_scope}</b> {trades} down to one line, in every "
      "public broadcast chat?"
    )
    lines = [
      asked,
      "",
      "Each one keeps only <code>[CLOSED]Signal: &lt;id&gt;</code>. This can't be "
      "undone, and nothing more will be posted about these trades. "
      "Charts are removed from Rich Messages. Older photo messages keep their "
      "pictures with a one-line caption. The replies under these messages are "
      "deleted too, unless they are over 48 hours old or "
      "/admin_public_reply_ttl is off. Private copies stay. "
      "This only edits messages, so no position is closed. New trades are "
      "broadcast as usual. Use /signal to read the trade history.",
    ]
    if capped:
      # Said before the tap, not after.
      lines += [
        "",
        f"<b>{in_scope}</b> {trades} with <b>{counts.get('messages', 0)}</b> "
        f"message(s) are in scope, so this run takes the oldest "
        f"<b>{trades_per_run}</b> and has to be run again for the rest.",
      ]
    if scope == "ALL":
      # The only scope that reaches a live trade, so it says what that costs.
      lines += [
        "",
        f"{emojis.WARNING} Trades that are still running are included: their "
        "messages stop updating, and their TP or close is never posted.",
      ]
    return "\n".join(lines)

  @staticmethod
  def format_broadcast_signal(
    trade: dict[str, Any], page: Page, tz_offset_hours: float
  ) -> list[str]:
    """Keep the private body in place when the chat listing changes pages."""
    lines = [
      f"{emojis.DETAIL} <b>Signal {_esc(trade.get('signal_uxid'))}</b>",
      f"{_signal_headline(trade)} · <code>{_esc(trade.get('strategy'))}</code>",
    ]
    if trade.get("cleaned_at"):
      lines.append(f"{emojis.BROOM} Cleaned by an operator.")
    parts = _signal_messages("\n".join(lines), trade.get("body"))
    listing = AdminMessages.format_signal_chats(trade, page, tz_offset_hours)
    combined = f"{parts[-1]}\n\n{listing}"
    if page.total <= page.limit and _text_units(combined) <= _TELEGRAM_TEXT_LIMIT:
      parts[-1] = combined
    else:
      parts.append(listing)
    return parts

  @staticmethod
  def format_signal_chats(
    trade: dict[str, Any], page: Page, tz_offset_hours: float
  ) -> str:
    if not page.total:
      return "Not broadcast to any chat."
    uxid = _esc(trade.get("signal_uxid"))
    lines = [f"<b>Messages</b> · <code>{uxid}</code> ({page.range_label})"]
    for index, chat in enumerate(page.items, page.offset + 1):
      state = str(chat.get("telegram_state"))
      label = _TELEGRAM_STATE_LABEL.get(state, state)
      entry = (
        f"{index}. {_esc(chat.get('audience'))} <code>{_esc(chat.get('chat_id'))}</code>"
        f" — {_esc(label)}"
      )
      if chat.get("audience") == "PUBLIC":
        status = _public_status(trade, chat, tz_offset_hours)
        if status:
          entry += f"\n  Status: {_esc(status)}"
      link = chat.get("link")
      if link:
        entry += f'\n  <a href="{_esc(link)}">{_esc(link)}</a>'
      lines.append(entry)
    return "\n".join(lines)

  @staticmethod
  def format_clean_run(run: dict[str, Any]) -> str:
    """How a clean run stands, or how it ended."""
    state = str(run.get("state"))
    header = {
      "RUNNING": f"{emojis.PENDING} <b>Collapsing signal messages…</b>",
      "FINISHED": f"{emojis.CHECK} <b>Signal messages collapsed</b>",
      "FAILED": f"{emojis.CROSS} <b>The clean stopped early</b>",
      "STOPPED": f"{emojis.WARNING} <b>The clean was interrupted</b>",
    }.get(state, f"{emojis.BROOM} <b>Clean: {_esc(state)}</b>")
    failed = run.get("failed", 0)
    lines = [
      header,
      f"Scope: <code>{_esc(run.get('scope'))}</code>",
      f"Trades: <b>{run.get('processed', 0)}/{run.get('trades', 0)}</b>",
      f"Collapsed: <b>{run.get('collapsed', 0)}</b> message(s)",
    ]
    if failed:
      lines.append(f"Failed: <b>{failed}</b> trade(s)")
    if run.get("capped"):
      lines.append(
        f"This run took the oldest <b>{run.get('trades', 0)}</b> trade(s) only."
      )
    if (
      state in ("FAILED", "STOPPED")
      or run.get("capped")
      or (state == "FINISHED" and failed)
    ):
      lines += ["", "Run /admin_clean_signals again for the rest."]
    return "\n".join(lines)

  @staticmethod
  def format_magic_map_prompt(current_value: Optional[str]) -> str:
    """Show the current strategy_magic_map JSON and ask for the new value."""
    body = _esc(current_value) if current_value else "—"
    return (
      f"{emojis.GEAR} <b>Strategy magic map</b>\n\n"
      f"Current value:\n<code>{body}</code>\n\n"
      "Send the new value as a JSON object mapping each strategy to its magic "
      "number, e.g.\n"
      '<code>{"MT5_GOLD_M5_V1": 20260409, "MT5_MULTI_M5_V1": 20260708}</code>'
    )

  @staticmethod
  def format_magic_map_updated(value: str) -> str:
    """Confirmation after the strategy_magic_map is changed."""
    return (
      f"{emojis.CHECK} <b>Strategy magic map updated</b>\n\n"
      f"<code>{_esc(value)}</code>\n\n"
      "<i>Sent to every worker with a key of its own. On the shared token, workers "
      "apply it on their next connect.</i>"
    )

  @staticmethod
  def format_magic_map_refused(reason: Optional[str], unsure: bool) -> str:
    """Why the strategy_magic_map was not changed, or may not have been."""
    text = f"{emojis.CROSS} Strategy magic map not updated: {_esc(reason or 'failed')}."
    if unsure:
      text += " It may have been stored: check with /admin_magicmap."
    return text

  @staticmethod
  def format_linked_account(account: dict[str, Any], telegram_user_id: int) -> str:
    """Confirmation after an admin binds a Telegram user to an account."""
    users = account.get("linked_user_ids") or []
    return (
      f"{emojis.CHECK} <b>Telegram user linked</b>\n"
      f"• Account: <code>{_esc(account.get('account_id'))}</code> "
      f"({_esc(account.get('market'))}/{_esc(account.get('gateway'))})\n"
      f"• Telegram user: <code>{_esc(telegram_user_id)}</code>\n"
      f"• Linked users now: {_esc(len(users))}"
    )
