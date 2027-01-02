"""
broker/helpers/trade_csv.py — an account's trades as a CSV file for a
spreadsheet.

**Text is made harmless.** ``comment``, ``strategy`` and the like are written by
a worker or an alert, and a spreadsheet runs a cell that starts with ``=``,
``+``, ``-`` or ``@`` as a formula. Such text gets a ``'`` in front, which makes
it plain text, and every text cell is quoted. Numbers are written by this module
and stay numbers, a negative one included.

**UTF-8 with a byte order mark.** Without the mark Excel reads the file in the
computer's own code page and garbles every accented letter.

**Numbers have a decimal point.** A CSV file cannot say so, and a spreadsheet set to
decimal commas takes the point for a thousands separator: Excel then reads
``156.123`` as 156123. More or fewer decimals do not help, so the bot warns below the
file.
"""

from __future__ import annotations

import csv
import io
import re
from collections.abc import Callable, Iterable
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any

from broker.db.models import Account, Trade

_FORMULA_STARTS = ("=", "+", "-", "@")
# A spreadsheet set to decimal commas splits the row at ";" and no longer sees the
# quotes around a text, so what follows a ";" or a line break starts its own cell.
_FORMULA_IN_NEW_CELL = re.compile(r"([;\r\n]\s*\"?\s*)(?=[=+\-@])")
_TIME_FORMAT = "%Y-%m-%d %H:%M:%S"


def _text(value: Any) -> str:
  if value is None:
    return ""
  text = str(value.value if isinstance(value, Enum) else value)
  # Some programs drop leading blanks first, so what follows them counts as well.
  if text[:1] in ("\t", "\r", "\n") or text.lstrip().startswith(_FORMULA_STARTS):
    text = f"'{text}"
  return _FORMULA_IN_NEW_CELL.sub(r"\1'", text)


def _number(value: Any) -> Decimal | str:
  """Plain notation without trailing zeros: ``0.00001``, never ``1E-5``.

  A ``Decimal``, because the writer quotes everything that is not a number.
  """
  return "" if value is None else _Plain(Decimal(str(value)))


class _Plain(Decimal):
  def __str__(self) -> str:
    text = format(self, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def _time(value: datetime | None) -> str:
  if value is None:
    return ""
  if value.tzinfo is not None:
    value = value.astimezone(timezone.utc)
  return value.strftime(_TIME_FORMAT)


def _flag(value: bool | None) -> str:
  return "" if value is None else str(value).lower()


# (column, attribute of Trade, how it is written). The fields of
# ``GET …/trades``, ordered for reading.
_COLUMNS: tuple[tuple[str, str, Callable[[Any], Any]], ...] = (
  ("created_at_utc", "createdAt", _time),
  ("updated_at_utc", "updatedAt", _time),
  ("account_id", "account_id", _text),
  ("market", "market", _text),
  ("gateway", "gateway", _text),
  ("symbol", "symbol", _text),
  ("action", "action", _text),
  ("status", "status", _text),
  ("last_action", "last_action", _text),
  ("exit_reason", "exit_reason", _text),
  ("is_running", "is_running", _flag),
  ("price", "price", _number),
  ("quantity", "quantity", _number),
  ("sl", "sl", _number),
  ("tp", "tp", _number),
  ("tp1", "tp1", _number),
  ("tp2", "tp2", _number),
  ("risk_percent", "risk_percent", _number),
  ("account_balance_init", "account_balance_init", _number),
  ("account_balance", "account_balance", _number),
  ("realized_pnl", "realized_pnl", _number),
  ("account_leverage", "account_leverage", _number),
  ("strategy", "strategy", _text),
  ("strategy_code", "strategy_code", _text),
  ("ref_id", "ref_id", _text),
  ("gateway_return_code", "gateway_return_code", _number),
  ("comment", "comment", _text),
  ("reject_reason", "reject_reason", _text),
  ("id", "id", _text),
)


def render_trades_csv(trades: Iterable[Trade]) -> bytes:
  """One header row and one row per trade, in the order given."""
  buffer = io.StringIO(newline="")
  writer = csv.writer(buffer, quoting=csv.QUOTE_NONNUMERIC)
  writer.writerow([name for name, _, _ in _COLUMNS])
  for trade in trades:
    writer.writerow([write(getattr(trade, field)) for _, field, write in _COLUMNS])
  return buffer.getvalue().encode("utf-8-sig")


def export_filename(account: Account) -> str:
  """``trades_FOREX_MT5_12345678.csv``, safe to put in an HTTP header."""
  market = getattr(account.market, "value", account.market)
  parts = ("trades", market, account.gateway, account.account_id)
  name = "_".join(str(part) for part in parts if part)
  return f"{re.sub(r'[^A-Za-z0-9_-]', '-', name)}.csv"
