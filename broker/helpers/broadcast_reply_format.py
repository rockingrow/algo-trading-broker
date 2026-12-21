"""
broker/helpers/broadcast_reply_format.py — what a reader's lookup answers with.

Two renderers, one per question a reader may ask by mentioning the bot under a
broadcast:

* :func:`format_signal_list` — the trades this chat was sent, as a table.
* the trade itself is **not** rendered here: it is
  ``format_broadcast_message`` with the PUBLIC audience, exactly the body the
  channel was given, so a reader reading a trade back sees what the channel
  showed rather than a second rendering that could drift from it.

**The table's "view" column is a row number, not a link.** Telegram renders no
anchor inside a ``<pre>`` block, so a clickable cell is not available at any
price. The number pairs the row with a button under the table, which is better
than a link would have been anyway: a button answers in the channel, where the
question was asked, while a ``t.me`` deep link would have moved the reader into
a private chat with the bot.

Every cell is escaped and single-width, for the reason
``bot/app/utils/table.py`` gives: the columns are padded to a common width, and
one double-width glyph skews every row under it. The table is wide and is meant
to be — Telegram scrolls a ``<pre>`` box sideways, which reads better than a
ragged wrap.
"""

from __future__ import annotations

import html

from broker.db.models import BroadcastMessage
from broker.helpers.message_formatter import format_number, recorded_entry
from broker.schemas.core import BroadcastStatusEnum

#: Column headers, in order. ``#`` is the view column: the row's button.
_HEADERS = ("#", "SIGNAL ID", "SYMBOL", "TF", "ENTRY (TP|TP1|TP2|SL)", "LAST")


def _levels(entry: dict | None) -> str:
  """``2650.5 (2680|2660|2670|2640)`` — the entry and what it was aiming at.

  A level the producer left out is a dash rather than a blank, so the four
  slots stay in the same order however many of them a strategy actually sets:
  a reader comparing two rows must not have to count separators.
  """
  if not entry:
    return "—"
  price = format_number(entry.get("price"))
  parts = [format_number(entry.get(key)) or "—" for key in ("tp", "tp1", "tp2", "sl")]
  if not any(part != "—" for part in parts):
    return price or "—"
  return f"{price or '—'} ({'|'.join(parts)})"


def _last(record: BroadcastMessage) -> str:
  """The action that last happened to the cycle, or ``RUNNING`` while it waits.

  ``latest_action`` on a cycle that is still open is the entry itself, which
  tells a reader scanning the list nothing they cannot see in the entry column;
  what they want to know is whether anything has happened yet.
  """
  status = getattr(record.status, "value", record.status)
  action = getattr(record.latest_action, "value", record.latest_action)
  if status == BroadcastStatusEnum.RUNNING.value:
    actions = [part for part in (record.actions or "").split(",") if part]
    return str(action) if len(actions) > 1 else "RUNNING"
  return str(action)


def format_signal_list(
  records: list[BroadcastMessage],
  *,
  total: int,
  offset: int,
  symbol: str | None = None,
) -> str:
  """One page of the chat's trades, as a ``<pre>`` table with a heading.

  The heading says what is being shown and which slice of it, because the
  buttons under the table are numbered per page: "3" means the third row of
  *this* page, and a reader who has turned a page needs the range to make sense
  of that.
  """
  scope = f" · {html.escape(symbol)}" if symbol else ""
  if not records:
    nothing = (
      f"No broadcast trades for <b>{html.escape(symbol)}</b> in this channel."
      if symbol
      else "No broadcast trades in this channel yet."
    )
    return nothing

  rows = [
    (
      str(offset + index + 1),
      record.signal_uxid,
      record.symbol,
      record.timeframe or "—",
      _levels(recorded_entry(list(record.events or []))),
      _last(record),
    )
    for index, record in enumerate(records)
  ]

  widths = [
    max(len(_HEADERS[column]), *(len(row[column]) for row in rows))
    for column in range(len(_HEADERS))
  ]

  def _line(cells: tuple[str, ...]) -> str:
    # Padded on the visible text and escaped afterwards, so an escape sequence
    # never counts towards a column's width. Trailing spaces are stripped: a
    # blank last cell must not pad the row out inside the box.
    padded = "  ".join(cell.ljust(widths[column]) for column, cell in enumerate(cells))
    return html.escape(padded.rstrip())

  shown = f"{offset + 1}–{offset + len(records)} / {total}"
  header = _line(_HEADERS)
  body = "\n".join(_line(row) for row in rows)
  return (
    f"📡 <b>Broadcast signals</b>{scope} · {shown}\n"
    f"<pre>{header}\n{body}</pre>\n"
    "Tap a number below to open that trade."
  )


def format_signal_list_keyboard(
  records: list[BroadcastMessage],
  *,
  total: int,
  offset: int,
  limit: int,
  symbol: str | None = None,
) -> dict | None:
  """The view buttons for *records*, plus Prev/Next when there is more.

  Callback data is ``bqv:<uxid>`` for a row and ``bqp:<offset>[:symbol]`` for a
  page turn — short on purpose, since Telegram caps callback data at 64 bytes
  and a uxid already costs 16 of them.
  """
  if not records:
    return None
  view_row = [
    {
      "text": f"🔍 {offset + index + 1}",
      "callback_data": f"bqv:{record.signal_uxid}",
    }
    for index, record in enumerate(records)
  ]
  # Four to a row: Telegram shrinks a button's label to fit, and past four the
  # numbers stop being comfortably tappable on a phone.
  rows = [view_row[start : start + 4] for start in range(0, len(view_row), 4)]

  nav: list[dict] = []
  suffix = f":{symbol}" if symbol else ""
  if offset > 0:
    nav.append(
      {"text": "◀️ Prev", "callback_data": f"bqp:{max(0, offset - limit)}{suffix}"}
    )
  if offset + len(records) < total:
    nav.append({"text": "Next ▶️", "callback_data": f"bqp:{offset + limit}{suffix}"})
  if nav:
    rows.append(nav)
  return {"inline_keyboard": rows}
