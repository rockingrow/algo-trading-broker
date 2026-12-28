"""
broker/helpers/message_formatter.py — Builds the broadcast-channel Telegram
message bodies in one place: the signal-cycle broadcast, its update notice,
and the blocked-signal warning.

The signal bodies are cycle-shaped, not signal-shaped: a trade owns a single
message that is re-rendered from its stored event history each time a new
action arrives (see ``broker/services/broadcast_service.py``), so there is no
"format one signal" entry point any more.

The owner-facing side of the same trade is not here: it is a living message
with buttons rather than a body, so it lives in
``broker/helpers/trade_card.py`` next to the keyboard that drives it. Both
render numbers through :func:`format_number`.
"""

from __future__ import annotations

import html
import re
from datetime import datetime
from decimal import Decimal, InvalidOperation

from broker.constants import SIGNAL_BLOCKED
from broker.domain.broadcast_status import (
  CLOSING_ACTIONS,
  fold_status,
  is_reopen_event,
  merge_status,
)
from broker.domain.trade_status import worker_table_action, worker_table_status
from broker.helpers import emoji_constants as em
from broker.helpers.closed_body import BROADCAST_DIVIDER
from broker.helpers.signal_helper import action_to_emoji
from broker.helpers.timeframe_helper import format_timeframe
from broker.helpers.timezone_helper import format_notification_time
from broker.schemas.core import BroadcastStatusEnum, SignalActionEnum
from broker.schemas.webhook_schema import WebhookPayload


def format_number(value) -> str:
  """Render a number the way a human writes it.

  ``str()`` on a DB ``Numeric`` (a ``Decimal``) leaks the column's scale: a
  zero comes out as ``0E-8`` and 0.104 as ``0.10400000``. Normalising drops
  the trailing zeros, and the exponent guard turns the scientific forms
  Decimal falls back to for zero and for large integers back into plain
  digits. Plain ``int``/``float`` values (JSONB event payloads, webhook
  prices) go through the same path so ``2340.0`` renders as ``2340``.
  """
  if value is None:
    return "—"
  if isinstance(value, (int, float)) and not isinstance(value, bool):
    try:
      value = Decimal(str(value))
    except InvalidOperation:
      return str(value)
  if not isinstance(value, Decimal):
    return str(value)
  normalised = value.normalize()
  if normalised.as_tuple().exponent > 0:
    normalised = normalised.quantize(Decimal(1))
  return f"{normalised:f}"


# ── Broadcast cycle message ────────────────────────────────────────────────
#
# One Telegram message holds a whole signal cycle and is rewritten in place as
# the cycle progresses, so this renders the *entire* history from the stored
# events every time rather than formatting a single signal.

#: Result shown when a stop-out follows a partial take-profit: part of the trade
#: was banked, so a bare cross would read as a lost trade.
_STOPPED_AFTER_TP1 = "TP1 → SL"

_BROADCAST_DIVIDER = BROADCAST_DIVIDER
#: Any HTML tag, for counting what a reader sees.
_TAG = re.compile(r"<[^>]+>")
#: A dot followed by a letter: what Telegram's link detection reads as a domain
#: (``US30.cash``, ``GER40.cash``, ``XAUUSD.m``).
_DOMAIN_LIKE = re.compile(r"\.[A-Za-z]")

#: Actions that open a position, and are therefore the only ones whose SL/TP
#: levels are worth rendering.
_ENTRY_ACTIONS = frozenset({SignalActionEnum.LONG, SignalActionEnum.SHORT})


def _enum_value(value) -> str:
  """Bare string of an enum member, an enum's value, or a plain string."""
  return getattr(value, "value", str(value))


def _event_action(event: dict) -> SignalActionEnum | None:
  try:
    return SignalActionEnum(_enum_value(event.get("action")))
  except ValueError:
    return None


#: Suffix on the action line of a reopen event. That event repeats the entry
#: action and carries no price, so without it the line would read as a fresh
#: entry of the same trade.
REOPEN_LABEL = "reopened"


def _event_label(event: dict) -> str:
  """The action name shown for *event*, marked when it reopens the cycle."""
  label = _enum_value(event.get("action"))
  if is_reopen_event(event):
    return f"{label} {REOPEN_LABEL}"
  return label


def _event_time(value, timezone_offset: str | None) -> str:
  """Render an event's stored timestamp (ISO text in JSONB) for display."""
  if value is None:
    return ""
  if isinstance(value, datetime):
    return format_notification_time(value, timezone_offset)
  try:
    return format_notification_time(datetime.fromisoformat(str(value)), timezone_offset)
  except ValueError:
    return str(value)


def _broadcast_flags_line(event: dict) -> str:
  """Compact one-line rendering of the entry's optional position flags.

  Only flags the strategy actually sent are shown, so a minimal webhook stays
  minimal in the channel.
  """

  def _flag(value: bool) -> str:
    return em.FLAG_ON if value else em.FLAG_OFF

  parts: list[str] = []
  if event.get("tp1_percent") is not None:
    parts.append(f"TP1%: {format_number(event.get('tp1_percent'))}%")
  if event.get("move_sl_to_be") is not None:
    parts.append(f"SL→BE: {_flag(bool(event.get('move_sl_to_be')))}")
  if event.get("is_running") is not None:
    parts.append(f"Running: {_flag(bool(event.get('is_running')))}")
  if event.get("is_scale_position") is not None:
    scale = f"Scale: {_flag(bool(event.get('is_scale_position')))}"
    if event.get("scale_strategy"):
      scale += f" {event.get('scale_strategy')}"
    parts.append(scale)
  return " | ".join(parts)


def _format_entry_block(event: dict) -> str:
  lines = []
  if event.get("price") is not None:
    lines.append(f"Price: {format_number(event.get('price'))}")

  qty_risk = []
  if event.get("quantity") is not None:
    qty_risk.append(f"Quantity: {format_number(event.get('quantity'))}")
  if event.get("risk_percent") is not None:
    qty_risk.append(f"Risk: {format_number(event.get('risk_percent'))}%")
  if qty_risk:
    lines.append(" | ".join(qty_risk))

  levels = []
  for name, key in (("SL", "sl"), ("TP", "tp"), ("TP1", "tp1"), ("TP2", "tp2")):
    if event.get(key) is not None:
      levels.append(f"{name}: {format_number(event.get(key))}")
  if levels:
    lines.append(" | ".join(levels))

  return "\n".join(lines)


def _format_risk_levels(event: dict) -> str:
  """The entry at every risk level an account may pick, the default marked.

  Private chats only: a subscriber sees the book's default and nothing else.
  """
  stored = event.get("risk_levels")
  if not isinstance(stored, dict):
    return ""
  lines = []
  for name, level in sorted(stored.items()):
    if not isinstance(level, dict):
      continue
    risk = level.get("risk_percent")
    parts = [f"L{html.escape(str(name))} {format_number(risk)}%"]
    if risk == event.get("risk_percent"):
      parts[0] += " (default)"
    for label, key in (
      ("SL", "sl"),
      ("TP", "tp"),
      ("TP1", "tp1"),
      ("TP2", "tp2"),
      ("Qty", "quantity"),
    ):
      if level.get(key) is not None:
        parts.append(f"{label}: {format_number(level[key])}")
    lines.append(" | ".join(parts))
  if not lines:
    return ""
  return "\n".join(["Risk options:", _BROADCAST_DIVIDER, *lines, _BROADCAST_DIVIDER])


def _format_action_block(event: dict, *, timezone_offset: str | None) -> str:
  action = _event_action(event)
  label = _event_label(event)
  icon = action_to_emoji(action) if action is not None else em.DEFAULT_SIGNAL

  lines = [f"{icon} {label}"]

  qty_risk = []
  if event.get("price") is not None:
    qty_risk.append(f"Price: {format_number(event.get('price'))}")
  if event.get("quantity") is not None:
    qty_risk.append(f"Quantity: {format_number(event.get('quantity'))}")
  if event.get("risk_percent") is not None:
    qty_risk.append(f"Risk: {format_number(event.get('risk_percent'))}%")
  if qty_risk:
    lines.append(" | ".join(qty_risk))

  stamp = _event_time(event.get("timestamp"), timezone_offset)
  attempt = event.get("attempt")
  if stamp:
    time_line = stamp
    if attempt:
      time_line += f" {em.CYCLE_RETRY} attempt {attempt}"
    lines.append(time_line)

  return "\n".join(lines)


def worker_label(worker) -> str:
  """Short, public-safe name for a worker row: gateway + masked account id.

  The account id is masked to its last four characters on purpose — the public
  broadcast shows *that* a worker took the signal and where it stands, and the
  owner recognises their own line, without publishing anyone's full account
  number to a channel.
  """
  account_id = str(getattr(worker, "account_id", "") or "")
  if len(account_id) > 10:
    masked = f"{account_id[:4]}****{account_id[-4:]}"
  elif len(account_id) > 4:
    masked = f"****{account_id[-4:]}"
  else:
    masked = account_id or "?"

  gateway = getattr(worker, "gateway", None)
  if not gateway:
    market = getattr(worker, "market", None)
    gateway = _enum_value(market) if market is not None else ""
  return f"{gateway} {masked}".strip()


def _format_worker_table(workers) -> str:
  """Three-column ``worker | status | last action`` table of who executed the
  cycle.

  ``Status`` answers only whether the account is still in the trade
  (``OPENED`` / ``CLOSED``, plus ``REJECTED`` for a worker that never took
  it), and ``Last`` names the action that put it there — ``TP1`` / ``TP2`` /
  ``SL`` / ``R_SL`` / ``FLAT`` / ``MANUAL`` / ``TERMINATED``. Split in two
  because one column could not say both: five different ways of ending a trade
  used to collapse onto the one word the column had room for, so the table
  said a position was over without ever saying how.

  Columns line up because the whole broadcast body is sent inside a single
  ``<pre>`` box (see ``BroadcastNotifier``) — this does not open its own, since
  Telegram's HTML parser does not allow a ``<pre>`` nested inside another. The
  same table is re-rendered on every update, which is what makes the message
  readable as it fills in.
  """
  rows = [
    (
      worker_label(worker),
      worker_table_status(worker.latest_status),
      html.escape(worker_table_action(worker.latest_action)),
    )
    for worker in workers or []
  ]
  if not rows:
    return ""
  name_width = max(len("Name"), *(len(name) for name, _, _ in rows))
  status_width = max(len("Status"), *(len(status) for _, status, _ in rows))
  header = f"{'Name'.ljust(name_width)}  {'Status'.ljust(status_width)}  Last"
  # Right-padded then stripped: a row whose Last is blank must not trail
  # spaces inside the <pre> box.
  lines = "\n".join(
    f"{name.ljust(name_width)}  {status.ljust(status_width)}  {action}".rstrip()
    for name, status, action in rows
  )
  return f"Workers ({len(rows)})\n{header}\n{lines}"


def _recorded_entry(events: list[dict]) -> dict | None:
  """The event that opened the trade, or None when the cycle never saw one."""
  return next(
    (
      event
      for event in events
      if _event_action(event) in _ENTRY_ACTIONS and not is_reopen_event(event)
    ),
    None,
  )


def _closing_index(events: list[dict]) -> int | None:
  """Position of the event that closed the cycle: the last closing action.

  The last one rather than the first, because a late partial after a close does
  not rename it and a reopened cycle that closes again is closed by the second.
  """
  for index in range(len(events) - 1, -1, -1):
    if _event_action(events[index]) in CLOSING_ACTIONS:
      return index
  return None


def _outcome(events: list[dict], status: BroadcastStatusEnum) -> tuple[str, str]:
  """The glyph and the word a cycle in *status* is summed up by.

  Two glyphs open every headline, so a channel reads at a glance when scrolled:
  the first is the direction (the entry's square), the second is this one — how
  far the trade got. ``⏳`` still running, ``🎯`` a partial take-profit filled,
  then whatever closed it: ``✅`` a target, ``❌`` the stop, ``🛡️`` a stop that was
  already protected, ``⚖️`` a stop after a partial take-profit, ``🏳️`` a flat. The
  word is empty while the trade runs.
  """
  if status == BroadcastStatusEnum.RUNNING:
    return em.CYCLE_RUNNING, ""
  if status == BroadcastStatusEnum.TP1:
    return em.TP1, SignalActionEnum.TP1.value
  index = _closing_index(events)
  if index is None:
    # Closed by the row alone (no closing event survives to say how).
    return em.CYCLE_CLOSED, BroadcastStatusEnum.CLOSED.value
  action = _event_action(events[index])
  if action is SignalActionEnum.SL and any(
    _event_action(event) is SignalActionEnum.TP1 for event in events[:index]
  ):
    return em.PARTIAL_STOP, _STOPPED_AFTER_TP1
  return action_to_emoji(action), action.value


def _headline(
  record,
  events: list[dict],
  outcome_icon: str,
  result: str,
  *,
  plain_text: bool = False,
) -> str:
  """The first line of a broadcast body and of its reply notices::

      🟩✅ LONG XAGUSD · M15 · TP2

  Direction first, outcome second, then what the trade is. A cycle whose entry
  was never recorded has no direction to show, so it gets the generic glyph and
  no LONG/SHORT word rather than a guess.

  *plain_text* is a line that will be sent outside a ``<pre>`` box, where
  Telegram's link detection is on: a symbol that reads as a domain
  (``US30.cash``) would turn into a link, so it goes in ``<code>``, which
  detection skips. Inside a box nothing is detected and nothing is wrapped.
  """
  entry = _recorded_entry(events)
  action = _event_action(entry) if entry is not None else None
  direction = action_to_emoji(action) if action is not None else em.DEFAULT_SIGNAL
  words = [f"{direction}{outcome_icon}"]
  if action is not None:
    words.append(action.value)
  symbol = html.escape(str(record.symbol))
  if plain_text and _DOMAIN_LIKE.search(symbol):
    symbol = f"<code>{symbol}</code>"
  words.append(symbol)
  line = " ".join(words)
  if record.timeframe:
    line += f" · {html.escape(format_timeframe(record.timeframe))}"
  if result:
    line += f" · {result}"
  return line


def format_collapsed_body(record) -> str:
  """The one line a collapsed message is cut down to.

  A closed trade's message does not stay in the channel in full: once its time
  to live has passed — or an operator asks for it — the body is edited down to
  the single line that still identifies the trade::

      [CLOSED]Signal: 4330216F2E02A8B9

  Editing, not deleting, because Telegram only lets a bot delete a message for
  48 hours after it was posted and a closed trade's message is collapsed days
  later. An edit has no such deadline, so this works whatever the message's age
  — which is the whole reason the flow is an edit.

  This line replaces the entire Rich Message, chart included. It also fits
  the caption of a legacy photo, where Telegram keeps the picture.
  """
  if not record.signal_uxid:
    return f"[{BroadcastStatusEnum.CLOSED.value}]"
  return (
    f"[{BroadcastStatusEnum.CLOSED.value}]"
    f"Signal: {html.escape(str(record.signal_uxid))}"
  )


def _format_closed_body(record, events: list[dict], entry: dict) -> str:
  """The body of a closed cycle whose message is waiting to be collapsed.

  Once the trade is over the timeline, the settings and the worker table are
  history nobody acts on, so the message is cut to what identifies the trade
  and says how it ended::

      🟩✅ LONG XAGUSD · M15 · TP2
      Entry 42.407 | SL 41.488 | TP2 44.233
      Signal: 9F2C4B7E18A3D605

  The levels are the entry's own, and only those the producer sent, so a
  single-target trade (``TP``) and a two-target one (``TP1`` / ``TP2``) each
  show just their own. Private and public chats get the same body, and it is
  short enough for a photo caption as it is. It is sent as plain text, not
  boxed (see :func:`is_closed_body`): the copy button a box carries is no use
  on a finished trade.
  """
  outcome_icon, result = _outcome(events, BroadcastStatusEnum.CLOSED)
  level_keys = (
    ("Entry", "price"),
    ("SL", "sl"),
    ("TP", "tp"),
    ("TP1", "tp1"),
    ("TP2", "tp2"),
  )
  levels = " | ".join(
    f"{name} {html.escape(format_number(entry.get(key)))}"
    for name, key in level_keys
    if key == "price" or entry.get(key) is not None
  )

  lines = [
    _headline(record, events, outcome_icon, result, plain_text=True),
    levels,
  ]
  if record.signal_uxid:
    lines.append(f"Signal: {html.escape(str(record.signal_uxid))}")
  return "\n".join(lines)


def format_broadcast_message(
  record,
  *,
  workers=None,
  timezone_offset: str | None = None,
  include_raw: bool = False,
  include_meta: bool = False,
  include_flags: bool = True,
  include_workers: bool = True,
  include_risk_levels: bool = True,
  max_actions: int | None = None,
  compact_closed: bool = True,
) -> str:
  """The cycle's broadcast body, re-rendered whole from its stored events.

  A closed cycle with an ``expires_at`` renders as the compact closed body
  instead (:func:`_format_closed_body`), whatever the other options say — unless
  its entry was never recorded, in which case the compact body would be all
  dashes and the close's own price, the only one there is, would be lost.

  ``compact_closed=False`` turns that shortcut off and renders the position and
  action boxes however the trade ended. It is for showing a trade back to
  somebody who asked for it by its id (``/signal``): the channel's own copy is
  cut down on purpose, and what they are asking for is the detail it no longer
  carries.

  The entry's risk levels are part of the private body (``include_meta``) alone,
  and are left out when they would push it past Telegram's message limit.

  ``include_flags``, ``include_workers``, ``include_risk_levels`` and
  ``max_actions`` exist for :func:`format_broadcast_caption`, which sheds parts of
  the body to fit a photo caption; their defaults render the full body.
  """
  events = [event for event in (record.events or []) if isinstance(event, dict)]
  status = record.status
  try:
    status = BroadcastStatusEnum(_enum_value(status))
  except ValueError:
    status = BroadcastStatusEnum.RUNNING

  # Fold the status from the events too, the way the reply notices do, so the
  # body and the notice posted under it cannot disagree: a cycle recorded
  # before the TP1 status existed still carries RUNNING on the row while its
  # events already say a partial take-profit filled. Merged rather than
  # replaced, so a row the events alone would not close stays closed.
  if events:
    status = merge_status(status, _status_through(events, len(events) - 1, status))

  if (
    compact_closed
    and status == BroadcastStatusEnum.CLOSED
    and getattr(record, "expires_at", None) is not None
  ):
    entry = _recorded_entry(events)
    if entry is not None:
      return _format_closed_body(record, events, entry)

  entry_event = events[0] if events else {}

  # Box 1: Position
  outcome_icon, result = _outcome(events, status)
  position_lines = [
    _headline(record, events, outcome_icon, result),
    _BROADCAST_DIVIDER,
  ]
  if entry_event:
    entry_block = _format_entry_block(entry_event)
    if entry_block:
      position_lines.append(entry_block)
  position_lines.append(_BROADCAST_DIVIDER)
  # The uxid is the only handle a reader has on a cycle: it is what they quote
  # when they ask about a position, and what matches the message to the
  # engine's own private notification. The private body carries it in the
  # "Signal info" box below, which the public channel never gets, so the
  # public body carries it here instead — never both.
  if not include_meta and record.signal_uxid:
    position_lines.append(f"Signal: {record.signal_uxid}")
    position_lines.append(_BROADCAST_DIVIDER)
  position_box = "\n".join(position_lines)

  # Risk options (Private)
  risk_box = ""
  if include_meta and include_risk_levels:
    risk_levels = _format_risk_levels(entry_event)
    if risk_levels:
      risk_box = "\n</pre>\n<pre>" + risk_levels

  # Box 2: Actions
  action_events = events[1:]
  actions_box = ""
  if action_events:
    actions_lines = ["Actions:", _BROADCAST_DIVIDER]
    if max_actions is not None and len(action_events) > max_actions:
      # Newest win: the latest action is what a reader of the card needs.
      hidden = len(action_events) - max_actions
      action_events = action_events[hidden:]
      actions_lines.append(f"… {hidden} earlier action(s) not shown")
    action_blocks = []
    for event in action_events:
      action_blocks.append(_format_action_block(event, timezone_offset=timezone_offset))
    if action_blocks:
      actions_lines.append("\n\n".join(action_blocks))
    actions_lines.append(_BROADCAST_DIVIDER)
    actions_box = "\n</pre>\n<pre>" + "\n".join(actions_lines)

  # Box 3: Settings (Private)
  settings_box = ""
  if include_meta:
    settings_lines = ["Signal info:", _BROADCAST_DIVIDER]
    settings_lines.append(f"Strategy: {record.strategy}")
    settings_lines.append(f"Signal: {record.signal_uxid}")
    settings_lines.append(_BROADCAST_DIVIDER)

    flags = _broadcast_flags_line(entry_event) if entry_event and include_flags else ""
    if flags:
      settings_lines.append(f"{em.BAR_CHART}Settings:")
      settings_lines.append(_BROADCAST_DIVIDER)
      settings_lines.append(flags)
      settings_lines.append(_BROADCAST_DIVIDER)

    if include_raw and events:
      raw = _format_raw_dicts(events[-1].get("indicators"), events[-1].get("inputs"))
      if raw:
        settings_lines.append(raw.lstrip("\n"))
        settings_lines.append(_BROADCAST_DIVIDER)

    settings_box = "\n</pre>\n<pre>" + "\n".join(settings_lines)

  # Box 4: Workers (Private)
  workers_box = ""
  if include_meta and include_workers:
    executions = _format_worker_table(workers)
    if executions:
      workers_box = "\n</pre>\n<pre>" + executions

  rest = f"{actions_box}{settings_box}{workers_box}"
  body = f"{position_box}{risk_box}{rest}"
  if risk_box and visible_length(body) > TELEGRAM_MESSAGE_LIMIT:
    return f"{position_box}{rest}"
  return body


#: Telegram's limit on a text message, in characters after entity parsing.
TELEGRAM_MESSAGE_LIMIT = 4096
#: Telegram's limit on a photo caption, in characters after entity parsing.
TELEGRAM_CAPTION_LIMIT = 1024
#: The smallest caption budget honoured: room for the position box, which is
#: never shed. A lower ``CHART_CAPTION_LIMIT`` is raised to this.
CAPTION_LIMIT_FLOOR = 300


def visible_length(body: str) -> int:
  """How long Telegram counts *body*: tags stripped, entities unescaped.

  Counted in UTF-16 code units, the unit Telegram measures text in, so an
  emoji outside the BMP counts twice — erring on the side of fitting.
  """
  visible = html.unescape(_TAG.sub("", body))
  return len(visible.encode("utf-16-le")) // 2


def format_broadcast_caption(
  record,
  *,
  workers=None,
  timezone_offset: str | None = None,
  include_raw: bool = False,
  include_meta: bool = False,
  limit: int = TELEGRAM_CAPTION_LIMIT,
) -> str:
  """The broadcast body cut down to fit a photo caption.

  Legacy Telegram photos have a 1024-character caption budget. New chart
  broadcasts carry their full body in rich blocks. Parts are shed in order
  of how little a channel reader loses: the raw dump, the risk options, the
  worker table, the settings line, then the oldest actions (the newest stay). Each step drops
  whole ``<pre>`` boxes or whole blocks, so the HTML stays valid.
  """
  # Floored at what the position box alone needs, so the last resort fits.
  limit = max(CAPTION_LIMIT_FLOOR, min(limit, TELEGRAM_CAPTION_LIMIT))
  events = [event for event in (record.events or []) if isinstance(event, dict)]
  action_count = max(len(events) - 1, 0)

  shed = dict(
    include_raw=False,
    include_risk_levels=False,
    include_workers=False,
    include_flags=False,
  )
  attempts: list[dict] = [
    dict(include_raw=include_raw, include_meta=include_meta),
    dict(include_raw=False, include_meta=include_meta),
    dict(include_raw=False, include_meta=include_meta, include_risk_levels=False),
    dict(
      include_raw=False,
      include_meta=include_meta,
      include_risk_levels=False,
      include_workers=False,
    ),
    dict(shed, include_meta=include_meta),
  ]
  for kept in range(action_count - 1, -1, -1):
    attempts.append(dict(shed, include_meta=include_meta, max_actions=kept))
  # Last resort: the position box alone, with a count of what is not shown.
  attempts.append(dict(shed, include_meta=False, max_actions=0))

  body = ""
  for options in attempts:
    body = format_broadcast_message(
      record, workers=workers, timezone_offset=timezone_offset, **options
    )
    if visible_length(body) <= limit:
      return body
  return body


def _status_through(events, index: int, fallback: BroadcastStatusEnum):
  """The cycle's status as of ``events[index]``.

  Folded from the events themselves rather than read off the row, because a
  notice is written *for one event*: when two events are delivered together
  (the dispatcher coalesces everything pending on a cycle), the row's status is
  already the final one and would mark an intermediate TP1 as CLOSED.
  """
  return fold_status(events[: index + 1]) or fallback


def format_broadcast_update_notice(record, event_index: int) -> str | None:
  """The two-line reply posted under a cycle's message when it changes.

  The message itself is *edited* in place, so anyone who read it earlier never
  learns that the trade moved on — Telegram shows no notification for an edit.
  A reply does notify, and being a reply it points straight back at the full
  body, so it stays deliberately minimal: the same headline as the body, as of
  that point, ending with the action that produced it. It is the line a phone
  shows as the notification, so it carries the symbol and the direction too::

      🟩🎯 LONG XAGUSD · M15 · TP1
      🟩✅ LONG XAGUSD · M15 · TP2
      🟥⚖️ SHORT EURUSD · M5 · TP1 → SL

  ``None`` when *event_index* names no event, so a caller can walk a range
  without first checking how many events the cycle holds.
  """
  events = [event for event in (record.events or []) if isinstance(event, dict)]
  if event_index < 0 or event_index >= len(events):
    return None

  row_status = record.status
  try:
    row_status = BroadcastStatusEnum(_enum_value(row_status))
  except ValueError:
    row_status = BroadcastStatusEnum.RUNNING

  status = _status_through(events, event_index, row_status)
  outcome_icon, result = _outcome(events[: event_index + 1], status)

  event = events[event_index]
  if event is _recorded_entry(events):
    # The entry is what the headline already says.
    label = ""
  elif result == _STOPPED_AFTER_TP1 and _event_action(event) is SignalActionEnum.SL:
    label = result
  else:
    label = _event_label(event)
  return _headline(
    record,
    events,
    outcome_icon,
    label,
    plain_text=status == BroadcastStatusEnum.CLOSED,
  )


def _format_raw_dicts(indicators, inputs) -> str:
  """Indicators / inputs blocks for a broadcast, from plain dicts."""
  parts: list[str] = []
  for title, data in (("Indicators", indicators), ("Inputs", inputs)):
    if not isinstance(data, dict):
      continue
    values = {k: v for k, v in data.items() if v is not None}
    if values:
      lines = "\n".join(f"  {k}: {v}" for k, v in values.items())
      parts.append(f"{title}:\n{lines}")
  return ("\n" + "\n".join(parts)) if parts else ""


def format_blocked_message(payload: WebhookPayload) -> str:
  """Telegram body sent when signal processing is disabled."""
  return (
    f"{em.BLOCKED} <b>Broker signal blocked</b>\n"
    f"Symbol: <b>{payload.symbol}</b>\n"
    f"Reason: Signal processing is temporarily disabled "
    f"(<code>{SIGNAL_BLOCKED}</code> != 1)"
  )


def format_rejected_signal_message(payload: WebhookPayload, *, reason: str) -> str:
  """Operator-channel line for a signal the broker refused to forward.

  *reason* is a sentence fragment completing "Rejected because ...", written by
  the gate that refused it, so one renderer covers every refusal.

  This is the fast notice, not the record: the refusal is also persisted as a
  ``REJECTED`` row. It goes to the broker-log chats because a producer that
  published straight onto ``SIGNALS.<strategy>`` gets no answer from the broker
  and has no other way to learn its signal was refused.
  """
  position = payload.position
  return (
    f"{em.BLOCKED} <b>Broker signal rejected</b>\n"
    f"Strategy: <code>{payload.strategy}</code>\n"
    f"Symbol: <b>{payload.symbol}</b> ({format_timeframe(payload.timeframe)})\n"
    f"Action: <b>{_enum_value(position.action)}</b>\n"
    f"Cycle: <code>{payload.signal_uxid}</code>\n"
    f"Reason: {reason}\n"
    f"Nothing reached a worker; the signal is stored as <code>REJECTED</code>."
  )


def format_abandoned_entry_message(payload: WebhookPayload, *, reason: str) -> str:
  """Operator-channel line for an entry the broker stopped trying to send.

  Unlike a rejection, an earlier attempt was made and its outcome is unknown: a
  publish that timed out may still have arrived. The message says so instead of
  promising that no worker has the entry.
  """
  position = payload.position
  return (
    f"{em.BLOCKED} <b>Broker entry not sent again</b>\n"
    f"Strategy: <code>{payload.strategy}</code>\n"
    f"Symbol: <b>{payload.symbol}</b> ({format_timeframe(payload.timeframe)})\n"
    f"Action: <b>{_enum_value(position.action)}</b>\n"
    f"Cycle: <code>{payload.signal_uxid}</code>\n"
    f"Reason: {reason}\n"
    f"An earlier attempt was not confirmed, so check the workers; the signal is "
    f"stored as <code>FAILED</code>."
  )


def format_demo_signal_message(payload: WebhookPayload) -> str:
  """Operator-channel line for a drill that arrived on the demo subject.

  Goes to the broker-log chats, not to the signal subscribers: the broadcast
  card a drill produces is rendered by the ordinary renderer and is meant to
  look like a real signal, so this is the one place that says it was not one.
  """
  position = payload.position
  return (
    f"{em.DEMO_SIGNAL} <b>Demo signal received</b>\n"
    f"Strategy: <code>{payload.strategy}</code>\n"
    f"Symbol: <b>{payload.symbol}</b> ({format_timeframe(payload.timeframe)})\n"
    f"Action: <b>{_enum_value(position.action)}</b>\n"
    f"Cycle: <code>{payload.signal_uxid}</code>\n"
    f"Not forwarded to any worker — the broadcast card beside it is a drill."
  )
