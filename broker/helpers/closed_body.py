"""
broker/helpers/closed_body.py — Tells a closed trade's short bodies from the rest.

Kept apart from ``message_formatter`` on purpose: the notifier has to ask, and
``message_formatter`` reaches the notifier through the logger (a module logger
attaches the Telegram handler on creation), so importing the formatter from
the notifier is a cycle. This module needs nothing but the glyph table.

The prefixes mirror what ``message_formatter._headline`` writes — direction
glyph, then outcome glyph — so a change to the headline's glyph order has to
change this too. ``tests/test_message_formatter.py`` renders every closing
action and asks, which is what keeps the two together.
"""

from __future__ import annotations

from broker.helpers import emoji_constants as em
from broker.schemas.core import BroadcastStatusEnum

#: The rule between the sections of a full broadcast body. A short closed body
#: has none, which is how the two are told apart (see :func:`is_short_closed_body`).
BROADCAST_DIVIDER = "-----------"

#: Every direction glyph followed by every outcome that ends a trade.
_CLOSED_HEADLINE_PREFIXES = tuple(
  direction + outcome
  for direction in (em.LONG, em.SHORT, em.DEFAULT_SIGNAL)
  for outcome in (em.TP, em.SL, em.R_SL, em.PARTIAL_STOP, em.FLAT, em.CYCLE_CLOSED)
)

#: The line a collapsed message is cut down to opens with this bracket.
_COLLAPSED_PREFIX = f"[{BroadcastStatusEnum.CLOSED.value}]"


def is_closed_body(text: str) -> bool:
  """Whether *text* is one of a closed trade's short bodies.

  The compact closed body, a reply notice that closes the trade and the
  collapsed line all open this way, and so does a closed cycle's full body.
  """
  return text.lstrip().startswith((*_CLOSED_HEADLINE_PREFIXES, _COLLAPSED_PREFIX))


def is_short_closed_body(text: str) -> bool:
  """Whether *text* is a closed trade's short body — one the notifier sends bare.

  A closed cycle's full body opens the same way but carries the position box's
  divider (and, with history, further ``<pre>`` boxes), and it keeps its box:
  its columns need the monospace. Checking for the divider rather than for a
  ``<pre>`` is what keeps a closed body with no Actions box — a cycle closed by
  its row alone — boxed too.
  """
  return is_closed_body(text) and BROADCAST_DIVIDER not in text and "<pre>" not in text
