"""
app/utils/signal_id.py — Reading a signal id out of what a user sends.

``/signal`` and ``/admin_signal`` are typed by hand, and what the sender has in
front of them is a Telegram message: either the ``Signal: <id>`` line of a
broadcast or the single ``[CLOSED]Signal: <id>`` line a collapsed one was cut
down to. Both are copied whole more often than not, so the id is lifted out of
whatever arrives rather than demanded on its own.
"""

from __future__ import annotations

import re

#: What the broker generates: exactly 16 hex characters
#: (``broker/helpers/uxid_helper.py``). Matched case-insensitively and upper-
#: cased, because a stored id is always upper hex and a hand-typed one is not.
_UXID_RE = re.compile(r"\b([0-9a-fA-F]{16})\b")


def parse_signal_id(text: str | None) -> str | None:
  """The signal id in *text*, upper-cased, or None when there is none.

  ``"4330216F2E02A8B9"``, ``"[CLOSED]Signal: 4330216f2e02a8b9"`` and a whole
  pasted broadcast all give the same id. A longer hex run is not one: an id is
  exactly sixteen characters, and a prefix of something else would send the
  lookup to a trade nobody asked about.
  """
  if not text:
    return None
  match = _UXID_RE.search(text.strip())
  return match.group(1).upper() if match else None
