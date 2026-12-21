"""
app/utils/burst.py — the in-process half of the anti-spam gate.

The durable half lives in the broker: strikes and an escalating mute, in a table
that outlives a redeploy. This is the cheap half in front of it — a sliding
count per (chat, user) that refuses an obvious flood **without a round trip**,
so a chat full of mentions costs the broker nothing at all.

Both halves are needed and neither replaces the other. A counter that only lived
here would be cleared by the next release; one that only lived in the broker
would be a write per mention, which is a heavier load than the lookups it exists
to prevent.

Silent on purpose: going over this says nothing in the chat. The broker's gate
is what warns and mutes, and a flood is exactly the situation where posting
"slow down" per message is the wrong answer.
"""

from __future__ import annotations

import time
from collections import deque


class BurstLimiter:
  """A sliding window of recent questions per (chat, user)."""

  def __init__(self, *, allowance: int, window_seconds: float) -> None:
    self._allowance = allowance
    self._window = window_seconds
    self._seen: dict[tuple[str, int], deque[float]] = {}

  def allow(self, chat_id: str | int, user_id: int) -> bool:
    """True when this question is inside the window's allowance.

    Monotonic rather than wall clock: a clock stepped backwards by NTP must not
    hand out a fresh allowance, and stepped forwards must not mute anybody.
    """
    now = time.monotonic()
    key = (str(chat_id), user_id)
    recent = self._seen.setdefault(key, deque())
    while recent and now - recent[0] > self._window:
      recent.popleft()
    if not recent:
      # Nothing left in the window: drop the key so a busy channel's dictionary
      # does not grow one entry per reader who ever asked anything.
      self._seen.pop(key, None)
      recent = self._seen.setdefault(key, deque())
    if len(recent) >= self._allowance:
      return False
    recent.append(now)
    return True
