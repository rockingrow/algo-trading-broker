"""
broker/domain/broadcast_reply.py — Rules of the reader-lookup allowance.

Pure, no I/O: what the gate decided (:class:`ReplyQuota`) and how long a given
strike count is muted for. Kept out of the repository so the rules can be
read and tested on their own, and so the protocol in ``broker/interfaces/`` can
name the result type without importing a repository.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from broker.constants import BROADCAST_REPLY_MUTE_SECONDS

#: What each level is called when the asker is told about it.
_LEVEL_LABELS = {1: "a few minutes", 2: "an hour", 3: "a day"}


@dataclass(frozen=True)
class ReplyQuota:
  """What the gate decided about one question.

  ``allowed`` is the only field a caller must act on. The rest is what the
  asker is told, and only when ``notify`` is set — a mute says so once, because
  answering every further mention with "you are muted" would hand whoever is
  spamming the very thing they are after: a bot that keeps posting.
  """

  allowed: bool
  #: 0 when not muted; 1, 2 or 3 for minutes, hours, a day.
  level: int = 0
  muted_until: datetime | None = None
  #: Whether this is the first refusal under the current mute.
  notify: bool = False
  #: True when the allowance was spent by this very question, so the asker is
  #: warned on the one that tipped it over rather than only on the next.
  just_muted: bool = False

  @property
  def level_label(self) -> str:
    return _LEVEL_LABELS.get(self.level, "")


def mute_seconds(strikes: int) -> int:
  """The mute a given strike count earns, the last level repeating.

  Three levels and no more: the first is almost always a double-tap or somebody
  finding out what the commands do, and past the third there is nothing longer
  worth escalating to — a reader who keeps at it through a day is a matter for
  the group's own moderation, not for a longer timer.
  """
  index = min(max(strikes, 1), len(BROADCAST_REPLY_MUTE_SECONDS)) - 1
  return BROADCAST_REPLY_MUTE_SECONDS[index]
