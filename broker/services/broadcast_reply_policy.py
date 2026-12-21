"""
broker/services/broadcast_reply_policy.py — which chats may ask, and about what.

One function's worth of rules, kept apart from the consumer because it is the
authorisation boundary of the whole feature and should be readable on its own.

``BROADCAST_REPLY_CHAT_IDS_KEY`` is a comma-separated list whose entries take
one of two forms:

* ``-1001111111111`` — the chat a question is asked in is also the chat whose
  broadcast may be read. This is a supergroup the broker broadcasts into.
* ``-1002222222222=-1001111111111`` — the question arrives in the left chat and
  is answered about the right one. This is what a **channel** needs: people
  cannot post in a channel, so a reader's mention lands in its linked discussion
  group, which has an id of its own.

An entry may name a topic the way every other chat setting in this broker does
(``-1001111111111_924584``); the topic is not part of the identity, so it is
stripped before matching — a question asked in one topic of a group is a
question from that group.

Nothing here consults the chats the broker actually broadcasts to. Being
broadcast to is not permission to interrogate: a chat answers questions only
once an operator has put it in this list.
"""

from __future__ import annotations

from dataclasses import dataclass

from broker.constants import BROADCAST_REPLY_CHAT_IDS_KEY
from broker.interfaces import SettingRepository
from broker.logger import get_logger

log = get_logger(__name__)


@dataclass(frozen=True)
class ReplyScope:
  """A permitted pairing: ask here, read about there."""

  reply_chat_id: str
  broadcast_chat_id: str


def _strip_topic(entry: str) -> str:
  """``-1001111_924584`` → ``-1001111``; anything else unchanged.

  Only a *numeric* chat id is split, for the reason
  ``notification_service.parse_chat_targets`` gives: a channel username may
  itself contain underscores, and splitting one would invent a topic out of
  half a name.
  """
  head, _, tail = entry.partition("_")
  if tail.isdigit() and head.lstrip("-").isdigit():
    return head
  return entry


def parse_reply_chat_ids(raw: str | None) -> list[ReplyScope]:
  """The allow-list as pairings. Unparseable entries are dropped with a log line.

  A malformed entry is skipped rather than failing the whole list: one typo in a
  setting an operator edits by hand must not silently switch the feature off for
  every other chat.
  """
  scopes: list[ReplyScope] = []
  for entry in (raw or "").split(","):
    entry = entry.strip()
    if not entry:
      continue
    reply_part, sep, broadcast_part = entry.partition("=")
    reply_chat_id = _strip_topic(reply_part.strip())
    broadcast_chat_id = _strip_topic(broadcast_part.strip()) if sep else reply_chat_id
    if not reply_chat_id or not broadcast_chat_id:
      log.warning("Ignoring malformed broadcast-reply chat entry: %r", entry)
      continue
    scopes.append(ReplyScope(reply_chat_id, broadcast_chat_id))
  return scopes


class BroadcastReplyPolicy:
  """Resolves the chat a question was asked in to the broadcast it may read."""

  def __init__(self, setting_repository: SettingRepository) -> None:
    self._settings = setting_repository

  async def resolve(self, reply_chat_id: str) -> ReplyScope | None:
    """The scope for *reply_chat_id*, or None when that chat may not ask.

    Reads through ``get_strict`` so a database that cannot be reached raises
    rather than reading as "not allowed". The caller turns that into "try
    again", which is the honest answer; answering "you may not ask" would send a
    reader off to an operator over an outage.
    """
    raw = await self._settings.get_strict(BROADCAST_REPLY_CHAT_IDS_KEY)
    asked_in = _strip_topic(str(reply_chat_id).strip())
    for scope in parse_reply_chat_ids(raw):
      if scope.reply_chat_id == asked_in:
        return scope
    return None
