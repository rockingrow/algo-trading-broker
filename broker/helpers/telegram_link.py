"""Links back to a message the broker posted on Telegram.

A broadcast chat is stored as the operator typed it into the setting — a
channel id, a ``<chat id>_<topic id>`` pair for a forum topic, or an
``@username`` — and a message as the id Telegram answered the send with.
Together they make the ``t.me`` URL that opens that very message, which is
what an operator asking ``/admin_signal`` for a collapsed trade is given: the
public channel keeps one line, the link leads to the copy that still has the
whole trade.

Deriving the URL here rather than storing one keeps it right when a channel is
renamed, and costs nothing: Telegram's own shapes are a prefix away from the
ids the broker already holds.
"""

from __future__ import annotations

import re

#: ``-100`` is Bot API bookkeeping on a supergroup or channel id; the link
#: carries the bare internal id that follows it.
_CHANNEL_RE = re.compile(r"^-100(?P<internal>\d+)$")
#: ``<chat id>_<topic id>``: a topic inside a forum supergroup, the shape
#: ``parse_chat_targets`` understands and Telegram's own topic links use.
_TOPIC_RE = re.compile(r"^(?P<chat>-?\d+)_(?P<topic>\d+)$")
#: A public channel or group, addressed by its name.
_USERNAME_RE = re.compile(r"^@(?P<name>[A-Za-z0-9_]+)$")


def message_link(chat_id: str | None, message_id: str | int | None) -> str | None:
  """The ``t.me`` link opening this chat's message, or None when there is none.

  ``-1002173777783`` with message ``15`` gives
  ``https://t.me/c/2173777783/15``; the same chat written
  ``-1002173777783_924584`` is a topic in it and gives
  ``https://t.me/c/2173777783/924584/15`` — the topic segment is part of
  Telegram's own link, and a link without it opens the group's *General*
  topic instead. ``@signals`` gives ``https://t.me/signals/15``.

  Anything else answers None: a conversation between a user and the bot has no
  address Telegram will open from a link, and neither has an old-style group
  id, so there is nothing to offer for those.
  """
  if not chat_id or message_id in (None, ""):
    return None

  chat_id = str(chat_id).strip()
  message_id = str(message_id).strip()
  if not chat_id or not message_id:
    return None

  topic = _TOPIC_RE.match(chat_id)
  if topic:
    channel = _CHANNEL_RE.match(topic["chat"])
    if channel is None:
      return None
    return f"https://t.me/c/{channel['internal']}/{topic['topic']}/{message_id}"

  channel = _CHANNEL_RE.match(chat_id)
  if channel:
    return f"https://t.me/c/{channel['internal']}/{message_id}"

  username = _USERNAME_RE.match(chat_id)
  if username:
    return f"https://t.me/{username['name']}/{message_id}"

  return None
