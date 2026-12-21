"""Which chats may read the broadcast back, and about which broadcast.

The allow-list is the whole authorisation of the reader lookups, so these pin
the parsing rather than any rendering: an entry that reads as the wrong pairing
answers one channel's questions about another's trades.
"""

from __future__ import annotations

import pytest

from broker.services.broadcast_reply_policy import (
  BroadcastReplyPolicy,
  ReplyScope,
  parse_reply_chat_ids,
)


class FakeSettings:
  def __init__(self, value: str | None = None, *, raises: bool = False):
    self.value = value
    self.raises = raises

  async def get_strict(self, key: str) -> str | None:
    if self.raises:
      raise RuntimeError("database down")
    return self.value


def test_a_bare_id_asks_about_its_own_broadcast():
  assert parse_reply_chat_ids("-1001111") == [ReplyScope("-1001111", "-1001111")]


def test_a_mapped_entry_asks_about_another_chat():
  # What a channel needs: the question lands in the discussion group, the
  # answer is about the channel.
  assert parse_reply_chat_ids("-1002222=-1001111") == [
    ReplyScope("-1002222", "-1001111")
  ]


def test_a_topic_suffix_is_not_part_of_the_identity():
  # A question asked in one topic of a group is a question from that group.
  assert parse_reply_chat_ids("-1001111_924584") == [ReplyScope("-1001111", "-1001111")]


def test_a_username_keeps_its_underscores():
  # Splitting these would invent a topic out of half a name.
  assert parse_reply_chat_ids("@my_group_2") == [
    ReplyScope("@my_group_2", "@my_group_2")
  ]


def test_blanks_and_a_trailing_comma_are_dropped():
  assert parse_reply_chat_ids(" -1001111 , ,") == [ReplyScope("-1001111", "-1001111")]


def test_a_malformed_entry_does_not_disable_the_rest():
  # One typo in a hand-edited setting must not switch the feature off for every
  # other chat.
  assert parse_reply_chat_ids("=,-1001111") == [ReplyScope("-1001111", "-1001111")]


def test_an_empty_setting_allows_nobody():
  assert parse_reply_chat_ids("") == []
  assert parse_reply_chat_ids(None) == []


async def test_resolve_finds_the_pairing_for_the_chat_that_asked():
  policy = BroadcastReplyPolicy(FakeSettings("-1003333,-1002222=-1001111"))
  scope = await policy.resolve("-1002222")
  assert scope == ReplyScope("-1002222", "-1001111")


async def test_resolve_matches_a_question_asked_inside_a_topic():
  policy = BroadcastReplyPolicy(FakeSettings("-1001111"))
  assert await policy.resolve("-1001111_42") == ReplyScope("-1001111", "-1001111")


async def test_a_chat_not_in_the_list_resolves_to_nothing():
  policy = BroadcastReplyPolicy(FakeSettings("-1001111"))
  assert await policy.resolve("-1009999") is None


async def test_an_unreadable_setting_raises_rather_than_refusing():
  # Answering "you may not ask" over an outage would send a reader off to an
  # operator for a permission they already have.
  policy = BroadcastReplyPolicy(FakeSettings(raises=True))
  with pytest.raises(RuntimeError):
    await policy.resolve("-1001111")
