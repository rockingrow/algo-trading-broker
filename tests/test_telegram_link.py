"""Unit tests for the ``t.me`` links back to a posted message.

What ``/admin_signal`` hands an operator, so the shapes here are Telegram's,
not the broker's: see :mod:`broker.helpers.telegram_link`.
"""

from __future__ import annotations

import pytest

from broker.helpers.telegram_link import message_link


@pytest.mark.parametrize(
  "chat_id, expected",
  [
    ("-1002173777783", "https://t.me/c/2173777783/15"),
    ("-1002173777783_924584", "https://t.me/c/2173777783/924584/15"),
    ("@signals", "https://t.me/signals/15"),
  ],
)
def test_the_link_opens_the_message_itself(chat_id, expected):
  assert message_link(chat_id, "15") == expected


def test_the_chat_id_is_taken_as_the_setting_spells_it():
  """The setting is read by hand, so a stray space must not break the link."""
  assert message_link("  -1002173777783  ", 15) == "https://t.me/c/2173777783/15"


@pytest.mark.parametrize(
  "chat_id",
  [
    # A conversation with the bot: Telegram opens no link into one.
    "123456789",
    # A basic group, never a supergroup: no internal id to link to.
    "-123456789",
    "-123456789_42",
    "",
    None,
  ],
)
def test_a_chat_with_no_public_address_has_no_link(chat_id):
  assert message_link(chat_id, "15") is None


@pytest.mark.parametrize("message_id", [None, "", "   "])
def test_a_message_that_was_never_posted_has_no_link(message_id):
  assert message_link("-1002173777783", message_id) is None
