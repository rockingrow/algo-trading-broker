"""
broker/schemas/broadcast_query_schema.py — one reader's question about a broadcast.

A reader who mentions the bot under a broadcast (``@bot signal <id>``,
``@bot signals [SYMBOL]``) does not get answered on the spot. The bot hands the
question to the broker over HTTP, the broker publishes it on core NATS
``BROADCAST_QUERY.<broadcast_chat_id>``, and one consumer answers them in turn
— see ``broker/services/broadcast_query_service.py``. This is that envelope.

Validated strictly at the boundary for the same reason the webhook payload is,
and with one field doing the work that matters: ``broadcast_chat_id`` is what
the lookup is scoped to. Everything the answer may contain is read through it,
so a question that names the wrong chat answers about the wrong channel. It is
set by the broker from its own allow-list, never by anything a reader typed.

``asked_at`` is the deadline, not a timestamp for the log. A lookup is
interactive: the consumer drops a question older than
``BROADCAST_QUERY_TTL_SECONDS`` rather than working on it, so a burst costs the
broker only for as long as it lasts.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Literal

from pydantic import (
  AwareDatetime,
  BaseModel,
  Field,
  field_validator,
  model_validator,
)

from broker.constants import BROADCAST_QUERY_TTL_SECONDS
from broker.helpers.uxid_helper import UXID_LENGTH

#: The only envelope version this broker understands.
BROADCAST_QUERY_SCHEMA_VERSION = 1


class BroadcastQuery(BaseModel):
  """A question asked under a broadcast, and where its answer goes."""

  schema_version: Literal[1] = BROADCAST_QUERY_SCHEMA_VERSION

  #: ``signal`` — one trade in full, by its uxid. ``signals`` — the list,
  #: optionally narrowed to one symbol, one page at a time.
  kind: Literal["signal", "signals"]

  #: The chat whose broadcast may be read, and the whole of what this question
  #: is authorised for. Resolved by the broker from
  #: ``BROADCAST_REPLY_CHAT_IDS_KEY``; a reader cannot influence it.
  broadcast_chat_id: str = Field(min_length=1, max_length=64)
  #: The chat the answer is posted in. The same chat for a supergroup broadcast,
  #: the linked discussion group for a channel — people cannot post in a channel,
  #: so the question and the broadcast do not share an id there.
  reply_chat_id: str = Field(min_length=1, max_length=64)
  #: Topic inside a supergroup that has Topics enabled, so the answer lands in
  #: the thread the question was asked in rather than in General.
  reply_thread_id: int | None = None
  #: The question's own message, replied to so the answer sits under it.
  reply_to_message_id: int | None = None

  #: Who asked. Carried so the answer can address them and so the anti-spam
  #: decision stays attributable; never used to widen what may be read.
  telegram_user_id: int

  #: ``signal`` only: which trade. 16 uppercase hex characters, as stored.
  signal_uxid: str | None = Field(default=None, pattern=rf"^[0-9A-F]{{{UXID_LENGTH}}}$")
  #: ``signals`` only: narrow the list to one symbol. None lists every symbol
  #: this chat was broadcast.
  symbol: str | None = Field(default=None, min_length=1, max_length=50)
  #: ``signals`` only: which page.
  offset: int = Field(default=0, ge=0)
  limit: int = Field(default=10, ge=1, le=50)

  #: When the reader asked. The consumer measures the question's age against
  #: this, so a queue that built up is shed rather than served late.
  asked_at: AwareDatetime

  #: Set when a page of the list is being turned: the answer rewrites that
  #: message in place instead of posting another one, so paging through twenty
  #: trades leaves one message in the channel rather than five. The "view"
  #: button does *not* set it — opening a trade is a new answer, with its own
  #: deletion deadline.
  edit_message_id: int | None = None

  @field_validator("signal_uxid", mode="before")
  @classmethod
  def _upper(cls, value: object) -> object:
    """A uxid is stored uppercase and typed however the reader felt."""
    return value.strip().upper() if isinstance(value, str) else value

  @field_validator("symbol", mode="before")
  @classmethod
  def _upper_symbol(cls, value: object) -> object:
    return value.strip().upper() if isinstance(value, str) else value

  @model_validator(mode="after")
  def _signal_needs_an_id(self) -> "BroadcastQuery":
    """``kind="signal"`` without a uxid is rejected here, not shrugged off later.

    Validating the pair at the boundary is the difference between a 422 the
    caller can read and total silence: accepted, the question is answered 200,
    counted against the asker's allowance and published, and only then dropped
    by the consumer, which has no way to reply to a question that never named a
    trade. ``docs/api.md`` and the bruno collection invite other clients onto
    this endpoint, so the contract has to refuse it rather than swallow it.
    """
    if self.kind == "signal" and not self.signal_uxid:
      raise ValueError("signal_uxid is required when kind is 'signal'")
    return self

  def is_stale(self, *, now: datetime | None = None) -> bool:
    """Whether this question has waited longer than it is worth answering."""
    moment = now or datetime.now(timezone.utc)
    return (moment - self.asked_at).total_seconds() > BROADCAST_QUERY_TTL_SECONDS
