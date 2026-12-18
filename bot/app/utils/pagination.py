"""
app/utils/pagination.py — The one pattern every list in the bot is paged by.

A command that shows a list, whether as a table or as a column of buttons,
declares a :class:`PagedList` (all of them live in
``app/keyboards/paged_lists.py``) and renders one :class:`Page` of it. Nothing
else slices a list or builds Prev/Next buttons, so a list that grows turns
pages instead of running off the screen or past Telegram's message limits.

The page size is not picked per command. It follows from what one item costs on
screen (:class:`ScreenLayout`) against the reference phone below, so that a
whole page — text, buttons and the nav row — is visible without scrolling.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Generic, Optional, Sequence, TypeVar

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from app import emojis

T = TypeVar("T")

# ── Reference screen: iPhone 14 Pro, 393×852 pt, default text size ──
# These are estimates of Telegram iOS, not values Telegram publishes. If a page
# turns out to scroll (or to leave room) on the device, tune them here and every
# list follows.

# What is left of 852 pt between the chat header and the message input.
VIEWPORT_PT = 660
# One inline-keyboard row, including the gap above it.
BUTTON_ROW_PT = 46
# One line of message text.
TEXT_LINE_PT = 20
# A message bubble's own padding.
BUBBLE_PADDING_PT = 20


@dataclass(frozen=True)
class ScreenLayout:
  """What a listing costs on the reference screen.

  ``fixed_lines`` is the text that is there however many items are shown
  (title, table header, hint). ``lines_per_item`` and ``buttons_per_item`` are
  what each item adds: a table row so wide that it wraps costs two lines.
  ``pinned_rows`` are button rows repeated on every page, like "All".
  """

  fixed_lines: int
  lines_per_item: int = 0
  buttons_per_item: int = 0
  pinned_rows: int = 0

  @property
  def page_size(self) -> int:
    """The most items that fit beside the fixed content and the nav row."""
    fixed = (
      BUBBLE_PADDING_PT
      + self.fixed_lines * TEXT_LINE_PT
      + (self.pinned_rows + 1) * BUTTON_ROW_PT
    )
    per_item = (
      self.lines_per_item * TEXT_LINE_PT + self.buttons_per_item * BUTTON_ROW_PT
    )
    return max(1, (VIEWPORT_PT - fixed) // max(1, per_item))


@dataclass(frozen=True)
class Page(Generic[T]):
  """One page of a list: its items and where they sit in the whole."""

  items: list[T]
  total: int
  limit: int
  offset: int

  @property
  def previous_offset(self) -> Optional[int]:
    return max(0, self.offset - self.limit) if self.offset > 0 else None

  @property
  def next_offset(self) -> Optional[int]:
    following = self.offset + self.limit
    return following if following < self.total else None

  @property
  def range_label(self) -> str:
    """``"1–8 / 23"`` — which slice of the list this page is showing."""
    return f"{self.offset + 1}–{self.offset + len(self.items)} / {self.total}"


@dataclass(frozen=True)
class PagedList(Generic[T]):
  """One list the bot shows: how big a page is and how it is paged through.

  ``key`` is the head of the nav buttons' callback data,
  ``{key}[:{arg}...]:{offset}``. The optional args carry what a handler needs to
  find the list again (an account id, say); they must not contain ``:`` and the
  whole string has to stay within Telegram's 64 bytes.
  """

  key: str
  layout: ScreenLayout

  @property
  def page_size(self) -> int:
    return self.layout.page_size

  def page(self, items: Sequence[T], offset: int = 0) -> Page[T]:
    """Slice one page out of a list held whole.

    An out-of-range offset clamps to the first page rather than rendering an
    empty one: a Prev/Next button on a message left open while the underlying
    list shrank shouldn't dead-end the user.
    """
    total = len(items)
    if offset < 0 or offset >= total:
      offset = 0
    return Page(
      list(items[offset : offset + self.page_size]), total, self.page_size, offset
    )

  def page_from_payload(self, payload: dict[str, Any]) -> Page[T]:
    """Wrap a page the broker already cut: ``{"data": [...], "page": {...}}``.

    Request it with ``limit=self.page_size`` so it matches the screen.
    """
    items = list(payload.get("data") or [])
    meta = payload.get("page") or {}
    return Page(
      items,
      int(meta.get("total", len(items))),
      int(meta.get("limit", 0)) or self.page_size,
      int(meta.get("offset", 0)),
    )

  def nav_row(self, page: Page[T], *args: str) -> list[InlineKeyboardButton]:
    """Prev/Next buttons, or an empty row when one page covers everything."""
    head = ":".join((self.key, *args))
    row: list[InlineKeyboardButton] = []
    if page.previous_offset is not None:
      row.append(
        InlineKeyboardButton(
          text=f"{emojis.ARROW_LEFT} Prev",
          callback_data=f"{head}:{page.previous_offset}",
        )
      )
    if page.next_offset is not None:
      row.append(
        InlineKeyboardButton(
          text=f"Next {emojis.ARROW_RIGHT}",
          callback_data=f"{head}:{page.next_offset}",
        )
      )
    return row

  def keyboard(
    self,
    page: Page[T],
    *,
    args: Sequence[str] = (),
    button: Optional[Callable[[T, int], InlineKeyboardButton]] = None,
    pinned: Sequence[InlineKeyboardButton] = (),
  ) -> Optional[InlineKeyboardMarkup]:
    """The keyboard under one page, or None when there is nothing to put in it.

    Top to bottom: the ``pinned`` buttons, one button per item when ``button``
    is given, then the nav row. ``button`` receives the item and its position
    in the *whole* list, not in the page, so a callback that addresses an item
    by index picks the same one from any page.
    """
    rows = [[pin] for pin in pinned]
    if button is not None:
      rows += [
        [button(item, index)] for index, item in enumerate(page.items, page.offset)
      ]
    nav = self.nav_row(page, *args)
    if nav:
      rows.append(nav)
    return InlineKeyboardMarkup(inline_keyboard=rows) if rows else None

  def parse(self, data: str) -> Optional[tuple[list[str], int]]:
    """``(args, offset)`` from a nav callback of this list, or None if *data*
    is not one — a malformed callback is ignored rather than raising."""
    head = f"{self.key}:"
    if not data.startswith(head):
      return None
    *args, raw = data[len(head) :].split(":")
    return (args, int(raw)) if raw.isdigit() else None
