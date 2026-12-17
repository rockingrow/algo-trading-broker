"""
app/utils/telegram.py — Small shared helpers for talking to the Telegram API.
"""

from __future__ import annotations

from typing import Optional

from aiogram.exceptions import TelegramBadRequest
from aiogram.types import InlineKeyboardMarkup, LinkPreviewOptions, Message


async def safe_edit_text(
  message: Message,
  text: str,
  reply_markup: Optional[InlineKeyboardMarkup] = None,
  *,
  disable_link_preview: bool = False,
) -> None:
  """Edit a message, swallowing the harmless "message is not modified" error
  Telegram raises when the new content/markup is identical (e.g. a double tap)."""
  try:
    options = (
      {"link_preview_options": LinkPreviewOptions(is_disabled=True)}
      if disable_link_preview
      else {}
    )
    await message.edit_text(text, reply_markup=reply_markup, **options)
  except TelegramBadRequest as exc:
    if "message is not modified" not in str(exc).lower():
      raise


async def safe_edit_reply_markup(
  message: Message, reply_markup: Optional[InlineKeyboardMarkup]
) -> None:
  """Swap only a message's buttons, with the same tolerance as
  ``safe_edit_text``."""
  try:
    await message.edit_reply_markup(reply_markup=reply_markup)
  except TelegramBadRequest as exc:
    if "message is not modified" not in str(exc).lower():
      raise
