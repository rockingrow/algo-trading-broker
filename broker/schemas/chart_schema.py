"""
broker/schemas/chart_schema.py — the ``CHARTS.<strategy>`` envelope from QTE.

QTE draws a candlestick picture of each cycle: one at the entry, one at the
close that replaces it. It publishes each as a JSON envelope carrying the PNG
in base64 and the cycle key the broker groups its broadcast by
(``symbol`` + ``strategy`` + ``signal_uxid``). See
``broker/services/chart_service.py`` for what the broker does with it, and
``examples/nats/chart_entry.json`` for a sample.

Validated strictly at the boundary for the same reason the webhook payload is:
the cycle key decides which Telegram message the picture is replied under, so
a malformed ``signal_uxid`` could attach a chart to somebody else's trade, and
the ``symbol``/``timeframe`` become part of a file name on disk.
"""

from __future__ import annotations

import base64
import binascii
import re
from datetime import datetime
from typing import Literal

from pydantic import AwareDatetime, BaseModel, Field, FiniteFloat, field_validator

from broker.helpers.uxid_helper import UXID_LENGTH, is_valid_uxid

#: The only envelope version this broker understands.
CHART_SCHEMA_VERSION = 1

#: The first eight bytes of every PNG file.
PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"

#: What a symbol or timeframe may contain. It ends up in a file name, so no
#: path separator and nothing a shell would trip on.
_NAME_PART = re.compile(r"^[A-Za-z0-9._-]{1,50}$")


class ChartRedraw(BaseModel):
  """A stored close for QTE to draw. The reply must match this exact event."""

  schema_version: Literal[1] = 1
  strategy: str = Field(min_length=1, max_length=50)
  symbol: str = Field(min_length=1, max_length=50)
  signal_uxid: str = Field(pattern=rf"^[0-9A-F]{{{UXID_LENGTH}}}$")
  action: Literal["SL", "TP", "TP2", "R_SL", "FLAT"]
  exit_at: AwareDatetime
  exit_price: FiniteFloat = Field(gt=0, strict=True)

  def matches(self, chart: PositionChartMessage) -> bool:
    return (
      chart.kind == "exit"
      and not chart.demo
      and chart.strategy == self.strategy
      and chart.symbol == self.symbol
      and chart.signal_uxid == self.signal_uxid
      and chart.action == self.action
      and chart.exit_at == self.exit_at
      and chart.exit_price == self.exit_price
    )


class PositionChartMessage(BaseModel):
  """One position chart: which cycle it belongs to, and the picture."""

  schema_version: Literal[1]
  strategy: str = Field(min_length=1, max_length=50)
  symbol: str = Field(min_length=1, max_length=50)
  timeframe: str = Field(min_length=1, max_length=10)
  signal_uxid: str
  kind: Literal["entry", "exit"]
  action: str = Field(min_length=1, max_length=10)
  created_at: datetime
  # The pictured close, independent of when a replay rendered the file.
  exit_at: AwareDatetime | None = None
  exit_price: FiniteFloat | None = None
  #: Plain text written by QTE; the broker escapes it before Telegram sees it.
  caption: str = Field(default="", max_length=900)
  #: A drill from ``make demo-chart`` — logged as such, delivered the same way.
  demo: bool = False
  image_png: str

  @field_validator("signal_uxid", mode="before")
  @classmethod
  def _validate_uxid(cls, value) -> str:
    normalised = str(value or "").strip().upper()
    if not is_valid_uxid(normalised):
      raise ValueError(
        f"signal_uxid must be exactly {UXID_LENGTH} hex characters, got {value!r}"
      )
    return normalised

  @field_validator("symbol", "timeframe")
  @classmethod
  def _safe_name_part(cls, value: str) -> str:
    if not _NAME_PART.fullmatch(value):
      raise ValueError(f"{value!r} may only contain letters, digits, '.', '_', '-'")
    return value

  def image_bytes(self, max_bytes: int) -> bytes:
    """The decoded PNG; ``ValueError`` when it is not one or is too large."""
    try:
      image = base64.b64decode(self.image_png, validate=True)
    except (binascii.Error, ValueError) as exc:
      raise ValueError(f"image_png is not valid base64: {exc}") from exc
    if len(image) > max_bytes:
      raise ValueError(f"image is {len(image)} bytes, over the {max_bytes} limit")
    if not image.startswith(PNG_SIGNATURE):
      raise ValueError("image_png is not a PNG")
    return image
