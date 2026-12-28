"""
broker/schemas/risk_schema.py
─────────────────────────────
The risk levels an entry may offer next to the book's own default, and the level
an account's owner may pick.

Level N risks N percent. The producer works out what each level's bracket and size
are; the broker relays them and never judges one, exactly as it treats the levels
at the top of the position block.
"""

from __future__ import annotations

from typing import Any, Optional

from pydantic import BaseModel, Field, ValidationError

from broker.logger import get_logger

log = get_logger(__name__)

RISK_LEVELS = (1, 2, 3, 4, 5)

# "No choice of my own": the worker follows its .env, else the signal. A number
# and never null, because a worker reads a null setting as "not pushed, leave it",
# and an owner going back to default would stay on the old level.
RISK_LEVEL_DEFAULT = 0


class RiskLevelSchema(BaseModel):
  """One entry at another risk: its bracket and the size that goes with it."""

  price: Optional[float] = Field(default=None, gt=0, allow_inf_nan=False)
  quantity: float = Field(gt=0, allow_inf_nan=False)
  sl: float = Field(gt=0, allow_inf_nan=False)
  tp1: Optional[float] = Field(default=None, gt=0, allow_inf_nan=False)
  tp2: Optional[float] = Field(default=None, gt=0, allow_inf_nan=False)
  tp: Optional[float] = Field(default=None, gt=0, allow_inf_nan=False)
  risk_percent: float = Field(gt=0, allow_inf_nan=False)


def salvage_risk_levels(raw: Any) -> Optional[dict[str, RiskLevelSchema]]:
  """Keep the usable levels and log the rest.

  The entry is complete without this block, so a fault in it must not refuse the
  payload: the producer has no second chance to send it.
  """
  if raw is None:
    return None
  if not isinstance(raw, dict):
    log.warning("risk_levels is not an object, got %s — ignored", type(raw).__name__)
    return None
  known = {str(level) for level in RISK_LEVELS}
  kept: dict[str, RiskLevelSchema] = {}
  for key, value in raw.items():
    if str(key) not in known:
      log.warning("risk_levels[%r] is not a known level — ignored", key)
      continue
    try:
      kept[str(key)] = RiskLevelSchema.model_validate(value)
    except ValidationError as exc:
      log.warning("risk_levels[%r] is invalid — ignored: %s", key, exc)
  return kept or None
