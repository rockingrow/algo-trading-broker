"""
broker/api/telegram — HTTP surface consumed by the Telegram bot service
(``/v1/telegram/*``), one module per subject.

These endpoints are the first slice of the future "User APIs". They are all
guarded by ``ensure_api_key`` because the only caller is the trusted bot
service: the end-user's identity is the ``telegram_user_id`` taken from a
verified Telegram update and passed through by the bot — it is never derived
from user-typed text.

The guard is applied once here: the modules' own routers carry none, so they are
only ever mounted through :func:`get_telegram_router`.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends

from broker.api.telegram import (
  accounts,
  broadcast,
  commands,
  prop,
  settings,
  signals,
  trades,
)
from broker.security.ensure_api_key import ensure_api_key


def get_telegram_router() -> APIRouter:
  router = APIRouter(
    dependencies=[Depends(ensure_api_key)],
    tags=["telegram"],
  )

  # The order the routes have in the generated docs.
  router.include_router(accounts.router)
  router.include_router(signals.router)
  router.include_router(trades.router)
  router.include_router(prop.router)
  router.include_router(commands.router)
  router.include_router(settings.router)
  router.include_router(broadcast.router)

  return router
