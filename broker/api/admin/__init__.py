"""
broker/api/admin — the operator's endpoints (``/admin/*``), one module per subject.

Every route sits behind ``ensure_api_key``, applied once here: the modules' own
routers carry no guard, so they are only ever mounted through
:func:`get_admin_router`.
"""

from fastapi import APIRouter, Depends

from broker.api.admin import (
  accounts,
  broadcast_messages,
  broadcast_settings,
  notification_settings,
  signal_settings,
  trading,
  worker_settings,
)
from broker.security.ensure_api_key import ensure_api_key


def get_admin_router() -> APIRouter:
  router = APIRouter(dependencies=[Depends(ensure_api_key)])

  # The order the routes have in the generated docs.
  router.include_router(signal_settings.router)
  router.include_router(broadcast_settings.router)
  router.include_router(worker_settings.router)
  router.include_router(notification_settings.router)
  router.include_router(broadcast_messages.router)
  router.include_router(trading.router)
  router.include_router(accounts.router)

  return router
