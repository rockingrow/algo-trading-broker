from fastapi import APIRouter

from broker.api.api import get_api_router
from broker.api.admin import get_admin_router
from broker.api.telegram import get_telegram_router
from broker.api.webhook import get_webhook_router
from broker.api.worker_keys import get_worker_key_router


def get_core_router() -> APIRouter:
  """Aggregates all system routers into one core router."""
  router = APIRouter()

  # Include all sub-routers
  router.include_router(get_api_router(), prefix="/v1")
  router.include_router(get_telegram_router(), prefix="/v1/telegram")
  router.include_router(get_admin_router(), prefix="/admin")
  router.include_router(get_worker_key_router(), prefix="/admin")
  router.include_router(get_webhook_router(), prefix="/secret")

  return router
