"""
broker/api/worker_keys.py — ``/admin/worker-keys``: the logins of the workers.

Kept out of ``admin.py`` because it is one subject of its own. A selector may be
a full key, so it travels in a body: a path or a query string ends up in access
logs.
"""

from __future__ import annotations

import html

from fastapi import APIRouter, Depends, HTTPException, status

from broker.constants import STRATEGY_MAGIC_MAP_KEY
from broker.helpers import emoji_constants as em
from broker.interfaces import Notifier, SettingRepository, SignalPublisher
from broker.logger import get_logger
from broker.openapi import AUTH_RESPONSES
from broker.providers import (
  get_admin_notifier,
  get_publisher,
  get_setting_repository,
  get_worker_key_service,
)
from broker.schemas.worker_key_schema import (
  IssuedWorkerKeyResponse,
  IssueWorkerKeyRequest,
  MatchWorkerKeyRequest,
  RevokeWorkerKeysRequest,
  RevokeWorkerKeysResponse,
  WorkerKeyListResponse,
  WorkerKeyResponse,
  WorkerStrategiesRequest,
)
from broker.security.ensure_api_key import ensure_api_key
from broker.services.nats_service import parse_strategy_magic_map
from broker.services.nats_user_directory import NatsDirectoryError
from broker.services.worker_key_service import (
  StrategyAnnouncer,
  WorkerKeyConflict,
  WorkerKeyError,
  WorkerKeyService,
  key_worker_id,
)
from broker.settings import settings

log = get_logger(__name__)


def _label(strategies: list[str] | None) -> str:
  if strategies is None:
    return "all"
  return html.escape(", ".join(strategies)) or "none"


def strategy_announcer(
  publisher: SignalPublisher, setting_repo: SettingRepository
) -> StrategyAnnouncer:
  """What sends a worker its strategies along with their magic numbers."""

  async def announce(row, strategies, followed) -> None:
    magic_map = parse_strategy_magic_map(
      await setting_repo.get_strict(STRATEGY_MAGIC_MAP_KEY)
    )
    await publisher.publish_system_strategies_update(
      login=row.name,
      account_id=key_worker_id(row),
      strategies=strategies,
      strategy_magic_map={
        strategy: magic
        for strategy, magic in magic_map.items()
        if followed is None or strategy in followed
      },
    )

  return announce


def _refuse(code: int, exc: Exception) -> HTTPException:
  return HTTPException(status_code=code, detail=str(exc))


def get_worker_key_router() -> APIRouter:
  router = APIRouter(
    prefix="/worker-keys",
    dependencies=[Depends(ensure_api_key)],
    tags=["workers"],
  )

  async def _list(service: WorkerKeyService, views) -> WorkerKeyListResponse:
    return WorkerKeyListResponse(
      in_force=service.enabled,
      workers=[WorkerKeyResponse.from_view(view) for view in views],
    )

  @router.get("", summary="List the workers", responses=AUTH_RESPONSES)
  async def list_worker_keys(
    service: WorkerKeyService = Depends(get_worker_key_service),
  ) -> WorkerKeyListResponse:
    return await _list(service, await service.list_views())

  @router.post(
    "/match",
    summary="Find workers by name, key or last 4 characters",
    responses=AUTH_RESPONSES,
  )
  async def match_worker_keys(
    body: MatchWorkerKeyRequest,
    service: WorkerKeyService = Depends(get_worker_key_service),
  ) -> WorkerKeyListResponse:
    rows = await service.find(body.selector)
    return await _list(service, await service.describe(rows))

  @router.post(
    "",
    summary="Issue a worker key",
    description=(
      "Create the NATS login of one worker. The key is in this response and "
      "cannot be read again. It ties itself to the first trading account that "
      "uses it."
    ),
    status_code=status.HTTP_201_CREATED,
    responses={
      **AUTH_RESPONSES,
      409: {"description": "An active key already has this name."},
      422: {"description": "The name or a strategy is not acceptable."},
      503: {"description": "NATS did not take the new login; nothing was issued."},
    },
  )
  async def issue_worker_key(
    body: IssueWorkerKeyRequest,
    service: WorkerKeyService = Depends(get_worker_key_service),
    notifier: Notifier = Depends(get_admin_notifier),
  ) -> IssuedWorkerKeyResponse:
    try:
      issued = await service.issue(body.name, body.strategies)
    except WorkerKeyConflict as exc:
      raise _refuse(status.HTTP_409_CONFLICT, exc) from exc
    except WorkerKeyError as exc:
      raise _refuse(status.HTTP_422_UNPROCESSABLE_CONTENT, exc) from exc
    except (NatsDirectoryError, OSError) as exc:
      log.error("Worker key %s not issued: %s", body.name, exc)
      raise _refuse(status.HTTP_503_SERVICE_UNAVAILABLE, exc) from exc

    await notifier.send_message(
      f"{em.PLUG} <b>Worker key issued</b>\n"
      f"Worker: <code>{issued.row.name}</code> (…{issued.row.key_last4})\n"
      f"Strategies: {_label(issued.row.strategies)}"
    )
    return IssuedWorkerKeyResponse(
      name=issued.row.name,
      key=issued.key,
      strategies=issued.row.strategies,
      nats_url=settings.worker_nats_url,
      in_force=service.enabled,
    )

  @router.put(
    "/{name}/strategies",
    summary="Change which strategies a worker is sent",
    description=(
      "Takes effect with the next signal, without touching the worker's "
      "connection. A strategy taken away stops new entries only: while the "
      "account holds a position on it, its exits keep being sent."
    ),
    responses={
      **AUTH_RESPONSES,
      422: {"description": "No such worker, or a strategy is not acceptable."},
    },
  )
  async def set_worker_strategies(
    name: str,
    body: WorkerStrategiesRequest,
    service: WorkerKeyService = Depends(get_worker_key_service),
    publisher: SignalPublisher = Depends(get_publisher),
    setting_repo: SettingRepository = Depends(get_setting_repository),
    notifier: Notifier = Depends(get_admin_notifier),
  ) -> WorkerKeyResponse:
    announce = strategy_announcer(publisher, setting_repo)
    try:
      row = await service.set_strategies(name, body.strategies, announce=announce)
    except WorkerKeyError as exc:
      raise _refuse(status.HTTP_422_UNPROCESSABLE_CONTENT, exc) from exc
    await notifier.send_message(
      f"{em.GEAR} <b>Worker strategies changed</b>\n"
      f"Worker: <code>{row.name}</code>\n"
      f"Strategies: {_label(row.strategies)}"
    )
    return WorkerKeyResponse.from_view((await service.describe([row]))[0])

  @router.post(
    "/revoke",
    summary="Revoke worker keys",
    description=(
      "The workers are disconnected at once and cannot come back. Their open "
      "positions are not closed, and nothing can close them through the broker "
      "afterwards."
    ),
    responses=AUTH_RESPONSES,
  )
  async def revoke_worker_keys(
    body: RevokeWorkerKeysRequest,
    service: WorkerKeyService = Depends(get_worker_key_service),
    notifier: Notifier = Depends(get_admin_notifier),
  ) -> RevokeWorkerKeysResponse:
    result = await service.revoke(body.ids)
    if result.names:
      outcome = "" if result.disconnected else "\nNOT disconnected yet, retrying."
      await notifier.send_message(
        f"{em.BLOCKED} <b>Worker keys revoked</b>\n"
        f"Workers: <code>{', '.join(result.names)}</code>{outcome}"
      )
    return RevokeWorkerKeysResponse(
      names=list(result.names),
      disconnected=result.disconnected,
      problem=result.problem,
    )

  return router
