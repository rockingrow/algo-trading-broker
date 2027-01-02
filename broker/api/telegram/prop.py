"""Prop trading statistics of the caller's account, held by its worker.

The broker stores none of it: both endpoints ask the worker while the caller
waits. A failure carries a code besides the message,
``{"detail": {"code": ..., "message": ...}}``, because the bot says something
different for each of them (``PropErrorEnum``).
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, status

from broker.api.telegram.dependencies import NOT_LINKED_RESPONSE, get_linked_account
from broker.db.models import Account
from broker.logger import get_logger
from broker.openapi import AUTH_RESPONSES
from broker.providers import get_prop_stats_service
from broker.schemas.prop_schema import (
  PropErrorEnum,
  PropReportResponse,
  PropResetRequest,
  PropResetResponse,
)
from broker.services.prop_stats_service import PropStatsError, PropStatsService

log = get_logger(__name__)

router = APIRouter()

_STATUS = {
  PropErrorEnum.PROP_DISABLED: status.HTTP_409_CONFLICT,
  PropErrorEnum.WRONG_ACCOUNT: status.HTTP_409_CONFLICT,
  PropErrorEnum.ACCOUNT_SWITCHED: status.HTTP_409_CONFLICT,
  PropErrorEnum.INVALID_REQUEST: status.HTTP_502_BAD_GATEWAY,
  PropErrorEnum.INVALID_REPLY: status.HTTP_502_BAD_GATEWAY,
  PropErrorEnum.UNAVAILABLE: status.HTTP_503_SERVICE_UNAVAILABLE,
  PropErrorEnum.NO_WORKER: status.HTTP_503_SERVICE_UNAVAILABLE,
  PropErrorEnum.WORKER_OFFLINE: status.HTTP_503_SERVICE_UNAVAILABLE,
  PropErrorEnum.BROKER_DISCONNECTED: status.HTTP_503_SERVICE_UNAVAILABLE,
  PropErrorEnum.WORKER_TIMEOUT: status.HTTP_504_GATEWAY_TIMEOUT,
}

_WORKER_RESPONSES = {
  409: {"description": "`PROP_DISABLED` or `WRONG_ACCOUNT`, as the worker says."},
  502: {"description": "`INVALID_REQUEST` or `INVALID_REPLY`."},
  503: {
    "description": (
      "`NO_WORKER`, `WORKER_OFFLINE`, `BROKER_DISCONNECTED` or `UNAVAILABLE`."
    )
  },
  504: {
    "description": "`WORKER_TIMEOUT`: the worker is online but did not answer. An "
    "older worker does not know the request."
  },
}


def _refused(code: PropErrorEnum, message: str) -> HTTPException:
  return HTTPException(
    status_code=_STATUS[code], detail={"code": code.value, "message": message}
  )


@router.get(
  "/{telegram_user_id}/prop-stats",
  summary="Prop trading statistics of the caller's account, read from its worker",
  response_model=PropReportResponse,
  responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE, **_WORKER_RESPONSES},
)
async def get_prop_stats(
  account: Account = Depends(get_linked_account),
  prop_stats: PropStatsService = Depends(get_prop_stats_service),
) -> PropReportResponse:
  """The totals and today's row (a UTC day), as the worker has them now."""
  try:
    report = await prop_stats.report(account)
  except PropStatsError as exc:
    raise _refused(exc.code, str(exc)) from exc
  return PropReportResponse(
    account_id=account.account_id,
    market=account.market,
    gateway=account.gateway,
    generated_at=report.generated_at,
    currency=report.currency,
    total=report.total,
    daily=report.daily,
    unpriced_exits=report.unpriced_exits,
  )


@router.post(
  "/{telegram_user_id}/prop-stats/reset",
  summary="Delete the prop trading statistics of the caller's account",
  response_model=PropResetResponse,
  responses={
    **AUTH_RESPONSES,
    **NOT_LINKED_RESPONSE,
    **_WORKER_RESPONSES,
    409: {
      "description": (
        "`ACCOUNT_SWITCHED` (`account_id` is not the active account), "
        "`PROP_DISABLED` or `WRONG_ACCOUNT`."
      )
    },
  },
)
async def reset_prop_stats(
  body: PropResetRequest,
  account: Account = Depends(get_linked_account),
  prop_stats: PropStatsService = Depends(get_prop_stats_service),
) -> PropResetResponse:
  """Have the worker delete every daily row. The totals start again at 0.

  It cannot be undone, so the body names the account the user confirmed.
  ``WORKER_TIMEOUT``, ``INVALID_REPLY`` and ``UNAVAILABLE`` leave open whether it
  happened; after any other failure nothing was deleted.
  """
  if body.account_id != account.id:
    raise _refused(
      PropErrorEnum.ACCOUNT_SWITCHED,
      "Another account is active now; nothing was deleted",
    )
  try:
    result = await prop_stats.reset(account)
  except PropStatsError as exc:
    raise _refused(exc.code, str(exc)) from exc
  log.info(
    "Prop stats reset account_id=%s deleted_rows=%d",
    account.account_id,
    result.deleted_rows,
  )
  return PropResetResponse(
    account_id=account.account_id,
    market=account.market,
    gateway=account.gateway,
    deleted_rows=result.deleted_rows,
  )
