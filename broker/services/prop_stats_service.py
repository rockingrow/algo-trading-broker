"""
broker/services/prop_stats_service.py — asks a worker for its prop trading
statistics, or to delete them.

The worker is the only owner of that data, so the broker keeps no copy: every
call is one NATS request to ``WORKER.<login>.ADMIN`` and one answer. Everything
else on that subject is fire-and-forget, which is why this does not go through
``NatsPublisher``.

**What a failure says matters more than that there was one.** A report can be
asked for again. A reset cannot be undone, so its caller has to know whether it
may have happened. ``WORKER_TIMEOUT`` and ``INVALID_REPLY`` leave that open: the
request went out and only the answer is missing. So does ``UNAVAILABLE``: the worker
failed on the way, or gave a reason this version does not know. After any other code
nothing was deleted.

**Only a worker with a login can be asked.** The subject is named after the
login, so an account without a worker key (every account, on the shared token)
has nobody to answer for it.
"""

from __future__ import annotations

import json

from nats.errors import Error as NatsError
from nats.errors import NoRespondersError

from broker.db.models import Account
from broker.logger import get_logger
from broker.nats import WORKER_ADMIN_KIND, NatsClient, nats_client, worker_subject
from broker.schemas.account_schema import compose_worker_id
from broker.schemas.prop_schema import (
  PropErrorEnum,
  PropErrorReply,
  PropReportReply,
  PropRequest,
  PropResetReply,
)
from broker.schemas.publisher_schema import AdminActionEnum
from broker.services.worker_key_service import WorkerKeyService

log = get_logger(__name__)

# The worker reads its platform before it answers, and the user is waiting.
REQUEST_TIMEOUT_SECONDS = 8.0


class PropStatsError(Exception):
  """The worker gave no usable answer. ``str()`` is for logs and API callers."""

  def __init__(self, code: PropErrorEnum, message: str) -> None:
    super().__init__(message)
    self.code = code


class PropStatsService:
  """One request, one answer, for the worker of one account."""

  def __init__(
    self, workers: WorkerKeyService, connection: NatsClient | None = None
  ) -> None:
    self._workers = workers
    self._conn = connection or nats_client

  async def report(self, account: Account) -> PropReportReply:
    """The statistics as the worker has them now."""
    return await self._ask(account, AdminActionEnum.PROP_REPORT, PropReportReply)

  async def reset(self, account: Account) -> PropResetReply:
    """Delete every row the worker holds for *account*. Cannot be undone."""
    return await self._ask(account, AdminActionEnum.PROP_STATS_RESET, PropResetReply)

  async def _ask[Reply: (PropReportReply, PropResetReply)](
    self, account: Account, action: AdminActionEnum, reply_model: type[Reply]
  ) -> Reply:
    login = self._login(account)
    request = PropRequest(
      action=action,
      market=account.market,
      gateway=account.gateway,
      account_id=account.account_id,
    )
    try:
      reply = self._read(await self._send(login, request), request, reply_model)
    except PropStatsError as exc:
      log.warning(
        "%s to worker %s failed: %s (%s)", action.value, login, exc.code.value, exc
      )
      raise
    log.info("%s answered by worker %s", action.value, login)
    return reply

  def _login(self, account: Account) -> str:
    login = account.gateway and self._workers.login_of(
      compose_worker_id(account.market, account.gateway, account.account_id)
    )
    if not login:
      raise PropStatsError(
        PropErrorEnum.NO_WORKER, "No worker key is tied to this account"
      )
    return login

  async def _send(self, login: str, request: PropRequest) -> bytes:
    # While reconnecting, nats-py keeps a request in memory and sends it later. A
    # reset must not run after its caller was told that it failed.
    if not self._conn.is_connected:
      raise PropStatsError(
        PropErrorEnum.BROKER_DISCONNECTED, "The broker is not connected to NATS"
      )
    try:
      reply = await self._conn.nc.request(
        worker_subject(login, WORKER_ADMIN_KIND),
        request.model_dump_json().encode(),
        timeout=REQUEST_TIMEOUT_SECONDS,
      )
    except NoRespondersError as exc:
      raise PropStatsError(
        PropErrorEnum.WORKER_OFFLINE, "The worker is not connected"
      ) from exc
    except TimeoutError as exc:
      raise PropStatsError(
        PropErrorEnum.WORKER_TIMEOUT,
        f"The worker did not answer within {REQUEST_TIMEOUT_SECONDS:g}s",
      ) from exc
    except NatsError as exc:
      # Closed or draining since the check above. Raised before anything is sent.
      raise PropStatsError(
        PropErrorEnum.BROKER_DISCONNECTED, f"The broker lost NATS: {exc!r}"
      ) from exc
    return reply.data

  @staticmethod
  def _read[Reply: (PropReportReply, PropResetReply)](
    data: bytes, request: PropRequest, reply_model: type[Reply]
  ) -> Reply:
    """The answer in *data*, or :class:`PropStatsError` for a refusal and for
    one that is unreadable or about something else than *request*."""
    try:
      document = json.loads(data)
      if isinstance(document, dict) and document.get("ok") is False:
        refusal = PropErrorReply.model_validate(document)
        raise PropStatsError(
          _refusal_code(refusal.error),
          f"The worker refused: {refusal.error[:50]}",
        )
      reply = reply_model.model_validate(document)
    except ValueError as exc:  # a ValidationError is one
      raise PropStatsError(
        PropErrorEnum.INVALID_REPLY, "The worker's answer could not be read"
      ) from exc
    if reply.account_id != request.account_id:
      raise PropStatsError(
        PropErrorEnum.INVALID_REPLY, "The worker answered for another account"
      )
    return reply


def _refusal_code(error: str) -> PropErrorEnum:
  """The worker's own code, or ``UNAVAILABLE`` for one this version does not know.

  That one promises nothing about a reset, and an unknown reason must not either.
  """
  own = {
    PropErrorEnum.PROP_DISABLED,
    PropErrorEnum.WRONG_ACCOUNT,
    PropErrorEnum.INVALID_REQUEST,
    PropErrorEnum.UNAVAILABLE,
  }
  return next((code for code in own if code.value == error), PropErrorEnum.UNAVAILABLE)
