"""
broker/services/nats_user_directory.py — the NATS server's list of logins.

The server reads its logins from a file. This module writes that file, tells
the server to read it again, and asks it who is connected. It decides nothing
about who gets a login: that is ``worker_key_service.py``.

**The file is the base file plus one entry per worker.** The broker's and the
engine's logins live in ``config/nats/users.base.conf``, which is tracked and
holds a marker line; the generated copy replaces the marker. A worker's entry
carries the bcrypt hash of its key, never the key.

**A login that leaves the file is cut off by the reload itself.** The server
re-checks every open connection against the new list and closes those no longer
on it, without touching the others, so a revoke needs no separate kick. If the
new file cannot be parsed the server says so and keeps running on the old list.

**The server's own account.** Reloading and listing connections are requests on
``$SYS``, which the broker's ordinary login cannot reach. A second connection
logs in as ``sys``, with the same ``NATS_TOKEN``: whoever holds it already owns
every stream and every worker, so a separate password would protect nothing.
"""

from __future__ import annotations

import json
import os
from collections import Counter
from pathlib import Path
from typing import Iterable, Protocol

import nats as nats_lib
from nats.aio.client import Client as NATSClient

from broker.logger import get_logger
from broker.nats import (
  SYSTEM_CLIENT_NAME,
  WORKER_CONNECTED_SUBJECT,
  WORKER_SUBJECT,
  WORKER_TRADE_SUBJECT_PREFIX,
  worker_inbox_prefix,
)
from broker.schemas.publisher_schema import PublishTopicEnum
from broker.settings import settings

log = get_logger(__name__)

SYSTEM_LOGIN = "sys"
WORKERS_MARKER = "# @WORKERS@"

REQUEST_TIMEOUT_SECONDS = 5.0
CONNECT_TIMEOUT_SECONDS = 3
# More than any deployment has; the server's own default stops at 1024.
MAX_LISTED_CONNECTIONS = 10_000


class NatsDirectoryError(RuntimeError):
  """The server could not be asked, or refused the new list."""


class WorkerLogin(Protocol):
  """What the file needs to know about a key."""

  name: str
  key_hash: str


def render_worker_entry(login: WorkerLogin) -> str:
  """One ``users`` entry: what this worker, and nobody else, may touch.

  It may report trades and announce itself under its own name, and listen to
  what is addressed to it plus the ``ADMIN`` broadcast. Strategies are absent on
  purpose: the broker sends each worker its signals on its own subject, so
  changing what a worker receives never touches its login or its connection.

  ``allow_responses`` lets it answer a request the broker sent it, once, on that
  request's own inbox (``prop_stats_service.py``). It opens no subject: nobody
  but the broker may publish to a worker, so only the broker can be answered.
  """
  name = login.name
  publish = [
    f"{WORKER_TRADE_SUBJECT_PREFIX}.{name}",
    f"{WORKER_CONNECTED_SUBJECT}.{name}",
  ]
  subscribe = [
    PublishTopicEnum.ADMIN.value,
    f"{WORKER_SUBJECT}.{name}.>",
    f"{worker_inbox_prefix(name)}.>",
  ]
  return (
    f'{{ user: "{name}", password: "{login.key_hash}", permissions: {{ '
    f"publish: {{ allow: {json.dumps(publish)} }}, "
    f"subscribe: {{ allow: {json.dumps(subscribe)} }}, "
    f"allow_responses: true }} }}"
  )


class NatsUserDirectory:
  """Writes the login file and talks to the server's system account."""

  def __init__(
    self, base_file: str | Path | None = None, users_file: str | Path | None = None
  ) -> None:
    self._base_file = Path(base_file or settings.nats.USERS_BASE_FILE)
    self._users_file = Path(users_file or settings.nats.USERS_FILE)
    self._nc: NATSClient | None = None

  async def close(self) -> None:
    if self._nc is not None:
      await self._nc.close()
      self._nc = None

  # ── the file ───────────────────────────────────────────────────────

  def write(self, logins: Iterable[WorkerLogin]) -> bool:
    """Write the list; ``False`` when the file already says exactly this."""
    base = self._base_file.read_text(encoding="utf-8")
    if base.count(WORKERS_MARKER) != 1:
      raise NatsDirectoryError(
        f"{self._base_file} must contain the line '{WORKERS_MARKER}' exactly once"
      )
    entries = [render_worker_entry(login) for login in logins]
    text = base.replace(WORKERS_MARKER, "\n    ".join(entries))
    if self._users_file.exists() and self._read_users_file() == text:
      return False
    self._users_file.parent.mkdir(parents=True, exist_ok=True)
    # Replaced in one step: the server may start, and read it, at any moment.
    partial = self._users_file.with_suffix(".tmp")
    partial.write_text(text, encoding="utf-8", newline="\n")
    os.replace(partial, self._users_file)
    return True

  def _read_users_file(self) -> str | None:
    try:
      return self._users_file.read_text(encoding="utf-8")
    except UnicodeDecodeError:
      return None

  # ── the server ─────────────────────────────────────────────────────

  async def reload(self) -> None:
    """Make the server read the file again. Returns once it has applied it."""
    answer = await self._request("RELOAD")
    if answer.get("error"):
      reason = answer["error"].get("description", "no reason given")
      raise NatsDirectoryError(f"NATS refused the new login list: {reason}")

  async def connection_counts(self) -> Counter[str]:
    """Open connections per login name."""
    answer = await self._request(
      "CONNZ", {"auth": True, "limit": MAX_LISTED_CONNECTIONS}
    )
    connections = (answer.get("data") or {}).get("connections") or []
    return Counter(
      connection["authorized_user"]
      for connection in connections
      if connection.get("authorized_user")
    )

  async def _request(self, endpoint: str, body: dict | None = None) -> dict:
    payload = json.dumps(body).encode() if body else b""
    try:
      nc = await self._connection()
      # Asked every time rather than remembered: a restarted server has a new id.
      ping = await nc.request(
        "$SYS.REQ.SERVER.PING", b"", timeout=REQUEST_TIMEOUT_SECONDS
      )
      server_id = json.loads(ping.data)["server"]["id"]
      reply = await nc.request(
        f"$SYS.REQ.SERVER.{server_id}.{endpoint}",
        payload,
        timeout=REQUEST_TIMEOUT_SECONDS,
      )
      return json.loads(reply.data)
    except Exception as exc:
      raise NatsDirectoryError(
        f"NATS did not answer {endpoint}: {exc or type(exc).__name__}"
      ) from exc

  async def _connection(self) -> NATSClient:
    if self._nc is not None and self._nc.is_connected:
      return self._nc
    await self.close()
    self._nc = await nats_lib.connect(
      settings.nats_url,
      name=SYSTEM_CLIENT_NAME,
      user=SYSTEM_LOGIN,
      password=settings.nats.TOKEN,
      connect_timeout=CONNECT_TIMEOUT_SECONDS,
      # Reconnected by the next request instead: a caller is waiting for an
      # answer now, not for whenever the server is back.
      allow_reconnect=False,
      max_reconnect_attempts=1,
      reconnect_time_wait=0.2,
      error_cb=self._on_error,
    )
    return self._nc

  async def _on_error(self, exc: Exception) -> None:
    log.warning("NATS system connection: %s", exc)
