"""
app/services/broker_client.py — Thin async client over the Broker HTTP API.

The bot never touches the database or NATS directly; everything goes through
broker HTTP endpoints, authenticated with ``X-API-KEY``. A single shared
``httpx.AsyncClient`` is created per client instance at startup and closed on
shutdown. Methods return parsed JSON (dict/list) on success, or ``None`` when
the resource is missing / the call fails — handlers decide what to tell the
user.

``BrokerClient`` holds the shared HTTP plumbing (connection, request/response
handling, and the ``BASE_PATH`` + ``ENDPOINTS`` convention). Each subclass
sets ``BASE_PATH`` to the resource root it lives under and declares its
endpoint templates as a nested ``ENDPOINTS`` enum (subclassing ``Endpoint``);
methods build request paths via ``self._path(self.ENDPOINTS.X, **params)``
instead of hand-rolling f-strings.

``BrokerClientUser`` (``/v1/telegram/*``) and ``BrokerClientAdmin``
(``/v1/accounts``, ``/v1/{id}/trades``, ``/admin/*``) extend it with the
endpoint groups each audience actually needs, so new endpoints for one side
don't have to be reviewed against the other's surface.
"""

from __future__ import annotations

import re
from enum import StrEnum
from typing import Any, NamedTuple, Optional

import httpx

from app.logger import get_logger

log = get_logger(__name__)


class Endpoint(StrEnum):
  """Marker base for per-client endpoint enums (values are path templates)."""


class CleanStart(NamedTuple):
  """What came of asking the broker to start a clean run."""

  run: Optional[dict[str, Any]]
  #: Why there is no run: one is already going, Telegram is off, the broker
  #: could not be reached.
  reason: Optional[str] = None
  #: True when a run may have started all the same — the request reached the
  #: broker and only the answer went missing. A collapse cannot be undone, so
  #: that is never reported as nothing having happened.
  unsure: bool = False


class BrokerAnswer(NamedTuple):
  """What the broker said, including why it refused."""

  data: Optional[dict[str, Any]]
  #: Why there is no data, in words for the admin.
  reason: Optional[str] = None
  #: True when only the answer went missing: the change may have been made.
  unsure: bool = False


class PropAnswer(NamedTuple):
  """What came of asking a worker, through the broker, about its prop statistics."""

  data: Optional[dict[str, Any]]
  #: Why there is no data: the broker's own code (``PropErrorEnum`` over there),
  #: or one of the three below when it gave none.
  code: Optional[str] = None


# Nothing was asked of the worker:
BROKER_UNREACHABLE = "BROKER_UNREACHABLE"
BROKER_REFUSED = "BROKER_REFUSED"
# The request reached the broker and the answer went missing:
NO_ANSWER = "NO_ANSWER"


class TradesFile(NamedTuple):
  """An account's whole trade history, ready to be sent on."""

  name: str
  content: bytes
  count: int


class BrokerClient:
  """Shared HTTP plumbing for talking to the broker API."""

  BASE_PATH: str
  ENDPOINTS: type[Endpoint] = Endpoint

  def __init_subclass__(cls, **kwargs: Any) -> None:
    super().__init_subclass__(**kwargs)
    if not cls.__dict__.get("BASE_PATH"):
      raise TypeError(f"{cls.__name__} must declare a non-empty BASE_PATH")

  def __init__(
    self,
    base_url: str,
    api_key: str,
    api_prefix: str = "",
    timeout: float = 10.0,
    transport: httpx.AsyncBaseTransport | None = None,
  ) -> None:
    prefix = api_prefix.strip("/")
    self._prefix = f"/{prefix}" if prefix else ""
    self._client = httpx.AsyncClient(
      base_url=base_url.rstrip("/"),
      headers={"X-API-KEY": api_key},
      timeout=timeout,
      transport=transport,  # injected in tests; None = default network transport
    )
    self._closed = False

  async def aclose(self) -> None:
    """Close the underlying HTTP client (idempotent)."""
    if not self._closed:
      self._closed = True
      await self._client.aclose()

  def _url(self, path: str) -> str:
    """Prepend the optional broker API prefix to an absolute broker path."""
    return f"{self._prefix}{path}"

  def _path(self, endpoint: Endpoint, **params: Any) -> str:
    """Join ``BASE_PATH`` with an endpoint template, filling in ``{placeholders}``."""
    return f"{self.BASE_PATH}/{endpoint.format(**params)}"

  async def _request(
    self, method: str, path: str, **kwargs: Any
  ) -> Optional[httpx.Response]:
    try:
      resp = await self._client.request(method, self._url(path), **kwargs)
    except httpx.HTTPError as exc:
      log.error("Broker request %s %s failed: %s", method, path, exc)
      return None
    if resp.status_code == 404:
      return resp  # let caller distinguish "not found" from transport errors
    if resp.status_code >= 400:
      log.error(
        "Broker %s %s returned %s: %s", method, path, resp.status_code, resp.text
      )
      return None
    return resp

  @staticmethod
  def _json_or_none(resp: Optional[httpx.Response]) -> Optional[Any]:
    if resp is None or resp.status_code == 404:
      return None
    return resp.json()


class BrokerClientUser(BrokerClient):
  """Enduser-facing endpoints (``/v1/telegram/*``), scoped to the caller's account."""

  BASE_PATH = "/v1/telegram"

  class ENDPOINTS(Endpoint):
    LINK = "link"
    ACCOUNT = "{telegram_id}"
    ACCOUNTS = "{telegram_id}/accounts"
    SWITCH = "{telegram_id}/active-account"
    TRADES = "{telegram_id}/trades"
    TRADES_EXPORT = "{telegram_id}/trades/export"
    TRADE = "{telegram_id}/trades/{trade_id}"
    TRADE_EXIT = "{telegram_id}/trades/{trade_id}/exit"
    POSITIONS = "{telegram_id}/positions"
    FLAT = "{telegram_id}/commands/flat"
    PREVENT = "{telegram_id}/commands/prevent"
    MAX_OPEN_ORDERS = "{telegram_id}/settings/max-open-orders"
    RISK_LEVEL = "{telegram_id}/settings/risk-level"
    PROP_STATS = "{telegram_id}/prop-stats"
    PROP_STATS_RESET = "{telegram_id}/prop-stats/reset"
    UNLINK = "{telegram_id}/unlink"
    BROADCAST = "{telegram_id}/broadcast"
    BROADCAST_SUBSCRIBE = "{telegram_id}/broadcast/subscribe"
    BROADCAST_UNSUBSCRIBE = "{telegram_id}/broadcast/unsubscribe"
    BROADCAST_SUBSCRIBE_ALL = "{telegram_id}/broadcast/subscribe-all"
    BROADCAST_UNSUBSCRIBE_ALL = "{telegram_id}/broadcast/unsubscribe-all"
    SIGNAL = "{telegram_id}/signals/{signal_uxid}"

  # The broker waits up to 8 s for the worker, and an export grows with the
  # account. Giving up first would turn a clear answer into none.
  _SLOW_TIMEOUT = 20.0

  async def link(self, token: str, telegram_user_id: int) -> Optional[dict[str, Any]]:
    """Bind a Telegram user to an account via its link token (None if invalid)."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.LINK),
        json={"token": token, "telegram_user_id": telegram_user_id},
      )
    )

  async def resolve_account(
    self, telegram_user_id: int
  ) -> tuple[bool, Optional[dict[str, Any]]]:
    """``(answered, account)`` for the user's currently active account.

    ``get_account`` collapses "the broker says this user has no account" and
    "the broker couldn't be reached" into the same ``None``, which is all a
    handler needs — either way it has nothing to act on. Anything that *stores*
    the answer needs them apart: the command menu must not strip a linked
    user's commands because one call timed out (see services/menu.py).
    """
    resp = await self._request(
      "GET", self._path(self.ENDPOINTS.ACCOUNT, telegram_id=telegram_user_id)
    )
    if resp is None:
      return False, None
    if resp.status_code == 404:
      return True, None
    return True, resp.json()

  async def get_account(self, telegram_user_id: int) -> Optional[dict[str, Any]]:
    """Return the Telegram user's currently active account, or None if unbound."""
    _, account = await self.resolve_account(telegram_user_id)
    return account

  async def find_signal(
    self, telegram_user_id: int, signal_uxid: str
  ) -> tuple[bool, Optional[dict[str, Any]]]:
    """``(answered, trade)`` for one trade, looked up by its signal id.

    Kept apart like :meth:`resolve_account`'s pair, because the two are told to
    the user differently: an id nobody recognises is a typo to fix, a broker
    that did not answer is a command to run again. A 404 also covers an
    unlinked caller, which is what every other endpoint here answers too.
    """
    resp = await self._request(
      "GET",
      self._path(
        self.ENDPOINTS.SIGNAL,
        telegram_id=telegram_user_id,
        signal_uxid=signal_uxid,
      ),
    )
    if resp is None:
      return False, None
    if resp.status_code == 404:
      return True, None
    return True, resp.json()

  async def list_accounts(
    self, telegram_user_id: int
  ) -> Optional[list[dict[str, Any]]]:
    """Return every account linked to a Telegram user (empty list if none)."""
    return self._json_or_none(
      await self._request(
        "GET", self._path(self.ENDPOINTS.ACCOUNTS, telegram_id=telegram_user_id)
      )
    )

  async def switch_account(
    self, telegram_user_id: int, account_id: str
  ) -> Optional[dict[str, Any]]:
    """Set which of the user's linked accounts is active. None if the
    account_id doesn't exist or isn't linked to this Telegram user."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.SWITCH, telegram_id=telegram_user_id),
        json={"account_id": account_id},
      )
    )

  async def list_trades(
    self, telegram_user_id: int, limit: int = 5, offset: int = 0
  ) -> Optional[dict[str, Any]]:
    """Return a page of trades for the user's account."""
    return self._json_or_none(
      await self._request(
        "GET",
        self._path(self.ENDPOINTS.TRADES, telegram_id=telegram_user_id),
        params={"limit": limit, "offset": offset},
      )
    )

  async def export_trades(self, telegram_user_id: int) -> Optional[TradesFile]:
    """Every trade of the user's account as a CSV file, or None on failure.

    The broker names the file after the account it read, which a ``/switch``
    meanwhile may have changed."""
    resp = await self._request(
      "GET",
      self._path(self.ENDPOINTS.TRADES_EXPORT, telegram_id=telegram_user_id),
      timeout=self._SLOW_TIMEOUT,
    )
    if resp is None or resp.status_code == 404:
      return None
    name = re.search(r'filename="([^"]+)"', resp.headers.get("Content-Disposition", ""))
    return TradesFile(
      name=name.group(1) if name else "trades.csv",
      content=resp.content,
      count=int(resp.headers["X-Trade-Count"]),
    )

  async def _ask_worker(
    self, method: str, endpoint: Endpoint, telegram_user_id: int, **kwargs: Any
  ) -> PropAnswer:
    path = self._path(endpoint, telegram_id=telegram_user_id)
    try:
      resp = await self._client.request(
        method, self._url(path), timeout=self._SLOW_TIMEOUT, **kwargs
      )
      payload = resp.json()
    except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
      log.error("Broker request %s %s never connected: %s", method, path, exc)
      return PropAnswer(None, BROKER_UNREACHABLE)
    except (httpx.HTTPError, ValueError) as exc:
      log.error("Broker request %s %s failed: %s", method, path, exc)
      return PropAnswer(None, NO_ANSWER)
    if resp.status_code < 400:
      return PropAnswer(payload)
    detail = payload.get("detail") if isinstance(payload, dict) else None
    code = detail.get("code") if isinstance(detail, dict) else None
    log.warning("Broker %s %s returned %s: %s", method, path, resp.status_code, detail)
    if code is None:
      # A crash may have come after the worker was asked; any other refusal
      # without a code is from before that.
      code = NO_ANSWER if resp.status_code == 500 else BROKER_REFUSED
    return PropAnswer(None, str(code))

  async def get_prop_stats(self, telegram_user_id: int) -> PropAnswer:
    """The prop statistics of the user's account, as its worker has them now."""
    return await self._ask_worker("GET", self.ENDPOINTS.PROP_STATS, telegram_user_id)

  async def reset_prop_stats(
    self, telegram_user_id: int, account_uuid: str
  ) -> PropAnswer:
    """Delete the prop statistics of the user's account. Cannot be undone.

    Refused when *account_uuid* is no longer the active account."""
    return await self._ask_worker(
      "POST",
      self.ENDPOINTS.PROP_STATS_RESET,
      telegram_user_id,
      json={"account_id": account_uuid},
    )

  async def list_open_positions(
    self, telegram_user_id: int
  ) -> Optional[dict[str, Any]]:
    """Return the user's currently open positions
    (``{"count": int, "data": [...]}``), or None on failure."""
    return self._json_or_none(
      await self._request(
        "GET", self._path(self.ENDPOINTS.POSITIONS, telegram_id=telegram_user_id)
      )
    )

  async def get_trade(
    self, telegram_user_id: int, trade_id: str
  ) -> Optional[dict[str, Any]]:
    """One trade the user owns, or None when it isn't theirs / doesn't exist.

    Scoped against every account linked to the caller, not just the active
    one — a trade card outlives an account switch.
    """
    return self._json_or_none(
      await self._request(
        "GET",
        self._path(
          self.ENDPOINTS.TRADE, telegram_id=telegram_user_id, trade_id=trade_id
        ),
      )
    )

  async def exit_trade(
    self, telegram_user_id: int, trade_id: str
  ) -> Optional[dict[str, Any]]:
    """Close one specific trade (FLAT scoped to its strategy + symbol).

    None covers every failure the caller can't act on differently, including
    the 409 the broker answers when the trade has closed in the meantime — the
    card is refreshed either way, which is what tells the user what happened.
    """
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(
          self.ENDPOINTS.TRADE_EXIT, telegram_id=telegram_user_id, trade_id=trade_id
        ),
      )
    )

  async def flat(
    self,
    telegram_user_id: int,
    symbol: Optional[str] = None,
    strategy: Optional[str] = None,
  ) -> Optional[dict[str, Any]]:
    """Close positions for the user's account."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.FLAT, telegram_id=telegram_user_id),
        json={"symbol": symbol, "strategy": strategy},
      )
    )

  async def prevent(
    self, telegram_user_id: int, enabled: bool = True
  ) -> Optional[dict[str, Any]]:
    """Block (enabled=True) or allow (enabled=False) new entries."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.PREVENT, telegram_id=telegram_user_id),
        json={"enabled": enabled},
      )
    )

  async def get_max_open_orders(
    self, telegram_user_id: int
  ) -> Optional[dict[str, Any]]:
    """The open-position cap in force for the user's active account.

    Carries ``source`` ("account" or "global") and ``global_max_open_orders``
    alongside the effective value, so the bot can say whether the number is the
    user's own or inherited without a second call.
    """
    return self._json_or_none(
      await self._request(
        "GET", self._path(self.ENDPOINTS.MAX_OPEN_ORDERS, telegram_id=telegram_user_id)
      )
    )

  async def set_max_open_orders(
    self, telegram_user_id: int, max_open_orders: Optional[int]
  ) -> Optional[dict[str, Any]]:
    """Set the user's own cap, or clear it with ``None`` to inherit the global
    default. ``0`` is a real value — it turns the cap off."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.MAX_OPEN_ORDERS, telegram_id=telegram_user_id),
        json={"max_open_orders": max_open_orders},
      )
    )

  async def get_risk_level(self, telegram_user_id: int) -> Optional[dict[str, Any]]:
    """The risk level of the user's active account; ``0`` is the default."""
    return self._json_or_none(
      await self._request(
        "GET", self._path(self.ENDPOINTS.RISK_LEVEL, telegram_id=telegram_user_id)
      )
    )

  async def set_risk_level(
    self, telegram_user_id: int, risk_level: int, account_uuid: str
  ) -> Optional[dict[str, Any]]:
    """Set the risk level of the user's active account, ``0`` for the default.

    Fails when that is no longer the account *account_uuid*."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.RISK_LEVEL, telegram_id=telegram_user_id),
        json={"risk_level": risk_level, "account_id": account_uuid},
      )
    )

  async def unlink(self, telegram_user_id: int) -> bool:
    """Clear the user's account binding. Returns True on success."""
    resp = await self._request(
      "POST", self._path(self.ENDPOINTS.UNLINK, telegram_id=telegram_user_id)
    )
    return resp is not None and resp.status_code < 400

  async def get_broadcast_subscription(
    self, telegram_user_id: int
  ) -> Optional[dict[str, Any]]:
    """Whether the user is opted in to live trade-card DMs for their *active*
    account (``{"subscribed": bool, "account_id", "market", "gateway"}``), or
    None on failure."""
    return self._json_or_none(
      await self._request(
        "GET", self._path(self.ENDPOINTS.BROADCAST, telegram_id=telegram_user_id)
      )
    )

  async def subscribe_broadcast(
    self, telegram_user_id: int
  ) -> Optional[dict[str, Any]]:
    """Opt the user in to live trade-card DMs for their *active* account. The
    reply names the account the broker applied it to."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.BROADCAST_SUBSCRIBE, telegram_id=telegram_user_id),
      )
    )

  async def unsubscribe_broadcast(
    self, telegram_user_id: int
  ) -> Optional[dict[str, Any]]:
    """Opt the user out of live trade-card DMs for their *active* account. The
    reply names the account the broker applied it to."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.BROADCAST_UNSUBSCRIBE, telegram_id=telegram_user_id),
      )
    )

  async def subscribe_all_broadcast(
    self, telegram_user_id: int
  ) -> Optional[dict[str, Any]]:
    """Opt the user in to live trade-card DMs for **every** account they hold
    (``{"subscribed": True, "accounts": n}``), or None on failure — including a
    user with no linked account, which the broker answers with 404."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(
          self.ENDPOINTS.BROADCAST_SUBSCRIBE_ALL, telegram_id=telegram_user_id
        ),
      )
    )

  async def unsubscribe_all_broadcast(
    self, telegram_user_id: int
  ) -> Optional[dict[str, Any]]:
    """Opt the user out of live trade-card DMs for every account they hold.
    Same reply shape and failure contract as :meth:`subscribe_all_broadcast`."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(
          self.ENDPOINTS.BROADCAST_UNSUBSCRIBE_ALL, telegram_id=telegram_user_id
        ),
      )
    )


class BrokerClientAdmin(BrokerClient):
  """Admin endpoints, reusing the broker's existing management API.

  ``BASE_PATH`` covers the ``/admin/*`` endpoints. ``admin_list_accounts`` and
  ``admin_list_trades`` live under ``/v1/*`` instead (they reuse the broker's
  general account/trade endpoints, unscoped to a caller), so they address
  those paths directly rather than through ``BASE_PATH``/``ENDPOINTS``.
  """

  BASE_PATH = "/admin"

  class ENDPOINTS(Endpoint):
    ACCOUNTS = "accounts"
    FLAT = "flat"
    STRATEGIES = "strategies"
    ROTATE_TOKEN = "accounts/{account_uuid}/link-token/rotate"
    LINK_TELEGRAM = "accounts/{account_uuid}/link-telegram"
    SETTINGS = "settings"
    SETTINGS_TOGGLE = "settings/{slug}"
    NOTIFICATION_TIMEZONE = "settings/notification-timezone"
    STRATEGY_MAGIC_MAP = "settings/strategy-magic-map"
    CRYPTO_ALLOWED_SYMBOL = "settings/crypto-allowed-symbol"
    CRYPTO_MAX_LEVERAGE = "settings/crypto-max-leverage"
    MAX_OPEN_ORDERS = "settings/max-open-orders"
    PUBLIC_BROADCAST_CHAT_IDS = "settings/public-broadcast-chat-ids"
    PRIVATE_REPLY_NOTIFY = "settings/private-reply-notify"
    PUBLIC_REPLY_NOTIFY = "settings/public-reply-notify"
    PUBLIC_REPLY_TTL = "settings/public-reply-ttl"
    CLOSED_MESSAGE_EXPIRY = "settings/closed-message-expiry"
    CLOSED_MESSAGE_TTL = "settings/closed-message-ttl"
    BROADCAST_MESSAGES = "broadcast-messages"
    BROADCAST_MESSAGES_CLEAN = "broadcast-messages/clean"
    BROADCAST_SIGNAL = "broadcast-messages/{signal_uxid}"
    WORKER_KEYS = "worker-keys"
    WORKER_KEYS_MATCH = "worker-keys/match"
    WORKER_KEYS_REVOKE = "worker-keys/revoke"
    WORKER_STRATEGIES = "worker-keys/{name}/strategies"

  async def admin_list_accounts(self) -> Optional[list[dict[str, Any]]]:
    """All trading accounts (includes link_token + linked_user_ids)."""
    return self._json_or_none(await self._request("GET", "/v1/accounts"))

  async def admin_create_account(
    self,
    account_id: str,
    market: str,
    gateway: str,
    account_name: Optional[str] = None,
  ) -> Optional[dict[str, Any]]:
    """Manually register a new account. None on failure (already exists,
    invalid market/gateway pair, or a transport error — the broker's error
    response is logged in ``_request``)."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.ACCOUNTS),
        json={
          "account_id": account_id,
          "market": market,
          "gateway": gateway,
          "account_name": account_name,
        },
      )
    )

  async def admin_list_trades(
    self, account_id: str, limit: int = 5, offset: int = 0
  ) -> Optional[dict[str, Any]]:
    """Trades for any account (admin — not scoped to the caller)."""
    return self._json_or_none(
      await self._request(
        "GET",
        f"/v1/{account_id}/trades",
        params={"limit": limit, "offset": offset},
      )
    )

  async def admin_flat(
    self,
    strategy: Optional[str] = None,
    symbol: Optional[str] = None,
    account_id: Optional[str] = None,
    market: Optional[str] = None,
    gateway: Optional[str] = None,
  ) -> Optional[dict[str, Any]]:
    """Publish a FLAT directive (all fields None = flat everything).

    The broker requires market + gateway together with account_id (422
    otherwise) — account_id alone no longer identifies a single account.
    """
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.FLAT),
        json={
          "strategy": strategy,
          "symbol": symbol,
          "account_id": account_id,
          "market": market,
          "gateway": gateway,
        },
      )
    )

  async def admin_list_strategies(self) -> Optional[list[str]]:
    """Distinct strategy names the broker has ever seen on a trade,
    alphabetically. Powers the admin FLAT strategy picker."""
    return self._json_or_none(
      await self._request("GET", self._path(self.ENDPOINTS.STRATEGIES))
    )

  async def admin_rotate_token(self, account_uuid: str) -> Optional[dict[str, Any]]:
    """Rotate the Telegram link token of an account (by its row UUID); returns
    the new token with the account's id, market and gateway.

    Rotating also unlinks every Telegram user currently bound to the account
    (broker-side), so the new token is the only way back in."""
    return self._json_or_none(
      await self._request(
        "POST", self._path(self.ENDPOINTS.ROTATE_TOKEN, account_uuid=account_uuid)
      )
    )

  async def admin_link_telegram(
    self, account_uuid: str, telegram_user_id: int
  ) -> Optional[dict[str, Any]]:
    """Admin-bind a Telegram user to an account (by its row UUID), bypassing the
    token flow. Returns the account (with linked_user_ids), or None on failure /
    unknown account."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.LINK_TELEGRAM, account_uuid=account_uuid),
        json={"telegram_user_id": telegram_user_id},
      )
    )

  # The broker may have to wait for the NATS server before it answers, longer
  # than the default timeout allows.
  _ANSWER_TIMEOUT = 20.0

  async def _ask(
    self, method: str, endpoint: Endpoint, body: Optional[dict] = None, **params: Any
  ) -> BrokerAnswer:
    path = self._path(endpoint, **params)
    try:
      resp = await self._client.request(
        method, self._url(path), json=body, timeout=self._ANSWER_TIMEOUT
      )
      payload = resp.json()
    except (httpx.HTTPError, ValueError) as exc:
      log.error("Broker request %s %s failed: %s", method, path, exc)
      return BrokerAnswer(None, "no answer from the broker", unsure=True)
    if resp.status_code < 400:
      return BrokerAnswer(payload)
    detail = payload.get("detail") if isinstance(payload, dict) else None
    reason = detail if isinstance(detail, str) else f"error {resp.status_code}"
    log.error("Broker %s %s returned %s: %s", method, path, resp.status_code, reason)
    return BrokerAnswer(None, reason)

  # ── Worker keys ─────────────────────────────────────────────────────

  async def list_workers(self) -> BrokerAnswer:
    return await self._ask("GET", self.ENDPOINTS.WORKER_KEYS)

  async def match_workers(self, selector: str) -> BrokerAnswer:
    """Workers by name, full key, its last 4 characters, or ``all``."""
    return await self._ask(
      "POST", self.ENDPOINTS.WORKER_KEYS_MATCH, {"selector": selector}
    )

  async def issue_worker_key(
    self, name: str, strategies: Optional[list[str]]
  ) -> BrokerAnswer:
    """*strategies* ``None`` is every strategy, ``[]`` is none."""
    return await self._ask(
      "POST", self.ENDPOINTS.WORKER_KEYS, {"name": name, "strategies": strategies}
    )

  async def set_worker_strategies(
    self, name: str, strategies: Optional[list[str]]
  ) -> BrokerAnswer:
    return await self._ask(
      "PUT", self.ENDPOINTS.WORKER_STRATEGIES, {"strategies": strategies}, name=name
    )

  async def revoke_workers(self, ids: list[str]) -> BrokerAnswer:
    return await self._ask("POST", self.ENDPOINTS.WORKER_KEYS_REVOKE, {"ids": ids})

  async def admin_get_settings(self) -> Optional[list[dict[str, Any]]]:
    """Current state of the broker toggle settings."""
    return self._json_or_none(
      await self._request("GET", self._path(self.ENDPOINTS.SETTINGS))
    )

  async def admin_toggle_setting(self, slug: str) -> Optional[dict[str, Any]]:
    """Toggle a broker setting (slug: block-signal, silent-signal, include-signal-raw)."""
    return self._json_or_none(
      await self._request("POST", self._path(self.ENDPOINTS.SETTINGS_TOGGLE, slug=slug))
    )

  async def get_notification_timezone(self) -> Optional[dict[str, Any]]:
    """The broker's configured display timezone (``{"setting": ..., "value": "7"}``,
    a UTC offset in hours). None on failure — callers fall back to the same
    default the broker itself uses."""
    return self._json_or_none(
      await self._request("GET", self._path(self.ENDPOINTS.NOTIFICATION_TIMEZONE))
    )

  async def get_strategy_magic_map(self) -> Optional[dict[str, Any]]:
    """The strategy → magic-number map as stored JSON text
    (``{"setting": "strategy_magic_map", "value": "{...}"}``). None on failure."""
    return self._json_or_none(
      await self._request("GET", self._path(self.ENDPOINTS.STRATEGY_MAGIC_MAP))
    )

  async def set_strategy_magic_map(self, magic_map: dict[str, int]) -> BrokerAnswer:
    """Replace the strategy → magic-number map. The data is the stored value; a
    refusal says which number is still in use."""
    return await self._ask(
      "POST", self.ENDPOINTS.STRATEGY_MAGIC_MAP, {"magic_map": magic_map}
    )

  async def get_crypto_allowed_symbol(self) -> Optional[dict[str, Any]]:
    """Current ``crypto_allowed_symbol`` value (comma-separated symbol list,
    empty string when unset)."""
    return self._json_or_none(
      await self._request("GET", self._path(self.ENDPOINTS.CRYPTO_ALLOWED_SYMBOL))
    )

  async def set_crypto_allowed_symbol(
    self, symbols: list[str]
  ) -> Optional[dict[str, Any]]:
    """Set ``crypto_allowed_symbol``; broker normalises + pushes to workers."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.CRYPTO_ALLOWED_SYMBOL),
        json={"symbols": symbols},
      )
    )

  async def get_crypto_max_leverage(self) -> Optional[dict[str, Any]]:
    """Current ``crypto_max_leverage`` value (numeric string, empty when unset)."""
    return self._json_or_none(
      await self._request("GET", self._path(self.ENDPOINTS.CRYPTO_MAX_LEVERAGE))
    )

  async def set_crypto_max_leverage(
    self, default_leverage: int
  ) -> Optional[dict[str, Any]]:
    """Set ``crypto_max_leverage`` (positive integer) and push to workers."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.CRYPTO_MAX_LEVERAGE),
        json={"default_leverage": default_leverage},
      )
    )

  async def get_max_open_orders(self) -> Optional[dict[str, Any]]:
    """Current broker-wide ``max_open_orders`` default (numeric string; the
    broker reports the fallback rather than an empty value when unset)."""
    return self._json_or_none(
      await self._request("GET", self._path(self.ENDPOINTS.MAX_OPEN_ORDERS))
    )

  async def set_max_open_orders(self, max_open_orders: int) -> Optional[dict[str, Any]]:
    """Set the broker-wide ``max_open_orders`` default (0 or more, 0 disables
    the cap) and push the resolved settings to every worker."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.MAX_OPEN_ORDERS),
        json={"max_open_orders": max_open_orders},
      )
    )

  async def get_public_broadcast_chat_ids(self) -> Optional[dict[str, Any]]:
    """Current ``public_broadcast_chat_ids`` value (comma-separated chat ids,
    empty string when the public broadcast is off)."""
    return self._json_or_none(
      await self._request("GET", self._path(self.ENDPOINTS.PUBLIC_BROADCAST_CHAT_IDS))
    )

  async def set_public_broadcast_chat_ids(
    self, chat_ids: list[str]
  ) -> Optional[dict[str, Any]]:
    """Replace the public broadcast chats; an empty list turns them off. The
    broker normalises (trim/dedup) so there is one validation path."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.PUBLIC_BROADCAST_CHAT_IDS),
        json={"chat_ids": chat_ids},
      )
    )

  async def get_private_reply_notify(self) -> Optional[dict[str, Any]]:
    """Whether private broadcast events currently get a reply notice under
    the cycle's message (unset on the broker side = enabled)."""
    return self._json_or_none(
      await self._request("GET", self._path(self.ENDPOINTS.PRIVATE_REPLY_NOTIFY))
    )

  async def set_private_reply_notify(self, enabled: bool) -> Optional[dict[str, Any]]:
    """Enable/disable the reply notice for private broadcast events."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.PRIVATE_REPLY_NOTIFY),
        json={"enabled": enabled},
      )
    )

  async def get_closed_message_expiry(self) -> Optional[dict[str, Any]]:
    """GET /admin/settings/closed-message-expiry — whether the broadcast message
    of a closed trade is cut down to one line after its TTL."""
    return self._json_or_none(
      await self._request("GET", self._path(self.ENDPOINTS.CLOSED_MESSAGE_EXPIRY))
    )

  async def set_closed_message_expiry(self, enabled: bool) -> Optional[dict[str, Any]]:
    """POST /admin/settings/closed-message-expiry."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.CLOSED_MESSAGE_EXPIRY),
        json={"enabled": enabled},
      )
    )

  async def get_public_reply_ttl(self) -> Optional[dict[str, Any]]:
    """GET /admin/settings/public-reply-ttl — seconds a reply notice stays in
    the public chats, 0 when it is never deleted."""
    return self._json_or_none(
      await self._request("GET", self._path(self.ENDPOINTS.PUBLIC_REPLY_TTL))
    )

  async def set_public_reply_ttl(self, seconds: int) -> Optional[dict[str, Any]]:
    """POST /admin/settings/public-reply-ttl."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.PUBLIC_REPLY_TTL),
        json={"seconds": seconds},
      )
    )

  async def get_closed_message_ttl(self) -> Optional[dict[str, Any]]:
    """GET /admin/settings/closed-message-ttl — seconds a closed message keeps
    its body."""
    return self._json_or_none(
      await self._request("GET", self._path(self.ENDPOINTS.CLOSED_MESSAGE_TTL))
    )

  async def set_closed_message_ttl(self, seconds: int) -> Optional[dict[str, Any]]:
    """POST /admin/settings/closed-message-ttl."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.CLOSED_MESSAGE_TTL),
        json={"seconds": seconds},
      )
    )

  async def get_broadcast_messages(self) -> Optional[dict[str, Any]]:
    """GET /admin/broadcast-messages — how many signal messages still show a
    whole trade per scope, and how the latest clean run is doing."""
    return self._json_or_none(
      await self._request("GET", self._path(self.ENDPOINTS.BROADCAST_MESSAGES))
    )

  async def find_broadcast_signal(
    self, signal_uxid: str
  ) -> tuple[bool, Optional[dict[str, Any]]]:
    """``(answered, trade)`` for GET /admin/broadcast-messages/{signal_uxid}.

    The two are kept apart because the operator is told different things: an id
    nobody recognises is a typo to fix, while a broker that did not answer is a
    command to run again in a moment.
    """
    resp = await self._request(
      "GET", self._path(self.ENDPOINTS.BROADCAST_SIGNAL, signal_uxid=signal_uxid)
    )
    if resp is None:
      return False, None
    if resp.status_code == 404:
      return True, None
    return True, resp.json()

  async def start_broadcast_clean(
    self, scope: str, created_before: Optional[str] = None
  ) -> CleanStart:
    """POST /admin/broadcast-messages/clean — the run, or why there is none.

    *created_before* is the ``counted_at`` of the overview the operator was
    shown, so the run covers what was counted there and nothing broadcast
    since.

    Not through ``_request``, which folds every refusal into ``None``, for two
    reasons. A 409 says whether a run is already going or Telegram is off, and
    the admin needs to know which. And a request that reached the broker but
    whose answer did not must not be reported as a run that never started: the
    editing may be under way, and it cannot be undone.
    """
    path = self._url(self._path(self.ENDPOINTS.BROADCAST_MESSAGES_CLEAN))
    payload: dict[str, Any] = {"scope": scope}
    if created_before:
      payload["created_before"] = created_before
    try:
      resp = await self._client.post(path, json=payload)
    except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
      log.error("Broker request POST %s never connected: %s", path, exc)
      return CleanStart(None, "the broker could not be reached")
    except httpx.HTTPError as exc:
      # It went out; only the answer is missing — a read timeout, a connection
      # dropped mid-reply. The broker may well be editing right now.
      log.error("Broker request POST %s got no answer: %s", path, exc)
      return CleanStart(None, "the broker did not answer in time", unsure=True)
    if resp.status_code < 400:
      return CleanStart(resp.json())
    log.error("Broker POST %s returned %s: %s", path, resp.status_code, resp.text)
    if resp.status_code == 409:
      return CleanStart(None, str(resp.json().get("detail") or "the broker refused"))
    return CleanStart(None, f"the broker answered {resp.status_code}")

  async def get_public_reply_notify(self) -> Optional[dict[str, Any]]:
    """Whether public broadcast events currently get a reply notice under
    the cycle's message (unset on the broker side = enabled)."""
    return self._json_or_none(
      await self._request("GET", self._path(self.ENDPOINTS.PUBLIC_REPLY_NOTIFY))
    )

  async def set_public_reply_notify(self, enabled: bool) -> Optional[dict[str, Any]]:
    """Enable/disable the reply notice for public broadcast events."""
    return self._json_or_none(
      await self._request(
        "POST",
        self._path(self.ENDPOINTS.PUBLIC_REPLY_NOTIFY),
        json={"enabled": enabled},
      )
    )
