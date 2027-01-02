"""End-to-end-ish tests for the HTTP layer using FastAPI's TestClient.

The app is assembled from the real routers but every infrastructure
dependency (repositories, publisher, notifier, signal service) is replaced
with an in-memory fake via ``dependency_overrides`` so no DB/NATS is needed.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from broker.app import install_webhook_connection_close
from broker.constants import (
  CLOSED_MESSAGE_EXPIRY_KEY,
  CLOSED_MESSAGE_TTL_KEY,
  PUBLIC_REPLY_TTL_KEY,
  CRYPTO_ALLOWED_SYMBOL_KEY,
  CRYPTO_MAX_LEVERAGE_KEY,
  DEFAULT_MAX_OPEN_ORDERS,
  MAX_OPEN_ORDERS_KEY,
  NOTIFICATION_TIMEZONE_KEY,
  PRIVATE_REPLY_NOTIFY_KEY,
  PUBLIC_BROADCAST_CHAT_IDS_KEY,
  PUBLIC_REPLY_NOTIFY_KEY,
  SIGNAL_BLOCKED,
  STRATEGY_MAGIC_MAP_KEY,
)
from broker.db.models import Account, Trade
from broker.interfaces.db_protocol import TelegramMessageCount
from broker.providers import (
  get_account_repository,
  get_admin_notifier,
  get_broadcast_cleaner,
  get_broadcast_message_repository,
  get_publisher,
  get_setting_repository,
  get_signal_broadcaster,
  get_signal_lookup,
  get_signal_service,
  get_trade_repository,
  get_worker_key_service,
)
from broker.router import get_core_router
from broker.schemas.trade_schema import TradeStatusEnum
from broker.schemas.account_schema import (
  AccountLinkSummary,
  MarketTypeEnum,
  compose_worker_id,
)
from broker.schemas.core import (
  BroadcastAudienceEnum,
  BroadcastCleanRunStateEnum,
  BroadcastCleanScopeEnum,
  BroadcastStatusEnum,
  BroadcastTelegramStateEnum,
  SignalActionEnum,
)
from broker.schemas.publisher_schema import SystemActionEnum
from broker.security.ensure_api_key import ensure_api_key
from broker.services.broadcast_clean_service import (
  CleanInProgressError,
  CleanRun,
  CleanUnavailableError,
)
from broker.services.signal_lookup_service import SignalChatCopy, SignalLookup
from tests.worker_key_fakes import World

API_KEY = "test-api-key"


# ── Fakes ───────────────────────────────────────────────────────────


class FakeSignalService:
  def __init__(self):
    self.calls = []

  async def enqueue(self, payload):
    self.calls.append(payload)
    return {
      "status": "queued",
      "timestamp": payload.timestamp.isoformat(),
    }


class FakeSettingRepo:
  def __init__(self):
    self.values = {}
    self.fail_set = False
    self.fail_reads = False

  async def get(self, key):
    return self.values.get(key)

  async def get_strict(self, key):
    if self.fail_reads:
      raise ConnectionError("database unavailable")
    return self.values.get(key)

  async def get_many(self, keys):
    return {k: v for k, v in self.values.items() if k in keys and v is not None}

  async def set(self, key, value):
    if self.fail_set:
      return False
    self.values[key] = value
    return True


class FakeBroadcastMessageRepo:
  def __init__(self):
    self.ttls = []
    self.rescheduled = 8

  async def reschedule_expiry(self, *, ttl_seconds):
    self.ttls.append(ttl_seconds)
    return self.rescheduled


class FakeNotifier:
  def __init__(self):
    self.messages = []

  async def send_message(self, message_text):
    self.messages.append(message_text)


class FakeBroadcaster:
  """Records the operator FLATs an endpoint hands to the broadcast writer."""

  def __init__(self):
    self.admin_flats = []
    self.signals_without_workers = 0
    self.counted_scopes = []

  async def count_signals_without_workers(self, **scope):
    self.counted_scopes.append(scope)
    return self.signals_without_workers

  async def broadcast(self, payload, **kwargs):
    raise AssertionError("an endpoint never broadcasts a signal")

  async def record_admin_flat(self, **kwargs):
    self.admin_flats.append(kwargs)
    return 1


class FakePublisher:
  def __init__(self):
    self.admin_signals = []
    self.system_signals = []
    self.settings_updates = []

  async def publish_admin_signal(self, **kwargs):
    self.admin_signals.append(kwargs)

  async def publish_system_signal(self, **kwargs):
    self.system_signals.append(kwargs)

  async def publish_system_settings_update(self, **kwargs):
    self.settings_updates.append(kwargs)


class FakeAccountRepo:
  def __init__(self, accounts):
    self.accounts = list(accounts)
    # account id -> summary, standing in for account_link_tokens +
    # account_bot_links. Every account gets a token on creation, as the real
    # repository does.
    self.summaries: dict[uuid.UUID, AccountLinkSummary] = {
      a.id: AccountLinkSummary(link_token=uuid.uuid4()) for a in self.accounts
    }
    # Flipped by the test that checks a failed settings write fails the command.
    self.fail_update_settings = False

  async def get_all(self):
    return self.accounts

  async def get_link_summaries(self, account_ids, platform=None):
    return {aid: self.summaries[aid] for aid in account_ids if aid in self.summaries}

  async def get_by_market(self, market):
    return [a for a in self.accounts if a.market == market]

  async def get_settings(self, account_id, market, gateway):
    for account in self.accounts:
      if (account.account_id, account.market, account.gateway) == (
        account_id,
        market,
        gateway,
      ):
        return dict(account.settings or {})
    return {}

  async def update_settings(self, account_uuid, patch):
    for account in self.accounts:
      if account.id == account_uuid:
        if self.fail_update_settings:
          return None
        merged = dict(account.settings or {})
        merged.update(patch)
        account.settings = merged
        return merged
    return None

  async def create_account(self, account_id, market, gateway, account_name=None):
    # account_id alone isn't unique — only the full (market, gateway, account_id)
    # triple is (see uq_accounts_market_gateway_account_id).
    if any(
      a.account_id == account_id and a.market == market and a.gateway == gateway
      for a in self.accounts
    ):
      return None
    account = _make_account(
      account_id=account_id, account_name=account_name, market=market, gateway=gateway
    )
    self.accounts.append(account)
    self.summaries[account.id] = AccountLinkSummary(link_token=uuid.uuid4())
    return account


class FakeTradeRepo:
  def __init__(self, trades, total, strategies=None):
    self._trades = trades
    self._total = total
    self._strategies = list(strategies) if strategies is not None else []
    self.list_kwargs = None
    self.open_magics: dict[str, set[str]] = {}

  async def list_open_magics(self):
    return self.open_magics

  async def list_by_account(self, account_id, *, limit, offset, order, order_by):
    self.list_kwargs = dict(
      account_id=account_id, limit=limit, offset=offset, order=order, order_by=order_by
    )
    return self._trades

  async def count_by_account(self, account_id):
    return self._total

  async def list_distinct_strategies(self):
    return list(self._strategies)


def _make_account(
  *,
  account_id="acc-1",
  account_name="Main",
  market=MarketTypeEnum.FOREX,
  gateway=None,
  settings=None,
) -> Account:
  return Account(
    id=uuid.uuid4(),
    account_id=account_id,
    account_name=account_name,
    account_balance=1000.0,
    market=market,
    gateway=gateway,
    settings=settings if settings is not None else {},
    last_activity_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
    createdAt=datetime(2026, 1, 1, tzinfo=timezone.utc),
    updatedAt=datetime(2026, 1, 1, tzinfo=timezone.utc),
  )


def _make_trade() -> Trade:
  return Trade(
    id=uuid.uuid4(),
    account_id="acc-1",
    account_leverage=100,
    account_balance_init=1000.0,
    account_balance=1010.0,
    ref_id="r-1",
    comment=None,
    gateway_return_code=0,
    strategy="strat",
    strategy_code="LONG|sig",
    symbol="XAUUSD",
    action=SignalActionEnum.LONG,
    price=100.0,
    quantity=1.0,
    sl=95.0,
    tp1=110.0,
    tp2=120.0,
    is_running=True,
    risk_percent=1.0,
    status=TradeStatusEnum.OPENED,
    reject_reason=None,
    createdAt=datetime(2026, 1, 1, tzinfo=timezone.utc),
    updatedAt=datetime(2026, 1, 1, tzinfo=timezone.utc),
  )


# ── Fixtures ────────────────────────────────────────────────────────


@pytest.fixture
def ctx():
  """Build an app with all infra dependencies overridden by fakes."""
  app = FastAPI()
  install_webhook_connection_close(app)
  app.include_router(get_core_router())

  signal_service = FakeSignalService()
  setting_repo = FakeSettingRepo()
  notifier = FakeNotifier()
  publisher = FakePublisher()
  account_repo = FakeAccountRepo([_make_account()])
  trade_repo = FakeTradeRepo(
    [_make_trade()], total=1, strategies=["strat_a", "strat_b"]
  )

  app.dependency_overrides[get_signal_service] = lambda: signal_service
  app.dependency_overrides[get_setting_repository] = lambda: setting_repo
  app.dependency_overrides[get_admin_notifier] = lambda: notifier
  app.dependency_overrides[get_publisher] = lambda: publisher
  app.dependency_overrides[get_account_repository] = lambda: account_repo
  app.dependency_overrides[get_trade_repository] = lambda: trade_repo
  broadcast_repo = FakeBroadcastMessageRepo()
  app.dependency_overrides[get_broadcast_message_repository] = lambda: broadcast_repo
  broadcaster = FakeBroadcaster()
  app.dependency_overrides[get_signal_broadcaster] = lambda: broadcaster
  app.dependency_overrides[ensure_api_key] = lambda: None
  # No worker has a key; tests/test_worker_key_endpoints.py covers those that do.
  app.dependency_overrides[get_worker_key_service] = lambda: World(False).service

  client = TestClient(app)
  return {
    "client": client,
    "broadcaster": broadcaster,
    "broadcast_repo": broadcast_repo,
    "signal_service": signal_service,
    "setting_repo": setting_repo,
    "notifier": notifier,
    "publisher": publisher,
    "account_repo": account_repo,
    "trade_repo": trade_repo,
  }


def _webhook_body(**overrides):
  body = {
    "strategy": "s",
    "symbol": "OANDA:XAUUSD",
    "timeframe": "60",
    "timestamp": "2026-01-01T00:00:00Z",
    "position": {"action": "LONG", "price": 1.0, "quantity": 1.0},
    "token": "secret",
  }
  body.update(overrides)
  return body


# ── Health ──────────────────────────────────────────────────────────


def test_health_no_auth(ctx):
  resp = ctx["client"].get("/v1/health")
  assert resp.status_code == 200
  assert resp.json() == {"status": "ok"}


# ── Webhook ─────────────────────────────────────────────────────────


def test_webhook_accepts_valid_payload(ctx):
  resp = ctx["client"].post("/secret/webhook", json=_webhook_body())
  assert resp.status_code == 202
  # The webhook is a fast enqueue-only path now — the response signals the
  # signal is queued on JetStream, not that the full pipeline succeeded.
  assert resp.json()["status"] == "queued"
  assert len(ctx["signal_service"].calls) == 1


def test_webhook_rejects_invalid_body(ctx):
  resp = ctx["client"].post("/secret/webhook", json={"foo": "bar"})
  assert resp.status_code == 422


def test_webhook_translates_signal_error(ctx):
  from broker.services.signal_processing_service import SignalError

  async def boom(_payload):
    raise SignalError(401, "bad token")

  ctx["signal_service"].enqueue = boom
  resp = ctx["client"].post("/secret/webhook", json=_webhook_body())
  assert resp.status_code == 401
  assert resp.json()["detail"] == "bad token"


def test_webhook_response_forces_connection_close(ctx):
  """TradingView must not reuse the pooled socket between alerts."""
  resp = ctx["client"].post("/secret/webhook", json=_webhook_body())
  assert resp.status_code == 202
  assert resp.headers.get("connection", "").lower() == "close"


def test_webhook_error_response_forces_connection_close(ctx):
  """Same guarantee on the error path — otherwise TradingView would still
  pool a socket the server intended to close after the response."""
  resp = ctx["client"].post("/secret/webhook", json={"foo": "bar"})
  assert resp.status_code == 422
  assert resp.headers.get("connection", "").lower() == "close"


def test_non_webhook_endpoint_keeps_default_connection(ctx):
  """Middleware must be scoped to /secret/webhook — other routes stay on
  keep-alive so admin/API callers still benefit from connection reuse."""
  resp = ctx["client"].get("/v1/health")
  assert resp.status_code == 200
  assert resp.headers.get("connection", "").lower() != "close"


# ── Accounts ────────────────────────────────────────────────────────


def test_list_accounts(ctx):
  resp = ctx["client"].get("/v1/accounts", headers={"X-API-KEY": API_KEY})
  assert resp.status_code == 200
  data = resp.json()
  assert len(data) == 1
  assert data[0]["account_id"] == "acc-1"
  assert data[0]["market"] == "FOREX"


# ── Create account (admin) ─────────────────────────────────────────


def test_create_account_success(ctx):
  resp = ctx["client"].post(
    "/admin/accounts",
    json={"market": "CRYPTO", "gateway": "BINANCE", "account_id": "7654321"},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 201
  body = resp.json()
  assert body["account_id"] == "7654321"
  assert body["market"] == "CRYPTO"
  assert body["gateway"] == "BINANCE"


@pytest.mark.parametrize(
  ("market", "gateway"),
  [("FOREX", "BINANCE"), ("CRYPTO", "CTRADER"), ("FOREX", "CTRADE")],
)
def test_create_account_rejects_invalid_gateway_for_market(ctx, market, gateway):
  resp = ctx["client"].post(
    "/admin/accounts",
    json={"market": market, "gateway": gateway, "account_id": "7654321"},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 422


def test_create_account_conflict_on_duplicate_id(ctx):
  # Seed account "acc-1" already has market/gateway set — same triple posted
  # again should conflict.
  ctx["account_repo"].accounts[0].gateway = "MT5"
  resp = ctx["client"].post(
    "/admin/accounts",
    json={"market": "FOREX", "gateway": "MT5", "account_id": "acc-1"},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 409


@pytest.mark.parametrize(
  ("market", "gateway"), [("CRYPTO", "BINANCE"), ("FOREX", "CTRADER")]
)
def test_create_account_allows_same_account_id_on_different_gateway(
  ctx, market, gateway
):
  # "acc-1" already exists as a FOREX/MT5 account; the same bare account_id
  # under a different market/gateway is a distinct account and must succeed.
  ctx["account_repo"].accounts[0].gateway = "MT5"
  resp = ctx["client"].post(
    "/admin/accounts",
    json={"market": market, "gateway": gateway, "account_id": "acc-1"},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 201
  assert resp.json()["gateway"] == gateway


def test_create_account_rejects_colon_in_account_id(ctx):
  resp = ctx["client"].post(
    "/admin/accounts",
    json={"market": "FOREX", "gateway": "MT5", "account_id": "bad:id"},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 422


# ── Signal messages still on Telegram (admin) ───────────────────────


class FakeCleaner:
  """Stands in for ``BroadcastCleanService``: scripted counts and run."""

  trades_per_run = 500

  def __init__(self):
    self.latest_run = None
    self.requested = []
    self.cutoffs = []
    self.limits = []
    self.error: Exception | None = None

  async def counts(self):
    if self.error is not None:
      raise self.error
    return {
      BroadcastCleanScopeEnum.ALL: TelegramMessageCount(13, 48, 3),
      BroadcastCleanScopeEnum.CLOSED: TelegramMessageCount(10, 41, 2),
    }

  async def start_clean(self, scope, *, created_before=None, limit=None):
    if self.error is not None:
      raise self.error
    self.requested.append(scope)
    self.cutoffs.append(created_before)
    self.limits.append(limit)
    self.latest_run = CleanRun(
      scope=scope,
      started_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
      trades=10,
    )
    return self.latest_run


@pytest.fixture
def cleaner(ctx):
  fake = FakeCleaner()
  ctx["client"].app.dependency_overrides[get_broadcast_cleaner] = lambda: fake
  return fake


def test_broadcast_messages_are_counted_per_scope(ctx, cleaner):
  resp = ctx["client"].get("/admin/broadcast-messages")

  assert resp.status_code == 200
  body = resp.json()
  assert body["scopes"] == {
    "ALL": {"trades": 13, "messages": 48, "unconfirmed": 3},
    "CLOSED": {"trades": 10, "messages": 41, "unconfirmed": 2},
  }
  assert body["run"] is None
  assert body["trades_per_run"] == 500
  # Sent back as the clean's cutoff, so the run collapses what was counted here.
  assert datetime.fromisoformat(body["counted_at"]) <= datetime.now(timezone.utc)


def test_broadcast_messages_carries_the_latest_run(ctx, cleaner):
  cleaner.latest_run = CleanRun(
    scope=BroadcastCleanScopeEnum.ALL,
    started_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
    state=BroadcastCleanRunStateEnum.FINISHED,
    finished_at=datetime(2026, 1, 1, 0, 5, tzinfo=timezone.utc),
    trades=13,
    processed=13,
    collapsed=47,
  )

  run = ctx["client"].get("/admin/broadcast-messages").json()["run"]

  assert run == {
    "scope": "ALL",
    "state": "FINISHED",
    "capped": False,
    "trades": 13,
    "processed": 13,
    "collapsed": 47,
    "failed": 0,
    "started_at": "2026-01-01T00:00:00Z",
    "finished_at": "2026-01-01T00:05:00Z",
  }


def test_broadcast_messages_that_cannot_be_counted_are_a_503(ctx, cleaner):
  cleaner.error = RuntimeError("db down")

  resp = ctx["client"].get("/admin/broadcast-messages")

  assert resp.status_code == 503
  assert "db down" not in resp.text


def test_a_clean_run_takes_no_more_trades_than_it_was_asked_for(ctx, cleaner):
  """A channel can hold years of trades; one run is bounded on purpose."""
  resp = ctx["client"].post(
    "/admin/broadcast-messages/clean", json={"scope": "ALL", "limit": 50}
  )

  assert resp.status_code == 202
  assert cleaner.limits == [50]


@pytest.mark.parametrize("limit", [0, -1, 5001])
def test_a_clean_run_refuses_a_limit_outside_the_bounds(ctx, cleaner, limit):
  resp = ctx["client"].post(
    "/admin/broadcast-messages/clean", json={"scope": "ALL", "limit": limit}
  )

  assert resp.status_code == 422
  assert cleaner.requested == []


def test_a_clean_run_collapses_only_what_was_counted(ctx, cleaner):
  """The count's own timestamp comes back as the run's cutoff."""
  counted_at = "2026-12-17T09:00:00Z"

  resp = ctx["client"].post(
    "/admin/broadcast-messages/clean",
    json={"scope": "ALL", "created_before": counted_at},
  )

  assert resp.status_code == 202
  assert cleaner.cutoffs == [datetime(2026, 12, 17, 9, tzinfo=timezone.utc)]


@pytest.mark.parametrize("scope", ["ALL", "CLOSED"])
def test_a_clean_run_is_started_for_the_requested_scope(ctx, cleaner, scope):
  resp = ctx["client"].post("/admin/broadcast-messages/clean", json={"scope": scope})

  assert resp.status_code == 202
  assert cleaner.requested == [BroadcastCleanScopeEnum(scope)]
  # Without them the run takes whatever is there when it starts, up to the
  # broker's own limit.
  assert cleaner.cutoffs == [None]
  assert cleaner.limits == [None]
  body = resp.json()
  assert body["scope"] == scope
  assert body["state"] == "RUNNING"
  assert body["trades"] == 10


# ``OPENED`` was a scope of its own before: the API must now refuse it rather
# than quietly take it for something else.
@pytest.mark.parametrize("body", [{}, {"scope": "EVERYTHING"}, {"scope": "OPENED"}])
def test_a_clean_run_needs_a_scope_it_knows(ctx, cleaner, body):
  resp = ctx["client"].post("/admin/broadcast-messages/clean", json=body)

  assert resp.status_code == 422
  assert cleaner.requested == []


@pytest.mark.parametrize(
  ("error", "status_code", "detail"),
  [
    (CleanInProgressError(), 409, "A clean run is already in progress"),
    (
      CleanUnavailableError("Telegram is switched off on the broker"),
      409,
      "Telegram is switched off on the broker",
    ),
    (RuntimeError("db down"), 503, "Failed to list the broadcast messages"),
  ],
  ids=["already-running", "telegram-off", "database-down"],
)
def test_a_clean_run_that_cannot_start_says_why(
  ctx, cleaner, error, status_code, detail
):
  cleaner.error = error

  resp = ctx["client"].post("/admin/broadcast-messages/clean", json={"scope": "ALL"})

  assert resp.status_code == status_code
  assert resp.json()["detail"] == detail


def test_clean_endpoints_answer_503_before_startup_has_wired_the_service(ctx):
  resp = ctx["client"].get("/admin/broadcast-messages")

  assert resp.status_code == 503


# ── One trade, by the signal id (admin) ─────────────────────────────


class FakeLookup:
  """Stands in for ``SignalLookupService``: one scripted trade."""

  def __init__(self, found=None, error=None):
    self.found = found
    self.error = error
    self.asked: list[str] = []

  async def find(self, signal_uxid):
    self.asked.append(signal_uxid)
    if self.error is not None:
      raise self.error
    return self.found


def _lookup(ctx, **kwargs) -> FakeLookup:
  fake = FakeLookup(**kwargs)
  ctx["client"].app.dependency_overrides[get_signal_lookup] = lambda: fake
  return fake


def _found() -> SignalLookup:
  cycle = SimpleNamespace(
    signal_uxid="9F2C4B7E18A3D605",
    symbol="XAGUSD",
    strategy="strat",
    timeframe="15",
    status=BroadcastStatusEnum.CLOSED,
    latest_action=SignalActionEnum.TP2,
    createdAt=datetime(2026, 1, 1, tzinfo=timezone.utc),
    expires_at=datetime(2026, 1, 4, tzinfo=timezone.utc),
    cleaned_at=None,
  )
  return SignalLookup(
    cycle=cycle,
    bodies={
      BroadcastAudienceEnum.PRIVATE: "the private body",
      BroadcastAudienceEnum.PUBLIC: "the public body",
    },
    chats=[
      SignalChatCopy(
        audience=BroadcastAudienceEnum.PRIVATE,
        chat_id="-1002173777783",
        message_id="101",
        telegram_state=BroadcastTelegramStateEnum.ON_TELEGRAM,
        link="https://t.me/c/2173777783/101",
      ),
      SignalChatCopy(
        audience=BroadcastAudienceEnum.PUBLIC,
        chat_id="@signals",
        message_id="102",
        telegram_state=BroadcastTelegramStateEnum.EXPIRED,
        link="https://t.me/signals/102",
        collapsed_at=datetime(2026, 1, 5, tzinfo=timezone.utc),
      ),
    ],
  )


def test_a_trade_is_looked_up_by_its_signal_id(ctx):
  lookup = _lookup(ctx, found=_found())

  resp = ctx["client"].get("/admin/broadcast-messages/9F2C4B7E18A3D605")

  assert resp.status_code == 200
  body = resp.json()
  assert lookup.asked == ["9F2C4B7E18A3D605"]
  assert body["symbol"] == "XAGUSD"
  assert body["strategy"] == "strat"
  assert body["status"] == "CLOSED"
  assert body["created_at"] == "2026-01-01T00:00:00Z"
  # The operator's copy, not the channel's: this is what the collapsed line
  # sends them looking for.
  assert body["body"] == "the private body"
  assert body["expiry_enabled"] is True
  assert body["chats"] == [
    {
      "audience": "PRIVATE",
      "chat_id": "-1002173777783",
      "message_id": "101",
      "telegram_state": "ON_TELEGRAM",
      "collapsed_at": None,
      "link": "https://t.me/c/2173777783/101",
    },
    {
      "audience": "PUBLIC",
      "chat_id": "@signals",
      "message_id": "102",
      "telegram_state": "EXPIRED",
      "collapsed_at": "2026-01-05T00:00:00Z",
      "link": "https://t.me/signals/102",
    },
  ]


def test_an_operator_sees_a_trade_that_was_never_broadcast_publicly(ctx):
  """The gate on ``/v1/telegram/.../signals`` is not this endpoint's.

  A broker with no public chat configured broadcasts to the operator alone, and
  those trades are exactly the ones they ask about here.
  """
  found = _found()
  _lookup(
    ctx,
    found=SignalLookup(
      cycle=found.cycle,
      bodies=found.bodies,
      chats=[
        chat for chat in found.chats if chat.audience is BroadcastAudienceEnum.PRIVATE
      ],
    ),
  )

  resp = ctx["client"].get("/admin/broadcast-messages/9F2C4B7E18A3D605")

  assert resp.status_code == 200
  assert resp.json()["body"] == "the private body"


def test_an_unknown_signal_id_is_a_404(ctx):
  _lookup(ctx, found=None)

  resp = ctx["client"].get("/admin/broadcast-messages/NOPE")

  assert resp.status_code == 404
  assert "NOPE" in resp.json()["detail"]


def test_a_lookup_that_cannot_run_is_a_503(ctx):
  """A database outage must not read as "no such signal"."""
  _lookup(ctx, error=RuntimeError("db down"))

  resp = ctx["client"].get("/admin/broadcast-messages/9F2C4B7E18A3D605")

  assert resp.status_code == 503
  assert resp.json()["detail"] == "Failed to look up the signal"


# ── Trades ──────────────────────────────────────────────────────────


def test_list_trades_default_pagination(ctx):
  resp = ctx["client"].get("/v1/acc-1/trades", headers={"X-API-KEY": API_KEY})
  assert resp.status_code == 200
  body = resp.json()
  assert body["page"]["total"] == 1
  assert body["page"]["limit"] == 20
  assert body["page"]["order"] == "desc"
  assert len(body["data"]) == 1
  assert body["data"][0]["symbol"] == "XAUUSD"


def test_list_trades_forwards_query_params(ctx):
  ctx["client"].get(
    "/v1/acc-1/trades?limit=5&offset=10&order=asc&order_by=symbol",
    headers={"X-API-KEY": API_KEY},
  )
  assert ctx["trade_repo"].list_kwargs == dict(
    account_id="acc-1", limit=5, offset=10, order="asc", order_by="symbol"
  )


def test_list_trades_rejects_out_of_range_limit(ctx):
  resp = ctx["client"].get("/v1/acc-1/trades?limit=0", headers={"X-API-KEY": API_KEY})
  assert resp.status_code == 422


def test_list_trades_rejects_invalid_order_by(ctx):
  resp = ctx["client"].get(
    "/v1/acc-1/trades?order_by=bogus", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 422


# ── Admin settings toggles ─────────────────────────────────────────


def test_toggle_block_signal_from_unset_to_enabled(ctx):
  resp = ctx["client"].post(
    "/admin/settings/block-signal", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  body = resp.json()
  assert body["setting"] == SIGNAL_BLOCKED
  assert body["value"] == "1"
  assert body["state"] == "ENABLED"
  assert len(ctx["notifier"].messages) == 1


def test_toggle_block_signal_flips_back(ctx):
  ctx["setting_repo"].values[SIGNAL_BLOCKED] = "1"
  resp = ctx["client"].post(
    "/admin/settings/block-signal", headers={"X-API-KEY": API_KEY}
  )
  assert resp.json()["value"] == "0"
  assert resp.json()["state"] == "DISABLED"


def test_toggle_persist_failure_returns_500(ctx):
  ctx["setting_repo"].fail_set = True
  resp = ctx["client"].post(
    "/admin/settings/silent-signal", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 500


def test_toggle_include_signal_raw(ctx):
  resp = ctx["client"].post(
    "/admin/settings/include-signal-raw", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  assert resp.json()["value"] == "1"


# ── Admin settings — public broadcast chats ─────────────────────────


def test_get_public_broadcast_chat_ids_defaults_to_empty(ctx):
  resp = ctx["client"].get(
    "/admin/settings/public-broadcast-chat-ids", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  assert resp.json() == {
    "setting": PUBLIC_BROADCAST_CHAT_IDS_KEY,
    "value": "",
  }


def test_set_public_broadcast_chat_ids(ctx):
  resp = ctx["client"].post(
    "/admin/settings/public-broadcast-chat-ids",
    headers={"X-API-KEY": API_KEY},
    json={"chat_ids": [" -1001234567890 ", "@my_channel", "-1001234567890", ""]},
  )
  assert resp.status_code == 200
  # Normalised: trimmed, de-duplicated, order preserved.
  assert resp.json()["value"] == "-1001234567890,@my_channel"
  assert (
    ctx["setting_repo"].values[PUBLIC_BROADCAST_CHAT_IDS_KEY]
    == "-1001234567890,@my_channel"
  )
  assert len(ctx["notifier"].messages) == 1


def test_set_public_broadcast_chat_ids_accepts_an_empty_list(ctx):
  """An empty list is how the public broadcast is turned off, so unlike the
  other list settings it must not be rejected."""
  ctx["setting_repo"].values[PUBLIC_BROADCAST_CHAT_IDS_KEY] = "-100"
  resp = ctx["client"].post(
    "/admin/settings/public-broadcast-chat-ids",
    headers={"X-API-KEY": API_KEY},
    json={"chat_ids": []},
  )
  assert resp.status_code == 200
  assert resp.json()["value"] == ""
  assert ctx["setting_repo"].values[PUBLIC_BROADCAST_CHAT_IDS_KEY] == ""


def test_set_public_broadcast_chat_ids_persist_failure_is_500(ctx):
  ctx["setting_repo"].fail_set = True
  resp = ctx["client"].post(
    "/admin/settings/public-broadcast-chat-ids",
    headers={"X-API-KEY": API_KEY},
    json={"chat_ids": ["-100"]},
  )
  assert resp.status_code == 500


# ── Admin settings — reply notify ────────────────────────────────────


def test_get_private_reply_notify_defaults_to_enabled(ctx):
  """Unset means the reply notice is on."""
  resp = ctx["client"].get(
    "/admin/settings/private-reply-notify", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  assert resp.json() == {
    "setting": PRIVATE_REPLY_NOTIFY_KEY,
    "value": "1",
    "state": "ENABLED",
  }


def test_set_private_reply_notify_disabled(ctx):
  resp = ctx["client"].post(
    "/admin/settings/private-reply-notify",
    headers={"X-API-KEY": API_KEY},
    json={"enabled": False},
  )
  assert resp.status_code == 200
  assert resp.json() == {
    "setting": PRIVATE_REPLY_NOTIFY_KEY,
    "value": "0",
    "state": "DISABLED",
  }
  assert ctx["setting_repo"].values[PRIVATE_REPLY_NOTIFY_KEY] == "0"
  assert len(ctx["notifier"].messages) == 1


def test_set_private_reply_notify_back_to_enabled(ctx):
  ctx["setting_repo"].values[PRIVATE_REPLY_NOTIFY_KEY] = "0"
  resp = ctx["client"].post(
    "/admin/settings/private-reply-notify",
    headers={"X-API-KEY": API_KEY},
    json={"enabled": True},
  )
  assert resp.status_code == 200
  assert resp.json()["value"] == "1"
  assert ctx["setting_repo"].values[PRIVATE_REPLY_NOTIFY_KEY] == "1"


def test_set_private_reply_notify_persist_failure_is_500(ctx):
  ctx["setting_repo"].fail_set = True
  resp = ctx["client"].post(
    "/admin/settings/private-reply-notify",
    headers={"X-API-KEY": API_KEY},
    json={"enabled": False},
  )
  assert resp.status_code == 500


def test_get_public_reply_notify_defaults_to_enabled(ctx):
  resp = ctx["client"].get(
    "/admin/settings/public-reply-notify", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  assert resp.json() == {
    "setting": PUBLIC_REPLY_NOTIFY_KEY,
    "value": "1",
    "state": "ENABLED",
  }


def test_set_public_reply_notify_disabled(ctx):
  resp = ctx["client"].post(
    "/admin/settings/public-reply-notify",
    headers={"X-API-KEY": API_KEY},
    json={"enabled": False},
  )
  assert resp.status_code == 200
  assert resp.json() == {
    "setting": PUBLIC_REPLY_NOTIFY_KEY,
    "value": "0",
    "state": "DISABLED",
  }
  assert ctx["setting_repo"].values[PUBLIC_REPLY_NOTIFY_KEY] == "0"


def test_set_public_reply_notify_persist_failure_is_500(ctx):
  ctx["setting_repo"].fail_set = True
  resp = ctx["client"].post(
    "/admin/settings/public-reply-notify",
    headers={"X-API-KEY": API_KEY},
    json={"enabled": True},
  )
  assert resp.status_code == 500


# ── Admin settings — closed message expiry ───────────────────────────


def test_get_closed_message_expiry_defaults_to_enabled(ctx):
  resp = ctx["client"].get(
    "/admin/settings/closed-message-expiry", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  assert resp.json() == {
    "setting": CLOSED_MESSAGE_EXPIRY_KEY,
    "value": "1",
    "state": "ENABLED",
  }


@pytest.mark.parametrize(
  ("enabled", "value", "state"),
  [(False, "0", "DISABLED"), (True, "1", "ENABLED")],
)
def test_set_closed_message_expiry(ctx, enabled, value, state):
  resp = ctx["client"].post(
    "/admin/settings/closed-message-expiry",
    headers={"X-API-KEY": API_KEY},
    json={"enabled": enabled},
  )
  assert resp.status_code == 200
  assert resp.json() == {
    "setting": CLOSED_MESSAGE_EXPIRY_KEY,
    "value": value,
    "state": state,
  }
  assert ctx["setting_repo"].values[CLOSED_MESSAGE_EXPIRY_KEY] == value
  assert len(ctx["notifier"].messages) == 1


def test_set_closed_message_expiry_persist_failure_is_500(ctx):
  ctx["setting_repo"].fail_set = True
  resp = ctx["client"].post(
    "/admin/settings/closed-message-expiry",
    headers={"X-API-KEY": API_KEY},
    json={"enabled": False},
  )
  assert resp.status_code == 500


def test_get_public_reply_ttl_defaults_to_one_day(ctx):
  resp = ctx["client"].get(
    "/admin/settings/public-reply-ttl", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  assert resp.json() == {"setting": PUBLIC_REPLY_TTL_KEY, "value": "86400"}


@pytest.mark.parametrize(
  ("seconds", "status_code"),
  [(0, 200), (3600, 200), (165600, 200), (1, 422), (3599, 422), (165601, 422)],
)
def test_set_public_reply_ttl(ctx, seconds, status_code):
  resp = ctx["client"].post(
    "/admin/settings/public-reply-ttl",
    headers={"X-API-KEY": API_KEY},
    json={"seconds": seconds},
  )
  assert resp.status_code == status_code
  saved = ctx["setting_repo"].values.get(PUBLIC_REPLY_TTL_KEY)
  assert saved == (str(seconds) if status_code == 200 else None)


def test_set_public_reply_ttl_persist_failure_is_500(ctx):
  ctx["setting_repo"].fail_set = True
  resp = ctx["client"].post(
    "/admin/settings/public-reply-ttl",
    headers={"X-API-KEY": API_KEY},
    json={"seconds": 3600},
  )
  assert resp.status_code == 500


def test_get_closed_message_ttl_defaults_to_three_days(ctx):
  resp = ctx["client"].get(
    "/admin/settings/closed-message-ttl", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  assert resp.json() == {"setting": CLOSED_MESSAGE_TTL_KEY, "value": "259200"}


def test_get_closed_message_ttl_reports_the_stored_value(ctx):
  ctx["setting_repo"].values[CLOSED_MESSAGE_TTL_KEY] = "3600"
  resp = ctx["client"].get(
    "/admin/settings/closed-message-ttl", headers={"X-API-KEY": API_KEY}
  )
  assert resp.json()["value"] == "3600"


def test_set_closed_message_ttl(ctx):
  resp = ctx["client"].post(
    "/admin/settings/closed-message-ttl",
    headers={"X-API-KEY": API_KEY},
    json={"seconds": 86400},
  )
  assert resp.status_code == 200
  assert resp.json() == {
    "setting": CLOSED_MESSAGE_TTL_KEY,
    "value": "86400",
    "rescheduled": 8,
  }
  assert ctx["setting_repo"].values[CLOSED_MESSAGE_TTL_KEY] == "86400"
  assert ctx["broadcast_repo"].ttls == [86400]
  assert len(ctx["notifier"].messages) == 1


def test_a_closed_message_ttl_that_missed_the_closed_trades_is_500(ctx):
  ctx["broadcast_repo"].rescheduled = None
  resp = ctx["client"].post(
    "/admin/settings/closed-message-ttl",
    headers={"X-API-KEY": API_KEY},
    json={"seconds": 86400},
  )
  assert resp.status_code == 500
  assert "send it again" in resp.json()["detail"]
  # Saved and in force for later closes, so the operator channel hears of it.
  (notice,) = ctx["notifier"].messages
  assert "86400s" in notice
  assert "rescheduled: <b>failed</b>" in notice


@pytest.mark.parametrize("seconds", [0, -1, 59, 999999999999, "soon", None])
def test_set_closed_message_ttl_rejects_values_out_of_bounds(ctx, seconds):
  resp = ctx["client"].post(
    "/admin/settings/closed-message-ttl",
    headers={"X-API-KEY": API_KEY},
    json={"seconds": seconds},
  )
  assert resp.status_code == 422
  assert CLOSED_MESSAGE_TTL_KEY not in ctx["setting_repo"].values


def test_set_closed_message_ttl_persist_failure_is_500(ctx):
  ctx["setting_repo"].fail_set = True
  resp = ctx["client"].post(
    "/admin/settings/closed-message-ttl",
    headers={"X-API-KEY": API_KEY},
    json={"seconds": 3600},
  )
  assert resp.status_code == 500
  assert ctx["broadcast_repo"].ttls == []


# ── Admin settings — crypto ─────────────────────────────────────────


def test_set_crypto_allowed_symbol(ctx):
  resp = ctx["client"].post(
    "/admin/settings/crypto-allowed-symbol",
    json={"symbols": ["btc", " eth ", "btc"]},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 200
  body = resp.json()
  assert body["setting"] == CRYPTO_ALLOWED_SYMBOL_KEY
  # Normalised: upper-cased, trimmed, de-duplicated, order preserved.
  assert body["value"] == "BTC,ETH"
  assert ctx["setting_repo"].values[CRYPTO_ALLOWED_SYMBOL_KEY] == "BTC,ETH"
  assert len(ctx["notifier"].messages) == 1
  # No crypto_max_leverage set yet, so the push is skipped (an incomplete
  # config is never sent to workers).
  assert ctx["publisher"].system_signals == []


def test_set_crypto_allowed_symbol_pushes_per_crypto_account(ctx):
  ctx["setting_repo"].values[CRYPTO_MAX_LEVERAGE_KEY] = "10"
  # Two crypto accounts (targeted) plus the default forex one (ignored).
  ctx["account_repo"].accounts.append(
    _make_account(account_id="7654321", market=MarketTypeEnum.CRYPTO, gateway="BINANCE")
  )
  ctx["account_repo"].accounts.append(
    _make_account(account_id="111", market=MarketTypeEnum.CRYPTO, gateway="BYBIT")
  )

  resp = ctx["client"].post(
    "/admin/settings/crypto-allowed-symbol",
    json={"symbols": ["btc", " eth "]},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 200

  # One CRYPTO_LEVERAGE_INIT per crypto account, addressed to its composite id.
  signals = ctx["publisher"].system_signals
  assert len(signals) == 2
  targets = {s["account_id"] for s in signals}
  assert targets == {"CRYPTO-BINANCE-7654321", "CRYPTO-BYBIT-111"}
  for sig in signals:
    assert sig["action"] == SystemActionEnum.CRYPTO_LEVERAGE_INIT
    assert sig["symbols"] == ["BTC", "ETH"]
    assert sig["default_leverage"] == 10
    # Sent on the shared SYSTEM subject, never a reply inbox.
    assert sig.get("subject") is None


def test_set_crypto_allowed_symbol_skips_crypto_account_without_gateway(ctx):
  ctx["setting_repo"].values[CRYPTO_MAX_LEVERAGE_KEY] = "10"
  # Crypto account whose gateway was never reported cannot be addressed.
  ctx["account_repo"].accounts.append(
    _make_account(account_id="999", market=MarketTypeEnum.CRYPTO, gateway=None)
  )

  resp = ctx["client"].post(
    "/admin/settings/crypto-allowed-symbol",
    json={"symbols": ["BTC"]},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 200
  assert ctx["publisher"].system_signals == []


# ── /admin/settings/max-open-orders ─────────────────────────────────
#
# The broker-wide default every account inherits unless its owner set their own
# cap from the bot. Changing it pushes the resolved block to each worker, so a
# running worker does not keep the old cap until it reconnects.


def test_get_max_open_orders_reports_the_default_when_unset(ctx):
  # Reported as the value it resolves to, not an empty string: an admin reading
  # this wants the cap accounts actually inherit.
  resp = ctx["client"].get(
    "/admin/settings/max-open-orders", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  assert resp.json() == {
    "setting": MAX_OPEN_ORDERS_KEY,
    "value": str(DEFAULT_MAX_OPEN_ORDERS),
  }


def test_get_max_open_orders_reports_the_stored_value(ctx):
  ctx["setting_repo"].values[MAX_OPEN_ORDERS_KEY] = "9"
  resp = ctx["client"].get(
    "/admin/settings/max-open-orders", headers={"X-API-KEY": API_KEY}
  )
  assert resp.json()["value"] == "9"


def test_set_max_open_orders_persists_notifies_and_pushes(ctx):
  ctx["account_repo"].accounts[0].gateway = "MT5"

  resp = ctx["client"].post(
    "/admin/settings/max-open-orders",
    json={"max_open_orders": 8},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 200
  assert resp.json()["value"] == "8"
  assert ctx["setting_repo"].values[MAX_OPEN_ORDERS_KEY] == "8"
  assert len(ctx["notifier"].messages) == 1

  pushed = ctx["publisher"].settings_updates
  assert len(pushed) == 1
  assert pushed[0]["account_id"] == "FOREX-MT5-acc-1"
  assert pushed[0]["settings"].max_open_orders == 8
  # Sent on the shared SYSTEM subject, never a reply inbox.
  assert pushed[0].get("subject") is None


def test_set_max_open_orders_leaves_an_accounts_own_cap_alone(ctx):
  # The new value is the default to *inherit*; an account that chose its own
  # keeps it, and its push carries that value rather than the new default.
  ctx["account_repo"].accounts[0].gateway = "MT5"
  ctx["account_repo"].accounts[0].settings = {"max_open_orders": 2}

  resp = ctx["client"].post(
    "/admin/settings/max-open-orders",
    json={"max_open_orders": 8},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 200
  assert ctx["publisher"].settings_updates[0]["settings"].max_open_orders == 2


def test_set_max_open_orders_pushes_one_message_per_addressable_account(ctx):
  ctx["account_repo"].accounts[0].gateway = "MT5"
  ctx["account_repo"].accounts.append(
    _make_account(account_id="7654321", market=MarketTypeEnum.CRYPTO, gateway="BINANCE")
  )
  # No gateway reported yet, so there is no worker id to address.
  ctx["account_repo"].accounts.append(_make_account(account_id="999", gateway=None))

  ctx["client"].post(
    "/admin/settings/max-open-orders",
    json={"max_open_orders": 8},
    headers={"X-API-KEY": API_KEY},
  )

  targets = {p["account_id"] for p in ctx["publisher"].settings_updates}
  assert targets == {"FOREX-MT5-acc-1", "CRYPTO-BINANCE-7654321"}


def test_set_max_open_orders_does_not_lift_a_prevent_given_during_the_push(ctx):
  """Every account's block is read when its turn comes, not all at the start."""
  accounts = ctx["account_repo"].accounts
  accounts[0].gateway = "MT5"
  later = _make_account(
    account_id="7654321", market=MarketTypeEnum.CRYPTO, gateway="BINANCE"
  )
  accounts.append(later)
  publisher = ctx["publisher"]
  send = publisher.publish_system_settings_update

  async def send_while_the_other_owner_blocks(**kwargs):
    # A new blob, as a committed row is: the one read at the start does not change.
    later.settings = {"signal_blocked": True}
    await send(**kwargs)

  publisher.publish_system_settings_update = send_while_the_other_owner_blocks
  get_all = ctx["account_repo"].get_all

  async def detached():
    return [
      _make_account(account_id=a.account_id, market=a.market, gateway=a.gateway)
      for a in await get_all()
    ]

  ctx["account_repo"].get_all = detached
  ctx["client"].post(
    "/admin/settings/max-open-orders",
    json={"max_open_orders": 8},
    headers={"X-API-KEY": API_KEY},
  )
  pushed = {p["account_id"]: p["settings"] for p in publisher.settings_updates}
  assert pushed["CRYPTO-BINANCE-7654321"].signal_blocked is True


def test_set_max_open_orders_pushes_nothing_it_could_not_read(ctx):
  ctx["account_repo"].accounts[0].gateway = "MT5"
  ctx["setting_repo"].fail_reads = True
  resp = ctx["client"].post(
    "/admin/settings/max-open-orders",
    json={"max_open_orders": 8},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 200
  assert ctx["publisher"].settings_updates == []


def test_set_max_open_orders_accepts_zero(ctx):
  resp = ctx["client"].post(
    "/admin/settings/max-open-orders",
    json={"max_open_orders": 0},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 200
  assert ctx["setting_repo"].values[MAX_OPEN_ORDERS_KEY] == "0"


def test_set_max_open_orders_rejects_a_negative_value(ctx):
  resp = ctx["client"].post(
    "/admin/settings/max-open-orders",
    json={"max_open_orders": -1},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 422


def test_set_max_open_orders_fails_when_the_write_fails(ctx):
  ctx["setting_repo"].fail_set = True
  resp = ctx["client"].post(
    "/admin/settings/max-open-orders",
    json={"max_open_orders": 8},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 500
  assert ctx["publisher"].settings_updates == []


def test_set_crypto_allowed_symbol_skips_push_on_invalid_leverage(ctx):
  ctx["setting_repo"].values[CRYPTO_MAX_LEVERAGE_KEY] = "not-an-int"
  ctx["account_repo"].accounts.append(
    _make_account(account_id="7654321", market=MarketTypeEnum.CRYPTO, gateway="BINANCE")
  )

  resp = ctx["client"].post(
    "/admin/settings/crypto-allowed-symbol",
    json={"symbols": ["BTC"]},
    headers={"X-API-KEY": API_KEY},
  )
  # The persist + response still succeed; only the live push is skipped.
  assert resp.status_code == 200
  assert ctx["setting_repo"].values[CRYPTO_ALLOWED_SYMBOL_KEY] == "BTC"
  assert ctx["publisher"].system_signals == []


def test_set_crypto_allowed_symbol_rejects_empty_list(ctx):
  resp = ctx["client"].post(
    "/admin/settings/crypto-allowed-symbol",
    json={"symbols": []},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 422


def test_set_crypto_allowed_symbol_rejects_blank_only_symbols(ctx):
  resp = ctx["client"].post(
    "/admin/settings/crypto-allowed-symbol",
    json={"symbols": ["  ", ""]},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 422


def test_set_crypto_allowed_symbol_persist_failure_returns_500(ctx):
  ctx["setting_repo"].fail_set = True
  resp = ctx["client"].post(
    "/admin/settings/crypto-allowed-symbol",
    json={"symbols": ["BTC"]},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 500


def test_set_crypto_max_leverage(ctx):
  resp = ctx["client"].post(
    "/admin/settings/crypto-max-leverage",
    json={"default_leverage": 20},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 200
  body = resp.json()
  assert body["setting"] == CRYPTO_MAX_LEVERAGE_KEY
  assert body["value"] == "20"
  assert ctx["setting_repo"].values[CRYPTO_MAX_LEVERAGE_KEY] == "20"
  # No crypto_allowed_symbol set yet, so the push is skipped.
  assert ctx["publisher"].system_signals == []


def test_set_crypto_max_leverage_pushes_per_crypto_account(ctx):
  ctx["setting_repo"].values[CRYPTO_ALLOWED_SYMBOL_KEY] = "BTC,ETH"
  ctx["account_repo"].accounts.append(
    _make_account(account_id="7654321", market=MarketTypeEnum.CRYPTO, gateway="BINANCE")
  )

  resp = ctx["client"].post(
    "/admin/settings/crypto-max-leverage",
    json={"default_leverage": 20},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 200

  assert len(ctx["publisher"].system_signals) == 1
  sig = ctx["publisher"].system_signals[0]
  assert sig["action"] == SystemActionEnum.CRYPTO_LEVERAGE_INIT
  assert sig["account_id"] == compose_worker_id(
    MarketTypeEnum.CRYPTO, "BINANCE", "7654321"
  )
  assert sig["symbols"] == ["BTC", "ETH"]
  assert sig["default_leverage"] == 20
  assert sig.get("subject") is None


def test_set_crypto_max_leverage_rejects_zero(ctx):
  resp = ctx["client"].post(
    "/admin/settings/crypto-max-leverage",
    json={"default_leverage": 0},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 422


def test_set_crypto_max_leverage_rejects_negative(ctx):
  resp = ctx["client"].post(
    "/admin/settings/crypto-max-leverage",
    json={"default_leverage": -10},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 422


def test_set_crypto_max_leverage_persist_failure_returns_500(ctx):
  ctx["setting_repo"].fail_set = True
  resp = ctx["client"].post(
    "/admin/settings/crypto-max-leverage",
    json={"default_leverage": 10},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 500


def test_get_crypto_allowed_symbol_defaults_empty(ctx):
  resp = ctx["client"].get(
    "/admin/settings/crypto-allowed-symbol", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  body = resp.json()
  assert body["setting"] == CRYPTO_ALLOWED_SYMBOL_KEY
  assert body["value"] == ""


def test_get_crypto_allowed_symbol_reflects_stored_value(ctx):
  ctx["setting_repo"].values[CRYPTO_ALLOWED_SYMBOL_KEY] = "BTC,ETH"
  resp = ctx["client"].get(
    "/admin/settings/crypto-allowed-symbol", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  assert resp.json()["value"] == "BTC,ETH"


def test_get_crypto_max_leverage_defaults_empty(ctx):
  resp = ctx["client"].get(
    "/admin/settings/crypto-max-leverage", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  body = resp.json()
  assert body["setting"] == CRYPTO_MAX_LEVERAGE_KEY
  assert body["value"] == ""


def test_get_crypto_max_leverage_reflects_stored_value(ctx):
  ctx["setting_repo"].values[CRYPTO_MAX_LEVERAGE_KEY] = "20"
  resp = ctx["client"].get(
    "/admin/settings/crypto-max-leverage", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  assert resp.json()["value"] == "20"


# ── Admin settings — strategy magic map ─────────────────────────────


def test_get_strategy_magic_map_defaults_to_empty_object(ctx):
  resp = ctx["client"].get(
    "/admin/settings/strategy-magic-map", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  body = resp.json()
  assert body["setting"] == STRATEGY_MAGIC_MAP_KEY
  assert body["value"] == "{}"


def test_get_strategy_magic_map_returns_stored_value(ctx):
  ctx["setting_repo"].values[STRATEGY_MAGIC_MAP_KEY] = '{"MT5_GOLD_M5_V1": 20260409}'
  resp = ctx["client"].get(
    "/admin/settings/strategy-magic-map", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  assert resp.json()["value"] == '{"MT5_GOLD_M5_V1": 20260409}'


def test_set_strategy_magic_map(ctx):
  resp = ctx["client"].post(
    "/admin/settings/strategy-magic-map",
    json={"magic_map": {"MT5_GOLD_M5_V1": 20260409, "SIDEWAY_M15_V1": 20260617}},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 200
  body = resp.json()
  assert body["setting"] == STRATEGY_MAGIC_MAP_KEY
  # Stored as canonical JSON text.
  import json

  assert json.loads(body["value"]) == {
    "MT5_GOLD_M5_V1": 20260409,
    "SIDEWAY_M15_V1": 20260617,
  }
  assert json.loads(ctx["setting_repo"].values[STRATEGY_MAGIC_MAP_KEY]) == {
    "MT5_GOLD_M5_V1": 20260409,
    "SIDEWAY_M15_V1": 20260617,
  }
  # The admin channel is notified.
  assert len(ctx["notifier"].messages) == 1


def test_a_magic_number_under_an_open_position_goes_to_nobody_else(ctx):
  def save(magic_map):
    return ctx["client"].post(
      "/admin/settings/strategy-magic-map", json={"magic_map": magic_map}
    )

  assert save({"GOLD": 1}).status_code == 200
  ctx["trade_repo"].open_magics = {"1": {"GOLD"}}
  swapped = save({"GOLD": 2, "FX": 1})
  assert swapped.status_code == 409
  assert "FX cannot have 1: GOLD" in swapped.json()["detail"]
  assert '"GOLD": 1' in ctx["setting_repo"].values[STRATEGY_MAGIC_MAP_KEY]

  # Its own number may change: the worker keeps the old one for that position.
  assert save({"GOLD": 2, "FX": 3}).status_code == 200
  ctx["trade_repo"].open_magics = {}
  assert save({"GOLD": 2, "FX": 1}).status_code == 200
  # One given earlier does not stand in the way of another change.
  ctx["trade_repo"].open_magics = {"1": {"GOLD"}}
  assert save({"GOLD": 2, "FX": 1, "BTC": 4}).status_code == 200


def test_set_strategy_magic_map_rejects_empty(ctx):
  resp = ctx["client"].post(
    "/admin/settings/strategy-magic-map",
    json={"magic_map": {}},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 422


def test_set_strategy_magic_map_rejects_non_integer_value(ctx):
  resp = ctx["client"].post(
    "/admin/settings/strategy-magic-map",
    json={"magic_map": {"MT5_GOLD_M5_V1": "not-an-int"}},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 422


def test_set_strategy_magic_map_persist_failure_returns_500(ctx):
  ctx["setting_repo"].fail_set = True
  resp = ctx["client"].post(
    "/admin/settings/strategy-magic-map",
    json={"magic_map": {"MT5_GOLD_M5_V1": 20260409}},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 500


# ── Admin settings — notification timezone ──────────────────────────


def test_set_notification_timezone(ctx):
  resp = ctx["client"].post(
    "/admin/settings/notification-timezone",
    json={"utc_offset_hours": 9},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 200
  body = resp.json()
  assert body["setting"] == NOTIFICATION_TIMEZONE_KEY
  assert body["value"] == "9"
  assert ctx["setting_repo"].values[NOTIFICATION_TIMEZONE_KEY] == "9"
  assert len(ctx["notifier"].messages) == 1


def test_set_notification_timezone_accepts_fractional_offset(ctx):
  resp = ctx["client"].post(
    "/admin/settings/notification-timezone",
    json={"utc_offset_hours": 5.5},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 200
  assert resp.json()["value"] == "5.5"


def test_set_notification_timezone_rejects_above_range(ctx):
  resp = ctx["client"].post(
    "/admin/settings/notification-timezone",
    json={"utc_offset_hours": 15},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 422


def test_set_notification_timezone_rejects_below_range(ctx):
  resp = ctx["client"].post(
    "/admin/settings/notification-timezone",
    json={"utc_offset_hours": -13},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 422


def test_set_notification_timezone_persist_failure_returns_500(ctx):
  ctx["setting_repo"].fail_set = True
  resp = ctx["client"].post(
    "/admin/settings/notification-timezone",
    json={"utc_offset_hours": 7},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 500


def test_get_notification_timezone_defaults_to_utc_plus_7(ctx):
  resp = ctx["client"].get(
    "/admin/settings/notification-timezone", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  body = resp.json()
  assert body["setting"] == NOTIFICATION_TIMEZONE_KEY
  assert body["value"] == "7"


def test_get_notification_timezone_reflects_stored_value(ctx):
  ctx["setting_repo"].values[NOTIFICATION_TIMEZONE_KEY] = "9"
  resp = ctx["client"].get(
    "/admin/settings/notification-timezone", headers={"X-API-KEY": API_KEY}
  )
  assert resp.status_code == 200
  assert resp.json()["value"] == "9"


# ── Admin settings (read) ──────────────────────────────────────────


def test_get_settings_defaults_disabled(ctx):
  resp = ctx["client"].get("/admin/settings", headers={"X-API-KEY": API_KEY})
  assert resp.status_code == 200
  body = resp.json()
  assert len(body) == 3
  assert all(item["value"] == "0" and item["state"] == "DISABLED" for item in body)


def test_get_settings_reflects_enabled(ctx):
  ctx["setting_repo"].values[SIGNAL_BLOCKED] = "1"
  resp = ctx["client"].get("/admin/settings", headers={"X-API-KEY": API_KEY})
  blocked = next(i for i in resp.json() if i["setting"] == SIGNAL_BLOCKED)
  assert blocked["value"] == "1"
  assert blocked["state"] == "ENABLED"


# ── Admin strategies ────────────────────────────────────────────────


def test_list_strategies_returns_repo_values(ctx):
  resp = ctx["client"].get("/admin/strategies", headers={"X-API-KEY": API_KEY})
  assert resp.status_code == 200
  assert resp.json() == ["strat_a", "strat_b"]


# ── Admin flat ──────────────────────────────────────────────────────


def test_flat_all_scope(ctx):
  resp = ctx["client"].post("/admin/flat", json={}, headers={"X-API-KEY": API_KEY})
  assert resp.status_code == 200
  body = resp.json()
  assert body["action"] == "FLAT"
  assert body["scope"] == "ALL"
  assert len(ctx["publisher"].admin_signals) == 1
  flat = ctx["broadcaster"].admin_flats[-1]
  assert (flat["strategy"], flat["symbol"], flat["account_id"]) == (None, None, None)


def test_flat_scoped(ctx):
  resp = ctx["client"].post(
    "/admin/flat",
    json={"strategy": "s", "symbol": "XAUUSD"},
    headers={"X-API-KEY": API_KEY},
  )
  body = resp.json()
  assert "strategy=s" in body["scope"]
  assert "symbol=XAUUSD" in body["scope"]
  published = ctx["publisher"].admin_signals[0]
  assert published["strategy"] == "s"
  assert published["symbol"] == "XAUUSD"
  flat = ctx["broadcaster"].admin_flats[-1]
  assert (flat["strategy"], flat["symbol"]) == ("s", "XAUUSD")


def test_flat_scoped_by_market_and_gateway(ctx):
  resp = ctx["client"].post(
    "/admin/flat",
    json={"account_id": "acc-1", "market": "CRYPTO", "gateway": "BINANCE"},
    headers={"X-API-KEY": API_KEY},
  )
  body = resp.json()
  assert "market=CRYPTO" in body["scope"]
  assert "gateway=BINANCE" in body["scope"]
  published = ctx["publisher"].admin_signals[0]
  assert published["market"] == MarketTypeEnum.CRYPTO
  assert published["gateway"] == "BINANCE"


def test_flat_rejects_account_id_without_market_and_gateway(ctx):
  resp = ctx["client"].post(
    "/admin/flat",
    json={"account_id": "acc-1"},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 422
  assert ctx["publisher"].admin_signals == []


@pytest.mark.parametrize("gateway", ["", "  "])
def test_flat_reads_a_blank_gateway_as_no_filter(ctx, gateway):
  resp = ctx["client"].post(
    "/admin/flat", json={"gateway": gateway}, headers={"X-API-KEY": API_KEY}
  )
  assert resp.json() == {"action": "FLAT", "scope": "ALL", "signals_left_open": None}
  assert ctx["publisher"].admin_signals[0]["gateway"] is None
  assert ctx["broadcaster"].admin_flats[-1]["gateway"] is None


def test_flat_rejects_account_id_with_a_blank_gateway(ctx):
  resp = ctx["client"].post(
    "/admin/flat",
    json={"account_id": "acc-1", "market": "FOREX", "gateway": ""},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 422
  assert ctx["publisher"].admin_signals == []


@pytest.mark.parametrize("scope", [{"market": "FOREX"}, {"gateway": "MT5"}])
def test_flat_by_market_or_gateway_counts_the_signals_left_open(ctx, scope):
  ctx["broadcaster"].signals_without_workers = 2
  resp = ctx["client"].post(
    "/admin/flat", json={**scope, "strategy": "s"}, headers={"X-API-KEY": API_KEY}
  )
  assert resp.json()["signals_left_open"] == 2
  assert ctx["broadcaster"].counted_scopes == [{"strategy": "s", "symbol": None}]


@pytest.mark.parametrize(
  "scope",
  [{}, {"strategy": "s"}, {"account_id": "1", "market": "FOREX", "gateway": "MT5"}],
)
def test_flat_in_any_other_scope_counts_nothing(ctx, scope):
  resp = ctx["client"].post("/admin/flat", json=scope, headers={"X-API-KEY": API_KEY})
  assert resp.json()["signals_left_open"] is None
  assert ctx["broadcaster"].counted_scopes == []


def test_flat_rejects_account_id_with_only_gateway(ctx):
  resp = ctx["client"].post(
    "/admin/flat",
    json={"account_id": "acc-1", "gateway": "MT5"},
    headers={"X-API-KEY": API_KEY},
  )
  assert resp.status_code == 422


# ── Auth enforcement (ensure_api_key NOT overridden) ───────────────


@pytest.fixture
def auth_client():
  """App where ensure_api_key is enforced (settings.broker_api.API_KEY is
  'test-api-key' from conftest)."""
  app = FastAPI()
  app.include_router(get_core_router())
  app.dependency_overrides[get_account_repository] = lambda: FakeAccountRepo([])
  app.dependency_overrides[get_trade_repository] = lambda: FakeTradeRepo([], 0)
  app.dependency_overrides[get_setting_repository] = lambda: FakeSettingRepo()
  app.dependency_overrides[get_admin_notifier] = lambda: FakeNotifier()
  app.dependency_overrides[get_publisher] = lambda: FakePublisher()
  return TestClient(app)


def test_accounts_requires_api_key(auth_client):
  assert auth_client.get("/v1/accounts").status_code == 401


def test_accounts_rejects_wrong_api_key(auth_client):
  resp = auth_client.get("/v1/accounts", headers={"X-API-KEY": "wrong"})
  assert resp.status_code == 401


def test_accounts_accepts_correct_api_key(auth_client):
  resp = auth_client.get("/v1/accounts", headers={"X-API-KEY": API_KEY})
  assert resp.status_code == 200


def test_admin_requires_api_key(auth_client):
  assert auth_client.post("/admin/settings/block-signal").status_code == 401
