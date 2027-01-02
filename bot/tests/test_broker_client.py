"""Unit tests for BrokerClientUser/BrokerClientAdmin using httpx's built-in
MockTransport (no network)."""

from __future__ import annotations

import json

import httpx
import pytest

from app.services.broker_client import BrokerClientAdmin, BrokerClientUser


def _client(handler, api_prefix=""):
  return BrokerClientUser(
    base_url="http://broker:80",
    api_key="secret-key",
    api_prefix=api_prefix,
    transport=httpx.MockTransport(handler),
  )


def _admin_client(handler, api_prefix=""):
  return BrokerClientAdmin(
    base_url="http://broker:80",
    api_key="secret-key",
    api_prefix=api_prefix,
    transport=httpx.MockTransport(handler),
  )


async def test_link_success_returns_account():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["method"] = request.method
    captured["api_key"] = request.headers.get("x-api-key")
    return httpx.Response(200, json={"account_id": "acc-1", "is_active": True})

  client = _client(handler)
  result = await client.link("11111111-1111-1111-1111-111111111111", 7)
  assert result == {"account_id": "acc-1", "is_active": True}
  assert captured["path"] == "/v1/telegram/link"
  assert captured["method"] == "POST"
  assert captured["api_key"] == "secret-key"
  await client.aclose()


async def test_link_invalid_token_returns_none():
  def handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(404, json={"detail": "Invalid link token"})

  client = _client(handler)
  assert await client.link("bad", 7) is None
  await client.aclose()


async def test_get_account_404_returns_none():
  def handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(404)

  client = _client(handler)
  assert await client.get_account(7) is None
  await client.aclose()


async def test_resolve_account_separates_no_account_from_no_broker():
  """The command menu acts on the answer, so "not linked" and "couldn't ask"
  must not look the same (see services/menu.py)."""

  def linked(request: httpx.Request) -> httpx.Response:
    return httpx.Response(200, json={"account_id": "acc-1"})

  def unlinked(request: httpx.Request) -> httpx.Response:
    return httpx.Response(404)

  def unreachable(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("broker down", request=request)

  client = _client(linked)
  assert await client.resolve_account(7) == (True, {"account_id": "acc-1"})
  await client.aclose()

  client = _client(unlinked)
  assert await client.resolve_account(7) == (True, None)
  await client.aclose()

  client = _client(unreachable)
  assert await client.resolve_account(7) == (False, None)
  await client.aclose()


async def test_list_trades_passes_pagination_params():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["params"] = dict(request.url.params)
    return httpx.Response(200, json={"data": [], "page": {"total": 0}})

  client = _client(handler)
  result = await client.list_trades(7, limit=5, offset=10)
  assert result["page"]["total"] == 0
  assert captured["path"] == "/v1/telegram/7/trades"
  assert captured["params"] == {"limit": "5", "offset": "10"}
  await client.aclose()


async def test_list_open_positions_returns_json():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    return httpx.Response(200, json={"count": 1, "data": [{"symbol": "XAUUSD"}]})

  client = _client(handler)
  result = await client.list_open_positions(7)
  assert result == {"count": 1, "data": [{"symbol": "XAUUSD"}]}
  assert captured["path"] == "/v1/telegram/7/positions"
  await client.aclose()


async def test_list_open_positions_404_returns_none():
  def handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(404)

  client = _client(handler)
  assert await client.list_open_positions(7) is None
  await client.aclose()


async def test_flat_and_prevent_post_expected_bodies():
  bodies = []

  def handler(request: httpx.Request) -> httpx.Response:
    bodies.append((request.url.path, request.content.decode()))
    return httpx.Response(200, json={"action": "X", "scope": "account=acc-1"})

  client = _client(handler)
  await client.flat(7)
  await client.prevent(7, enabled=True)
  await client.prevent(7, enabled=False)
  assert bodies[0][0] == "/v1/telegram/7/commands/flat"
  assert bodies[1][0] == "/v1/telegram/7/commands/prevent"
  assert '"enabled":true' in bodies[1][1].replace(" ", "")
  assert '"enabled":false' in bodies[2][1].replace(" ", "")
  await client.aclose()


async def test_list_accounts_returns_list():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    return httpx.Response(
      200,
      json=[
        {"id": "a1", "account_id": "acc-1", "is_active": True},
        {"id": "a2", "account_id": "acc-2", "is_active": False},
      ],
    )

  client = _client(handler)
  result = await client.list_accounts(7)
  assert len(result) == 2
  assert captured["path"] == "/v1/telegram/7/accounts"
  await client.aclose()


async def test_switch_account_posts_account_id():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["body"] = request.content.decode()
    return httpx.Response(200, json={"account_id": "acc-2", "is_active": True})

  client = _client(handler)
  result = await client.switch_account(7, "a2")
  assert result["account_id"] == "acc-2"
  assert captured["path"] == "/v1/telegram/7/active-account"
  assert '"account_id":"a2"' in captured["body"].replace(" ", "")
  await client.aclose()


async def test_switch_account_not_owned_returns_none():
  def handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(404)

  client = _client(handler)
  assert await client.switch_account(7, "bad-id") is None
  await client.aclose()


async def test_unlink_true_on_success_false_on_404():
  def ok(request: httpx.Request) -> httpx.Response:
    return httpx.Response(200, json={"status": "unlinked"})

  def missing(request: httpx.Request) -> httpx.Response:
    return httpx.Response(404)

  c1 = _client(ok)
  assert await c1.unlink(7) is True
  await c1.aclose()

  c2 = _client(missing)
  assert await c2.unlink(7) is False
  await c2.aclose()


async def test_api_prefix_is_prepended():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    return httpx.Response(200, json={"account_id": "acc-1"})

  client = _client(handler, api_prefix="abc123")
  await client.get_account(7)
  assert captured["path"] == "/abc123/v1/telegram/7"
  await client.aclose()


async def test_server_error_returns_none():
  def handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(500, text="boom")

  client = _client(handler)
  assert await client.get_account(7) is None
  await client.aclose()


# ── admin methods ───────────────────────────────────────────────────


async def test_admin_list_accounts():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    return httpx.Response(200, json=[{"account_id": "acc-1"}])

  client = _admin_client(handler)
  res = await client.admin_list_accounts()
  assert res[0]["account_id"] == "acc-1"
  assert captured["path"] == "/v1/accounts"
  await client.aclose()


async def test_admin_create_account_success():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["method"] = request.method
    captured["json"] = request.read()
    return httpx.Response(
      201,
      json={
        "account_id": "7654321",
        "market": "CRYPTO",
        "gateway": "BINANCE",
        "link_token": "b5dc0374-9639-4861-acf4-2d239aa5c1b4",
        "linked_user_ids": [],
      },
    )

  client = _admin_client(handler)
  result = await client.admin_create_account("7654321", "CRYPTO", "BINANCE")
  assert result["account_id"] == "7654321"
  assert captured["path"] == "/admin/accounts"
  assert captured["method"] == "POST"
  await client.aclose()


async def test_admin_create_account_conflict_returns_none():
  def handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(409, json={"detail": "account_id already exists"})

  client = _admin_client(handler)
  result = await client.admin_create_account("7654321", "CRYPTO", "BINANCE")
  assert result is None
  await client.aclose()


async def test_admin_list_trades_path_and_params():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["params"] = dict(request.url.params)
    return httpx.Response(200, json={"data": [], "page": {}})

  client = _admin_client(handler)
  await client.admin_list_trades("acc-1", limit=7, offset=14)
  assert captured["path"] == "/v1/acc-1/trades"
  assert captured["params"] == {"limit": "7", "offset": "14"}
  await client.aclose()


async def test_get_notification_timezone_path():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    return httpx.Response(200, json={"setting": "notification_timezone", "value": "9"})

  client = _admin_client(handler)
  result = await client.get_notification_timezone()
  assert result == {"setting": "notification_timezone", "value": "9"}
  assert captured["path"] == "/admin/settings/notification-timezone"
  await client.aclose()


async def test_admin_flat_default_body():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["body"] = request.content.decode()
    return httpx.Response(200, json={"action": "FLAT", "scope": "ALL"})

  client = _admin_client(handler)
  res = await client.admin_flat()
  assert res["scope"] == "ALL"
  assert captured["path"] == "/admin/flat"
  assert '"account_id":null' in captured["body"].replace(" ", "")
  await client.aclose()


async def test_admin_list_strategies_returns_json_list():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    return httpx.Response(200, json=["strat_a", "strat_b"])

  client = _admin_client(handler)
  result = await client.admin_list_strategies()
  assert result == ["strat_a", "strat_b"]
  assert captured["path"] == "/admin/strategies"
  await client.aclose()


async def test_admin_flat_scoped_body_includes_market_and_gateway():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["body"] = request.content.decode()
    return httpx.Response(200, json={"action": "FLAT", "scope": "account=acc-1"})

  client = _admin_client(handler)
  await client.admin_flat(account_id="acc-1", market="CRYPTO", gateway="BINANCE")
  body = captured["body"].replace(" ", "")
  assert '"account_id":"acc-1"' in body
  assert '"market":"CRYPTO"' in body
  assert '"gateway":"BINANCE"' in body
  await client.aclose()


async def test_broadcast_subscribe_unsubscribe_status_paths():
  seen = []

  def handler(request: httpx.Request) -> httpx.Response:
    seen.append((request.method, request.url.path))
    return httpx.Response(200, json={"subscribed": True})

  client = _client(handler)
  await client.subscribe_broadcast(555)
  await client.unsubscribe_broadcast(555)
  await client.get_broadcast_subscription(555)
  assert seen == [
    ("POST", "/v1/telegram/555/broadcast/subscribe"),
    ("POST", "/v1/telegram/555/broadcast/unsubscribe"),
    ("GET", "/v1/telegram/555/broadcast"),
  ]
  await client.aclose()


async def test_broadcast_subscribe_all_unsubscribe_all_paths():
  seen = []

  def handler(request: httpx.Request) -> httpx.Response:
    seen.append((request.method, request.url.path))
    return httpx.Response(200, json={"subscribed": True, "accounts": 3})

  client = _client(handler)
  assert await client.subscribe_all_broadcast(555) == {
    "subscribed": True,
    "accounts": 3,
  }
  await client.unsubscribe_all_broadcast(555)
  assert seen == [
    ("POST", "/v1/telegram/555/broadcast/subscribe-all"),
    ("POST", "/v1/telegram/555/broadcast/unsubscribe-all"),
  ]
  await client.aclose()


async def test_broadcast_all_is_none_when_nothing_is_linked():
  """The broker answers 404 for a user with no account; the bot sees None."""

  def handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(404, json={"detail": "No account linked"})

  client = _client(handler)
  assert await client.subscribe_all_broadcast(555) is None
  assert await client.unsubscribe_all_broadcast(555) is None
  await client.aclose()


async def test_admin_link_telegram_path_and_body():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["body"] = request.content.decode()
    return httpx.Response(200, json={"account_id": "acc-1", "linked_user_ids": ["999"]})

  client = _admin_client(handler)
  res = await client.admin_link_telegram("3fa85f64-5717-4562-b3fc-2c963f66afa6", 999)
  assert res["linked_user_ids"] == ["999"]
  assert captured["path"] == (
    "/admin/accounts/3fa85f64-5717-4562-b3fc-2c963f66afa6/link-telegram"
  )
  assert '"telegram_user_id":999' in captured["body"].replace(" ", "")
  await client.aclose()


async def test_admin_rotate_settings_toggle_paths():
  seen = []

  def handler(request: httpx.Request) -> httpx.Response:
    seen.append(request.url.path)
    return httpx.Response(200, json={"account_id": "acc-1", "link_token": "t"})

  client = _admin_client(handler)
  await client.admin_rotate_token("3fa85f64-5717-4562-b3fc-2c963f66afa6")
  await client.admin_get_settings()
  await client.admin_toggle_setting("block-signal")
  assert seen == [
    "/admin/accounts/3fa85f64-5717-4562-b3fc-2c963f66afa6/link-token/rotate",
    "/admin/settings",
    "/admin/settings/block-signal",
  ]
  await client.aclose()


async def test_get_strategy_magic_map_path():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["method"] = request.method
    return httpx.Response(
      200,
      json={"setting": "strategy_magic_map", "value": '{"MT5_GOLD_M5_V1": 20260409}'},
    )

  client = _admin_client(handler)
  result = await client.get_strategy_magic_map()
  assert result["value"] == '{"MT5_GOLD_M5_V1": 20260409}'
  assert captured["path"] == "/admin/settings/strategy-magic-map"
  assert captured["method"] == "GET"
  await client.aclose()


async def test_set_strategy_magic_map_posts_map():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["method"] = request.method
    captured["body"] = request.content.decode()
    return httpx.Response(
      200,
      json={"setting": "strategy_magic_map", "value": '{"MT5_GOLD_M5_V1": 20260409}'},
    )

  client = _admin_client(handler)
  result = await client.set_strategy_magic_map({"MT5_GOLD_M5_V1": 20260409})
  assert result.data["setting"] == "strategy_magic_map"
  assert captured["path"] == "/admin/settings/strategy-magic-map"
  assert captured["method"] == "POST"
  body = captured["body"].replace(" ", "")
  assert '"magic_map":{"MT5_GOLD_M5_V1":20260409}' in body
  await client.aclose()


async def test_set_strategy_magic_map_keeps_the_reason_of_a_refusal():
  def handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(409, json={"detail": "FX cannot have 1"})

  client = _admin_client(handler)
  answer = await client.set_strategy_magic_map({"X": 1})
  assert (answer.data, answer.reason) == (None, "FX cannot have 1")
  await client.aclose()


async def test_get_crypto_allowed_symbol_path():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["method"] = request.method
    return httpx.Response(
      200, json={"setting": "crypto_allowed_symbol", "value": "BTC,ETH"}
    )

  client = _admin_client(handler)
  result = await client.get_crypto_allowed_symbol()
  assert result == {"setting": "crypto_allowed_symbol", "value": "BTC,ETH"}
  assert captured["path"] == "/admin/settings/crypto-allowed-symbol"
  assert captured["method"] == "GET"
  await client.aclose()


async def test_set_crypto_allowed_symbol_posts_symbols_list():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["method"] = request.method
    captured["body"] = request.content.decode()
    return httpx.Response(
      200, json={"setting": "crypto_allowed_symbol", "value": "BTC,ETH"}
    )

  client = _admin_client(handler)
  result = await client.set_crypto_allowed_symbol(["btc", "eth"])
  assert result["value"] == "BTC,ETH"
  assert captured["path"] == "/admin/settings/crypto-allowed-symbol"
  assert captured["method"] == "POST"
  assert '"symbols":["btc","eth"]' in captured["body"].replace(" ", "")
  await client.aclose()


async def test_get_crypto_max_leverage_path():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["method"] = request.method
    return httpx.Response(200, json={"setting": "crypto_max_leverage", "value": "10"})

  client = _admin_client(handler)
  result = await client.get_crypto_max_leverage()
  assert result == {"setting": "crypto_max_leverage", "value": "10"}
  assert captured["path"] == "/admin/settings/crypto-max-leverage"
  assert captured["method"] == "GET"
  await client.aclose()


async def test_set_crypto_max_leverage_posts_default_leverage():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["method"] = request.method
    captured["body"] = request.content.decode()
    return httpx.Response(200, json={"setting": "crypto_max_leverage", "value": "20"})

  client = _admin_client(handler)
  result = await client.set_crypto_max_leverage(20)
  assert result["value"] == "20"
  assert captured["path"] == "/admin/settings/crypto-max-leverage"
  assert captured["method"] == "POST"
  assert '"default_leverage":20' in captured["body"].replace(" ", "")
  await client.aclose()


async def test_set_crypto_max_leverage_broker_422_returns_none():
  def handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(422, json={"detail": "bad"})

  client = _admin_client(handler)
  assert await client.set_crypto_max_leverage(-1) is None
  await client.aclose()


async def test_get_private_reply_notify_path():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["method"] = request.method
    return httpx.Response(
      200,
      json={
        "setting": "private_broadcast_reply_notify",
        "value": "1",
        "state": "ENABLED",
      },
    )

  client = _admin_client(handler)
  result = await client.get_private_reply_notify()
  assert result["state"] == "ENABLED"
  assert captured["path"] == "/admin/settings/private-reply-notify"
  assert captured["method"] == "GET"
  await client.aclose()


async def test_set_private_reply_notify_posts_enabled_flag():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["method"] = request.method
    captured["body"] = request.content.decode()
    return httpx.Response(
      200,
      json={
        "setting": "private_broadcast_reply_notify",
        "value": "0",
        "state": "DISABLED",
      },
    )

  client = _admin_client(handler)
  result = await client.set_private_reply_notify(False)
  assert result["state"] == "DISABLED"
  assert captured["path"] == "/admin/settings/private-reply-notify"
  assert captured["method"] == "POST"
  assert '"enabled":false' in captured["body"].replace(" ", "")
  await client.aclose()


async def test_get_public_reply_notify_path():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["method"] = request.method
    return httpx.Response(
      200,
      json={
        "setting": "public_broadcast_reply_notify",
        "value": "1",
        "state": "ENABLED",
      },
    )

  client = _admin_client(handler)
  result = await client.get_public_reply_notify()
  assert result["state"] == "ENABLED"
  assert captured["path"] == "/admin/settings/public-reply-notify"
  assert captured["method"] == "GET"
  await client.aclose()


async def test_set_public_reply_notify_posts_enabled_flag():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["method"] = request.method
    captured["body"] = request.content.decode()
    return httpx.Response(
      200,
      json={
        "setting": "public_broadcast_reply_notify",
        "value": "1",
        "state": "ENABLED",
      },
    )

  client = _admin_client(handler)
  result = await client.set_public_reply_notify(True)
  assert result["state"] == "ENABLED"
  assert captured["path"] == "/admin/settings/public-reply-notify"
  assert captured["method"] == "POST"
  assert '"enabled":true' in captured["body"].replace(" ", "")
  await client.aclose()


async def test_admin_prefix_applied():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    return httpx.Response(200, json=[])

  client = _admin_client(handler, api_prefix="sec")
  await client.admin_list_accounts()
  assert captured["path"] == "/sec/v1/accounts"
  await client.aclose()


# ── Closed broadcast message expiry ─────────────────────────────────


@pytest.mark.parametrize(
  ("call", "method", "path", "body"),
  [
    (
      lambda client: client.get_closed_message_expiry(),
      "GET",
      "/admin/settings/closed-message-expiry",
      None,
    ),
    (
      lambda client: client.set_closed_message_expiry(False),
      "POST",
      "/admin/settings/closed-message-expiry",
      {"enabled": False},
    ),
    (
      lambda client: client.get_public_reply_ttl(),
      "GET",
      "/admin/settings/public-reply-ttl",
      None,
    ),
    (
      lambda client: client.set_public_reply_ttl(0),
      "POST",
      "/admin/settings/public-reply-ttl",
      {"seconds": 0},
    ),
    (
      lambda client: client.get_closed_message_ttl(),
      "GET",
      "/admin/settings/closed-message-ttl",
      None,
    ),
    (
      lambda client: client.set_closed_message_ttl(86400),
      "POST",
      "/admin/settings/closed-message-ttl",
      {"seconds": 86400},
    ),
  ],
)
async def test_closed_message_endpoints(call, method, path, body):
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    captured["method"] = request.method
    captured["body"] = json.loads(request.content) if request.content else None
    return httpx.Response(200, json={"value": "1"})

  client = _admin_client(handler)
  assert await call(client) == {"value": "1"}
  assert captured == {"path": path, "method": method, "body": body}
  await client.aclose()


# ── Looking one signal up by its id ─────────────────────────────────


async def test_find_signal_asks_the_users_own_path():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    return httpx.Response(200, json={"signal_uxid": "4330216F2E02A8B9"})

  client = _client(handler)
  answered, trade = await client.find_signal(7, "4330216F2E02A8B9")
  assert (answered, trade) == (True, {"signal_uxid": "4330216F2E02A8B9"})
  assert captured["path"] == "/v1/telegram/7/signals/4330216F2E02A8B9"
  await client.aclose()


async def test_find_signal_tells_an_unknown_id_from_an_unreachable_broker():
  """One is a typo to fix, the other a command to run again."""

  def missing(request: httpx.Request) -> httpx.Response:
    return httpx.Response(404, json={"detail": "No broadcast found"})

  def unreachable(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("broker down")

  client = _client(missing)
  assert await client.find_signal(7, "4330216F2E02A8B9") == (True, None)
  await client.aclose()

  client = _client(unreachable)
  assert await client.find_signal(7, "4330216F2E02A8B9") == (False, None)
  await client.aclose()


async def test_find_broadcast_signal_asks_the_admin_path():
  captured = {}

  def handler(request: httpx.Request) -> httpx.Response:
    captured["path"] = request.url.path
    return httpx.Response(200, json={"signal_uxid": "4330216F2E02A8B9", "chats": []})

  client = _admin_client(handler)
  answered, trade = await client.find_broadcast_signal("4330216F2E02A8B9")
  assert answered and trade == {"signal_uxid": "4330216F2E02A8B9", "chats": []}
  assert captured["path"] == "/admin/broadcast-messages/4330216F2E02A8B9"
  await client.aclose()


async def test_find_broadcast_signal_tells_unknown_from_unreachable():
  def missing(request: httpx.Request) -> httpx.Response:
    return httpx.Response(404, json={"detail": "No broadcast found"})

  def unreachable(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("broker down")

  client = _admin_client(missing)
  assert await client.find_broadcast_signal("4330216F2E02A8B9") == (True, None)
  await client.aclose()

  client = _admin_client(unreachable)
  assert await client.find_broadcast_signal("4330216F2E02A8B9") == (False, None)
  await client.aclose()


async def test_worker_key_answers_keep_the_brokers_reason():
  seen = []

  def handler(request: httpx.Request) -> httpx.Response:
    seen.append((request.method, request.url.path, json.loads(request.content)))
    if request.method == "PUT":
      return httpx.Response(200, json={"name": "tung"})
    return httpx.Response(409, json={"detail": "'tung' already has a key"})

  client = _admin_client(handler)
  refused = await client.issue_worker_key("tung", None)
  assert refused.data is None and refused.reason == "'tung' already has a key"
  assert refused.unsure is False
  assert (await client.set_worker_strategies("tung", [])).data == {"name": "tung"}
  # A key may be typed to find a worker; it must not end up in a URL.
  await client.match_workers("11111111-2222-4333-8444-555555555555")

  assert seen == [
    ("POST", "/admin/worker-keys", {"name": "tung", "strategies": None}),
    ("PUT", "/admin/worker-keys/tung/strategies", {"strategies": []}),
    (
      "POST",
      "/admin/worker-keys/match",
      {"selector": "11111111-2222-4333-8444-555555555555"},
    ),
  ]
  await client.aclose()


async def test_a_worker_key_request_that_got_no_answer_is_unsure():
  def handler(request: httpx.Request) -> httpx.Response:
    raise httpx.ReadTimeout("too slow", request=request)

  client = _admin_client(handler)
  answer = await client.revoke_workers(["id"])
  assert answer.data is None and answer.unsure is True
  await client.aclose()
