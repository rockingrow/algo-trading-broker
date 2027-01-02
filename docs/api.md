# API

## Interactive docs (Swagger / OpenAPI)

FastAPI auto-generates interactive API documentation. With the server running:

| Page | URL | Notes |
| ---- | --- | ----- |
| Swagger UI | `http://localhost:80/docs` | Try endpoints; click **Authorize** to set `X-API-KEY`. |
| ReDoc | `http://localhost:80/redoc` | Read-only reference. |
| OpenAPI schema | `http://localhost:80/openapi.json` | Raw spec. |

Set `DOCS_ENABLED=false` in `.env` to disable all three in production.

## URL Prefixes

All routes are grouped under versioned or purpose-scoped prefixes:

| Prefix | Router | Description |
| ------ | ------ | ----------- |
| `/v1` | API | Public API endpoints (accounts, trades, health) |
| `/admin` | Admin | Management endpoints (settings, trading actions) |
| `/secret` | Webhook | Signal webhook receiver (TradingView, QTE) |

If `BROKER_API_PREFIX` is set (e.g. `abc123xyz`), every route is mounted under that secret segment:

```text
/abc123xyz/v1/health
/abc123xyz/v1/accounts
/abc123xyz/admin/flat
/abc123xyz/secret/webhook
```

The prefix acts as a URL secret — an attacker who knows the IP or domain still cannot enumerate endpoints without it. Leave blank to use the default paths.

## Authentication

Management endpoints require an API key passed in the `X-API-KEY` header, validated against `BROKER_API_KEY`:

```bash
curl http://localhost:80/v1/accounts -H "X-API-KEY: $BROKER_API_KEY"
```

Missing or invalid keys return `401 Unauthorized`. If `BROKER_API_KEY` is unset, protected endpoints return `500`. The `/v1/health` and `/secret/webhook` endpoints are **not** key-protected (`/secret/webhook` uses its own in-payload `token`).

| Endpoint | Auth |
| -------- | ---- |
| `GET /v1/health` | None |
| `POST /secret/webhook` | In-payload `token` (must equal `WEBHOOK_SECRET`) |
| `GET /v1/accounts` | `X-API-KEY` |
| `POST /admin/accounts` | `X-API-KEY` |
| `GET /v1/{account_id}/trades` | `X-API-KEY` |
| `POST /admin/settings/block-signal` | `X-API-KEY` |
| `POST /admin/settings/silent-signal` | `X-API-KEY` |
| `POST /admin/settings/include-signal-raw` | `X-API-KEY` |
| `POST /admin/settings/crypto-allowed-symbol` | `X-API-KEY` |
| `GET /admin/settings/crypto-allowed-symbol` | `X-API-KEY` |
| `POST /admin/settings/crypto-max-leverage` | `X-API-KEY` |
| `GET /admin/settings/crypto-max-leverage` | `X-API-KEY` |
| `GET /admin/settings/strategy-magic-map` | `X-API-KEY` |
| `POST /admin/settings/strategy-magic-map` | `X-API-KEY` |
| `POST /admin/settings/notification-timezone` | `X-API-KEY` |
| `GET /admin/settings/notification-timezone` | `X-API-KEY` |
| `GET /admin/settings` | `X-API-KEY` |
| `POST /admin/flat` | `X-API-KEY` |
| `GET /admin/broadcast-messages` | `X-API-KEY` |
| `POST /admin/broadcast-messages/clean` | `X-API-KEY` |
| `POST /admin/accounts/{account_uuid}/link-token/rotate` | `X-API-KEY` |
| `POST /admin/accounts/{account_uuid}/link-telegram` | `X-API-KEY` |
| `POST /v1/telegram/link` | `X-API-KEY` |
| `GET /v1/telegram/{telegram_user_id}` | `X-API-KEY` |
| `GET /v1/telegram/{telegram_user_id}/accounts` | `X-API-KEY` |
| `POST /v1/telegram/{telegram_user_id}/active-account` | `X-API-KEY` |
| `GET /v1/telegram/{telegram_user_id}/trades` | `X-API-KEY` |
| `GET /v1/telegram/{telegram_user_id}/trades/export` | `X-API-KEY` |
| `GET /v1/telegram/{telegram_user_id}/trades/{trade_id}` | `X-API-KEY` |
| `POST /v1/telegram/{telegram_user_id}/trades/{trade_id}/exit` | `X-API-KEY` |
| `GET /v1/telegram/{telegram_user_id}/positions` | `X-API-KEY` |
| `GET /v1/telegram/{telegram_user_id}/prop-stats` | `X-API-KEY` |
| `POST /v1/telegram/{telegram_user_id}/prop-stats/reset` | `X-API-KEY` |
| `POST /v1/telegram/{telegram_user_id}/commands/flat` | `X-API-KEY` |
| `POST /v1/telegram/{telegram_user_id}/commands/prevent` | `X-API-KEY` |
| `POST /v1/telegram/{telegram_user_id}/unlink` | `X-API-KEY` |
| `GET /v1/telegram/{telegram_user_id}/broadcast` | `X-API-KEY` |
| `POST /v1/telegram/{telegram_user_id}/broadcast/subscribe` | `X-API-KEY` |
| `POST /v1/telegram/{telegram_user_id}/broadcast/unsubscribe` | `X-API-KEY` |
| `POST /v1/telegram/{telegram_user_id}/broadcast/subscribe-all` | `X-API-KEY` |
| `POST /v1/telegram/{telegram_user_id}/broadcast/unsubscribe-all` | `X-API-KEY` |

The three `…/broadcast` endpoints act on the caller's **active account** (the one
`POST …/active-account` selects), like `/flat` or `/maxorders`: the live trade
card opt-in is per account, so `subscribe` on account A leaves account B alone.
They answer `404` when the user has no linked account. Each response carries
`subscribed` plus the account it was read from or written to —
`account_id`, `market`, `gateway` — because the caller may have switched
accounts since it last resolved one.

`…/broadcast/subscribe-all` and `…/broadcast/unsubscribe-all` are the bulk form
(the bot's `/subscribeall` and `/unsubscribeall`): one `UPDATE` of
`trade_cards_enabled` over **every** `account_bot_links` row the caller holds, so
they need no active account. They answer `{"subscribed": bool, "accounts": n}`,
where `n` is how many links the switch covered; `404` when the caller holds none,
`500` when the write failed. A link made afterwards starts off — the bulk switch
is not a standing preference.

---

## GET `/v1/health`

Returns `{"status": "ok"}`. No authentication required.

---

## POST `/secret/webhook`

The optional top-level `exit_reason` describes a close. For example,
`H6_RED_CANDLE` means a strong bearish six-hour candle triggered the exit.
Only the first 128 trimmed characters are forwarded. This annotation does
not change execution or replay identity.

Receives signals from **TradingView** and from **[Quant-Trading-Engine](https://github.com/rockingrow/quant-trading-engine)** — one endpoint, one payload schema, one `token`, no per-producer branch anywhere downstream. Verifies the in-payload `token` against `WEBHOOK_SECRET` (constant-time; `500` when the secret is not configured, `401` when it does not match) and pushes the raw envelope onto the JetStream `SIGNALS` stream (`SIGNALS.<strategy>`). Responds `202 Accepted` (`status=queued`) as soon as JetStream ack-s the write. Everything else — DB persist, block gate, publish to the `{strategy}` subject, Telegram notification, retries — runs from the background `SignalWorker` and, on failure, the periodic `SignalRetryJob`.

The wait for that ack is capped at `WEBHOOK_ENQUEUE_TIMEOUT`: past it the response is still `202`, with `status=deferred`, and the enqueue is retried in the background (see [JetStream signal pipeline](nats.md#jetstream-signal-pipeline)). `503` means the enqueue failed *and* could not be deferred — the signal was dropped.

**Example Payload:**

```json
{
  "token": "your_secure_token",
  "strategy": "wt_cross_v1",
  "signal_uxid": "9f2c4b7e18a3d605",
  "symbol": "XAUUSD",
  "timeframe": "M5",
  "timestamp": "2026-06-02T10:00:00Z",
  "position": {
    "action": "LONG",
    "price": 1900.5,
    "quantity": 0.1,
    "sl": 1890.0,
    "tp1": 1920.0,
    "tp2": 1950.0,
    "use_equity_sizing": true,
    "is_running": true,
    "is_scale_position": true,
    "scaling": {
      "tp": 0.5,
      "sl": 0.5,
      "quantity": 0.5
    }
  },
  "indicators": {
    "wt1": 12.5,
    "wt2": 10.2,
    "ema200": 1880.0
  },
  "inputs": {
    "risk_percent": 1.0,
    "use_session": true
  }
}
```

**Supported Actions:** `LONG`, `SHORT`, `TP1`, `TP2`, `TP`, `R_SL`, `SL`, `FLAT`.

`TP` is the one exit of a **single-target** trade: a full close, handled by the
worker exactly as `TP2`. Its entry carries the target as `position.tp` instead
of `tp1`/`tp2` — see [Position fields](#position-fields--tp1tp2sl-vs-scaling).

**`timestamp` (required, and it has to be fresh for an entry):** the moment the
producer made the decision. A payload without one (or with `null` / `""`) is
rejected with `422` on this endpoint, and an envelope published straight onto
`SIGNALS.<strategy>` is terminated. Send ISO-8601 with an offset (`2026-06-02T10:00:00Z`);
a value with no offset is read as UTC.

A **`LONG` / `SHORT`** whose `timestamp` is more than `SIGNAL_MAX_AGE_SECONDS`
(default `60`) from the broker's clock — in the past, or ahead of it — is refused
when the `SignalWorker` first handles it: it is stored as a `REJECTED` signal,
nothing reaches a worker, and the operator channel gets a `Broker signal
rejected` line. The request itself is still answered `202`, because the check
lives in the worker (the same one a NATS publisher goes through), not in the
request path; the `REJECTED` row is how the decision is read back afterwards.
The age is measured when the signal is first handled, so an envelope that waited
out a broker restart is refused as well. Closes (`TP1`, `TP2`, `TP`, `R_SL`, `SL`,
`FLAT`) are never refused for their age, because a late exit still has a position
to close — but a close whose cycle's **entry** was rejected is refused too, since
nothing was opened for it to close.

**Alerts posted here are not held to that limit by default.** The limit was
written for producers that stamp the moment a decision was made and publish it
immediately, so it covers signals published straight onto `SIGNALS.<strategy>`;
a TradingView template that interpolates the bar's *open* time would otherwise
have every entry on an M5 chart refused. Set
`SIGNAL_MAX_AGE_GATES_WEBHOOK=true` once your templates are known to send the
time the alert **fires** (`{{timenow}}`). `SIGNAL_MAX_AGE_SECONDS=0` turns the
limit off for every path.

**`signal_uxid` (optional, and worth sending):** a 16-character hex short uuid the
TradingView strategy generates once per *trade cycle* and reuses across
every action of that cycle — the `LONG` entry, its `TP1`, `TP2`, `SL`, and
the closing `FLAT` all carry the same `signal_uxid`. That is what ties the
whole trade to one edited-in-place Telegram broadcast message (each new
action also replying a two-line notice under it — see
[Broadcast update notices](telegram.md#broadcast-update-notices-the-reply-under-an-edited-message)).
A payload that omits it — or sends `null`, `""` or whitespace, which a
TradingView template interpolating an empty placeholder does — gets a fresh id
per alert, which degrades to one Telegram message per signal rather than one per
cycle. Anything present but malformed is rejected with `422` instead of being
accepted, because an id that collides against a real cycle would merge two
unrelated trades into one message.

**Case:** `[0-9A-F]{16}` is the shape on the wire and in the database. Input is
upper-cased before it is validated, so `9f2c4b7e18a3d605` and
`9F2C4B7E18A3D605` are the same id and both are accepted — but the broker
stores, publishes and prints the **uppercase** form, so that is what a worker
sees and what a log line or a Telegram message quotes. A letter past `F` is not
accepted in either case: a uxid is a slice of a UUID4's hex, so one never occurs
in a real id, and a producer that mints its own outside that alphabet (NATS
publishers do mint their own) has its signal rejected at ingress. On the HTTP
path that rejection is a `422` the caller sees; a producer publishing straight
onto `SIGNALS.<strategy>` only sees the envelope terminated, so it should mint
ids in this shape rather than discover the constraint at delivery time. The
per-signal `signal_id` the broker mints on persist is still unique per
alert (workers keep deduping on it) — the two ids serve different jobs and
both travel on every downstream NATS payload.

**Re-sending an identical alert is safe.** The broker keys each alert by a
digest of the payload (`token` excluded), so delivering a byte-identical body
again — a retried POST, a replayed alert — resolves to the signal already
persisted instead of minting a second `signal_id`: no further message reaches a
worker and the cycle's Telegram message gains no second line. Change any field
(price, quantity, a level, the timestamp) and it is a different alert. See
[One alert, one `signal_id`](nats.md#one-alert-one-signal_id).

**Several cycles on one symbol + strategy at the same time:** a producer may
run more than one trade on the same `symbol` + `strategy` concurrently. Each
one mints its own `signal_uxid` and carries the full action trail from entry to
exit under that id; the broker keys a cycle on `(symbol, strategy,
signal_uxid)`, so the concurrent trades stay separate records and separate
Telegram messages, and a `TP1` belonging to one of them never lands on
another. Nothing else about the payload changes — the producer only has to keep
one `signal_uxid` per trade and not reuse it for a second, overlapping trade on
the same symbol and strategy.

### Position fields — `tp1`/`tp2`/`sl` vs `scaling`

A TradingView strategy can contain **multiple sub-strategies** running under the same parent strategy name. Each sub-strategy may apply different risk/reward profiles to the same signal — for example, a `LOW_RR_TIER` sub-strategy is designed to catch entries more frequently but accepts a tighter TP and higher relative risk, which means the effective TP, SL, and quantity differ from the base signal values.

To support this, the `position` block carries two sets of exit levels:

| Field | Purpose |
| ----- | ------- |
| `tp1`, `tp2`, `sl` | Base levels from the **primary** strategy logic. `tp1` is a partial close the worker runs only on a `TP1` signal; `tp2` is rested on the order. |
| `tp` | A **single-target** entry's one take-profit, sent *instead of* `tp1`/`tp2` and rested on the order the same way. A position may carry both shapes: the broker routes signals and never judges a bracket, and the worker then rests `tp2` and keeps `tp` unused. The trade's exit is the `TP` action. A legacy entry with `tp2` and no `tp1` is still a single target and still closes with `TP2`. |
| `risk_levels` | The same entry at other risks, keyed `"1"` to `"5"`, where level N risks N percent. Each holds `quantity`, `sl` and `risk_percent`, plus `price` and `tp` or `tp1`/`tp2`. Optional, entries only. The fields above stay the book's default and are all a public broadcast shows; the private one lists the levels too; a worker takes one of the levels when its account's [`risk_level`](nats.md#account-settings) or its own `.env` says so. A level the broker cannot read is dropped and logged, the signal still goes out. |
| `use_equity_sizing` | `true` when the worker should size the position off account **equity** (balance + floating P/L) instead of the plain balance. Optional — omitted (or `null`) leaves the worker's own default in place. Forwarded as-is on the NATS `SIGNAL` payload. |
| `is_scale_position` | `true` when a sub-strategy wants to **scale into** an existing open position rather than open a new one. |
| `scale_strategy` | Name of the sub-strategy that triggered the scale-in (e.g. `LOW_RR_TIER`). Lets workers apply sub-strategy-specific position sizing or risk rules. |
| `scaling.tp`, `scaling.sl`, `scaling.quantity` | **Multipliers** the scale-in leg was built with (`0.5` = half the distance or size), never price levels or lots. The sender has already applied them, so `tp1`/`tp2`/`sl`/`quantity` in the same payload are final and a worker trades them as sent. The one exception is a worker that sizes entries from risk itself: it multiplies its own volume by `scaling.quantity`. Forwarded on the NATS `SIGNAL` payload only when `is_scale_position` is `true`. |

**Example flow:** a full-size `LONG` at `1900` would carry `tp1=1950, sl=1890, quantity=0.1`. The embedded `LOW_RR_TIER` sub-strategy adds to the position with half of each: the webhook sends `tp1=1925, sl=1895, quantity=0.05`, sets `is_scale_position=true` and `scale_strategy="LOW_RR_TIER"`, and states `scaling={"tp": 0.5, "sl": 0.5, "quantity": 0.5}`.

---

## GET `/v1/accounts`

Returns all trading accounts ordered by most recent activity. Requires the `X-API-KEY` header.

**Response:**

```json
[
  {
    "id": "uuid",
    "account_id": "12345678",
    "account_name": "Demo Account",
    "account_balance": 10000.0,
    "market": "FOREX",
    "gateway": "MT5",
    "last_activity_at": "2024-03-20T10:05:00Z",
    "link_token": "b5dc0374-9639-4861-acf4-2d239aa5c1b4",
    "linked_user_ids": ["123456789"],
    "createdAt": "2024-03-01T00:00:00Z",
    "updatedAt": "2024-03-20T10:05:00Z"
  }
]
```

`link_token` is the account's currently valid invite secret (joined in from
`account_link_tokens`) — hand it to a user so they can link the bot.
`linked_user_ids` lists every bot user already linked to the account (from
`account_bot_links`); it is empty for an unclaimed account, and can hold more
than one id since an account may be managed by several people.

The broker creates or updates accounts on worker connection and on each `TRADE` event. An admin can also register one via `POST /admin/accounts` before the worker connects. The broker uses `<market>-<gateway>-<account_id>` to address `SYSTEM` messages.

`account_id` alone is **not** unique — the same bare id can exist under a different `market`/`gateway` pair (two unrelated real accounts, e.g. an MT5 login and a Binance account, can coincidentally share a number). The unique key is the full `(market, gateway, account_id)` triple.

---

## POST `/admin/accounts`

Manually registers an account — `market`, `gateway`, and an `account_id` chosen by the admin — before it has ever traded or its worker has connected, so a link token can be handed to the end-user right away. Requires the `X-API-KEY` header.

**Request Body:**

```json
{
  "market": "CRYPTO",
  "gateway": "BINANCE",
  "account_id": "7654321",
  "account_name": "Main Crypto"
}
```

`FOREX` accepts `MT5` and `CTRADER`. `CRYPTO` accepts only `BINANCE`. Other combinations return `422`.

For cTrader register the Open API `ctidTraderAccountId` as a decimal string.
It is the Worker's `[ctrader].account_id`. The displayed `traderLogin` is
separate. Using it here can create a second account with different links and
settings. [Trade reports](nats.md#trade-events) use the same bare account ID.
The [handshake](nats.md#system-handshake) uses the full worker ID.

`account_id` may not contain `:` or whitespace (it's embedded verbatim in the Telegram bot's callback data) and must be at most 50 characters. The endpoint returns `409` if the `(market, gateway, account_id)` triple already exists. The same ID on MT5 and cTrader identifies two distinct accounts.

**Response** (`201`): the created account, shaped like a row in [`GET /v1/accounts`](#get-v1accounts) — including a freshly generated `link_token`.

---

## GET `/v1/{account_id}/trades`

Trades expose nullable `realized_pnl` (net position result in account
currency) and `exit_reason` (strategy explanation). Historical rows
remain null when the worker supplied neither field.

Returns a paginated list of trades for the given account. Requires the `X-API-KEY` header.

> **Note:** filters by bare `account_id` only. If that id has been reused across gateways (see above), this can match trades from more than one account — pass a `account_id` you know is unambiguous, or avoid reusing ids across gateways.

**Query Parameters:**

| Parameter | Default | Description |
| --------- | ------- | ----------- |
| `limit` | `20` | Number of results (1–100) |
| `offset` | `0` | Skip this many rows |
| `order` | `desc` | Sort direction: `asc` or `desc` |
| `order_by` | `updatedAt` | Sort column: `updatedAt`, `createdAt`, `status`, `symbol` |

**Response:**

```json
{
  "data": [
    {
      "id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
      "account_id": "MT5-12345678",
      "account_leverage": 100,
      "account_balance_init": 10000.0,
      "account_balance": 10250.75,
      "ref_id": "987654321",
      "comment": null,
      "strategy_code": "LONG|SIG-001",
      "gateway_return_code": 0,
      "strategy": "BTC-M15",
      "symbol": "BTCUSDT",
      "action": "LONG",
      "price": 65000.0,
      "quantity": 0.01,
      "sl": 63000.0,
      "tp1": 67000.0,
      "tp2": 69000.0,
      "is_running": true,
      "risk_percent": 1.0,
      "status": "OPENED",
      "reject_reason": null,
      "createdAt": "2026-06-01T08:00:00Z",
      "updatedAt": "2026-06-02T09:30:00Z"
    }
  ],
  "page": {
    "total": 42,
    "limit": 20,
    "offset": 0,
    "order": "desc",
    "order_by": "updatedAt"
  }
}
```

---

## POST `/admin/settings/block-signal`

Toggles the `SIGNAL_BLOCKED` broker setting between `"1"` (new entries blocked) and `"0"` (everything forwarded). A blocked `LONG` / `SHORT` is stored as `REJECTED` and reaches no worker; the TP, SL and `FLAT` of trades already sent still go out, see [the block gate](nats.md#jetstream-signal-pipeline). Requires the `X-API-KEY` header. Does not require a restart. Sends a Telegram notification on change.

---

## POST `/admin/settings/silent-signal`

Toggles the `SILENT_SIGNAL` broker setting between `"1"` (Telegram notifications muted) and `"0"` (notifications active). Useful for pausing alerts without disabling Telegram entirely. Requires the `X-API-KEY` header.

---

## POST `/admin/settings/include-signal-raw`

Toggles the `NOTIFICATION_INCLUDE_SIGNAL_RAW` setting. When enabled (`"1"`), Telegram signal notifications include the full `indicators` and `inputs` blocks. Requires the `X-API-KEY` header.

---

## POST `/admin/settings/crypto-allowed-symbol`

Sets the `crypto_allowed_symbol` broker setting pushed to crypto workers via `SYSTEM.CRYPTO_LEVERAGE_INIT`. Requires the `X-API-KEY` header.

**Request Body:**

```json
{
  "symbols": ["BTC", "ETH"]
}
```

Symbols are upper-cased, trimmed, and de-duplicated before being stored as a comma-separated string. At least one non-empty symbol is required (`422` otherwise).

On success the broker also **pushes** a targeted `SYSTEM.CRYPTO_LEVERAGE_INIT` to each crypto account by its `<market>-<gateway>-<account_id>` worker id (see [Live config push on admin update](nats.md#live-config-push-on-admin-update)), so already-running workers apply the new list immediately. That message also carries `crypto_max_leverage` read from the DB, so it is skipped (and logged) until that setting is configured. A worker that *connects* right after this call may still read the previous value from `SystemEventConsumer`'s up-to-30s cache.

---

## POST `/admin/settings/crypto-max-leverage`

Sets the `crypto_max_leverage` broker setting pushed to crypto workers via `SYSTEM.CRYPTO_LEVERAGE_INIT`. Requires the `X-API-KEY` header.

**Request Body:**

```json
{
  "default_leverage": 10
}
```

`default_leverage` must be a positive integer (`422` otherwise).

On success the broker also **pushes** a targeted `SYSTEM.CRYPTO_LEVERAGE_INIT` to each crypto account by its `<market>-<gateway>-<account_id>` worker id (see [Live config push on admin update](nats.md#live-config-push-on-admin-update)), so already-running workers apply the new leverage immediately. That message also carries `crypto_allowed_symbol` read from the DB, so it is skipped (and logged) until that setting is configured. A worker that *connects* right after this call is still subject to the same up-to-30s cache as `crypto-allowed-symbol`.

---

## GET `/admin/settings/max-open-orders`

Returns the broker-wide `max_open_orders` default — the cap an account inherits when its owner has set none of their own. Requires the `X-API-KEY` header.

```json
{
  "setting": "max_open_orders",
  "value": "5"
}
```

`value` is the number the broker actually resolves to, so an unset or unreadable row reads as the built-in default (`5`) rather than an empty string.

---

## POST `/admin/settings/max-open-orders`

Sets that default. Requires the `X-API-KEY` header.

**Request Body:**

```json
{
  "max_open_orders": 5
}
```

`max_open_orders` must be `0` or more (`422` otherwise); `0` disables the cap for every account that inherits it.

> **⚠️ Seed this before rolling out the worker release that reads it.** The setting is unset on an existing broker, so it resolves to `5` — while the matching worker release stops reading its own `MAX_OPEN_ORDERS` env var. A worker host bootstrapped with `make init` carries `MAX_OPEN_ORDERS=0` from the old `.env.example`, i.e. **uncapped**, so the upgrade would silently start rejecting its entries beyond the 5th. POST the value the fleet is on today (`0` to stay uncapped) and the upgrade is a no-op; tighten the cap deliberately afterwards.

This is the default to **inherit**, so it changes nothing for an account whose owner set their own cap with the bot's `/maxorders` — theirs wins until they clear it. On success the broker pushes a `SYSTEM.WORKER_SETTINGS_UPDATE` carrying each account's *resolved* `settings` block, addressed by its `<market>-<gateway>-<account_id>` worker id, so already-running workers apply the new cap immediately instead of at their next handshake. An account with no `gateway` recorded yet cannot be addressed and is skipped (and logged) — it reads the value from its first handshake, which is also what records the gateway.

---

## GET `/v1/telegram/{telegram_user_id}/settings/max-open-orders`

The cap in force for the caller's **active** account, and where it came from. Requires the `X-API-KEY` header (the bot is the only caller).

```json
{
  "max_open_orders": 3,
  "source": "account",
  "global_max_open_orders": 5
}
```

`source` is `"account"` when the owner set this value and `"global"` when it is inherited — the same number means two different things, and only the first is theirs to clear. `404` when the Telegram user has no linked account.

---

## POST `/v1/telegram/{telegram_user_id}/settings/max-open-orders`

Sets the owner's own cap for that account. Requires the `X-API-KEY` header.

**Request Body:**

```json
{
  "max_open_orders": 3
}
```

| Value | Effect |
| ----- | ------ |
| `3` (any int ≥ 0) | That account is capped at 3 open positions |
| `0` | The cap is disabled for that account |
| `null` | The override is cleared — the account goes back to inheriting the broker-wide default |

A negative value is `422`. The response is the same shape as the `GET`, reporting the effective value after the write.

The value is **persisted before it is published**, like `/commands/prevent`: `accounts.settings` is what every handshake replays, so a DB failure, also one while reading the broker-wide default, fails the call outright (`500`, nothing stored or published), while a failed push still leaves the intent recorded for the worker to pick up when it reconnects. On success the broker pushes the account's resolved `settings` block as a `SYSTEM.WORKER_SETTINGS_UPDATE` so a running worker applies it right away.

---

## GET `/v1/telegram/{telegram_user_id}/settings/risk-level`

The risk level the owner picked for the caller's **active** account. Requires the `X-API-KEY` header.

```json
{ "risk_level": 2 }
```

`1`–`5`: level N risks N percent on every new entry. `0` is the default: the worker follows its own `.env`, which the broker does not know, else the risk of each signal. `404` when the Telegram user has no linked account.

---

## POST `/v1/telegram/{telegram_user_id}/settings/risk-level`

Sets that level. Same body and same response as the `GET`. The body may also name the account it is meant for, `"account_id": "<UUID>"`: when another one is active, nothing is changed and the answer is `409`. The bot always sends it, so a tap cannot reach an account the owner switched to meanwhile. Anything but a whole number from `0` to `5` is `422`. Persisted first and then pushed as a `SYSTEM.WORKER_SETTINGS_UPDATE`, like the cap above, with the same `500` when it cannot be stored. Open positions are not changed.

---

## GET `/v1/telegram/{telegram_user_id}/trades/export`

Every trade of the caller's **active** account as one CSV file, oldest first: the rows behind `GET …/trades`, scoped the same way, without the page limit. Requires the `X-API-KEY` header.

- `Content-Type: text/csv; charset=utf-8`, with a byte order mark so that Excel reads it as UTF-8. `Content-Disposition` names the file after the account, e.g. `trades_FOREX_MT5_12345678.csv`.
- `X-Trade-Count` is the number of trades. `0` comes with a file holding the header row only.
- The columns are the fields of `GET …/trades`. `createdAt` and `updatedAt` become `created_at_utc` and `updated_at_utc`, written `YYYY-MM-DD HH:MM:SS` in UTC.
- Text that a spreadsheet would run as a formula (it starts with `=`, `+`, `-`, `@`, a tab or a line break, leading blanks ignored) gets a `'` in front. Numbers are left alone.
- Numbers have a decimal point and no thousands separator. A spreadsheet set to decimal commas misreads them: Excel takes `156.123` for 156123.

`404` when the Telegram user has no linked account, `503` when the trades cannot be read: a failure never looks like an empty history.

---

## GET `/v1/telegram/{telegram_user_id}/prop-stats`

The prop trading statistics of the caller's **active** account, read from its worker while the caller waits. The broker keeps no copy. Requires the `X-API-KEY` header.

```json
{
  "account_id": "12345678",
  "market": "FOREX",
  "gateway": "MT5",
  "generated_at": "2027-01-01T10:00:00Z",
  "currency": "USD",
  "total": {
    "capital": 10000.0,
    "balance": 1000.0,
    "real_balance": 9880.0,
    "trades": 12,
    "profit": 300.0,
    "loss": 420.0,
    "max_loss": 1000.0,
    "remaining_max_loss": 880.0
  },
  "daily": {
    "day": "2027-01-01",
    "balance": -120.0,
    "trades": 3,
    "profit": 40.0,
    "loss": 160.0,
    "max_daily_loss": 300.0,
    "remaining_daily_loss": 180.0,
    "remaining_daily_equity": 150.0
  },
  "unpriced_exits": 0
}
```

`total.balance` is the amount the worker sizes entries from, `total.real_balance` the live balance on the platform. `loss` is a positive amount. `daily.day` is a UTC day. An amount the worker has no value for is `null`: `total.balance` when live equity sizes the entries, `real_balance` until the platform has been read, and `remaining_max_loss`, `remaining_daily_loss` and `remaining_daily_equity` while their limit does not come into play. A negative `remaining_*` is how far a limit has been exceeded. `unpriced_exits` counts the closed exits the platform reported no PnL for, over all recorded days like the totals. The other numbers miss them.

A failure carries a code: `{"detail": {"code": "WORKER_OFFLINE", "message": "…"}}`.

| Status | `code` | Meaning |
| ------ | ------ | ------- |
| `409` | `PROP_DISABLED` | Prop trading is off on that worker |
| `409` | `WRONG_ACCOUNT` | The worker trades another account |
| `502` | `INVALID_REQUEST` | The worker did not understand the request |
| `502` | `INVALID_REPLY` | The worker's answer is unreadable or about another account |
| `503` | `NO_WORKER` | No worker key is tied to the account. Always so on the shared NATS token, where workers have no login |
| `503` | `WORKER_OFFLINE` | Nobody listens on the worker's subject |
| `503` | `BROKER_DISCONNECTED` | The broker itself has lost NATS; nothing was sent |
| `503` | `UNAVAILABLE` | The worker could not do it right now, or gave a code this broker does not know |
| `504` | `WORKER_TIMEOUT` | The worker is connected but did not answer within 8 s. One that is too old never does |

`404` when the Telegram user has no linked account.

---

## POST `/v1/telegram/{telegram_user_id}/prop-stats/reset`

Has the worker delete every daily row of that account. The totals start again at 0. **It cannot be undone.** Requires the `X-API-KEY` header.

```json
{ "account_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6" }
```

`account_id` is the UUID of the account the user confirmed, and is required: when another one is active, nothing is deleted and the answer is `409` with the code `ACCOUNT_SWITCHED`.

```json
{ "account_id": "12345678", "market": "FOREX", "gateway": "MT5", "deleted_rows": 7 }
```

Failures are those of the `GET`. After `WORKER_TIMEOUT` and `INVALID_REPLY` the rows **may have been deleted**, since only the answer is missing. The same goes for `UNAVAILABLE`, which also stands for a code this broker does not know. After every other code they were not.

---

## GET `/admin/settings/strategy-magic-map`

Returns the current `strategy_magic_map` broker setting as JSON text (`{}` when unset). Requires the `X-API-KEY` header.

**Response Body:**

```json
{
  "setting": "strategy_magic_map",
  "value": "{\"MT5_GOLD_M5_V1\": 20260409, \"SIDEWAY_M15_V1\": 20260617}"
}
```

---

## POST `/admin/settings/strategy-magic-map`

Sets the `strategy_magic_map` broker setting: the strategy → magic-number map sent to every worker in its `WORKER_CONNECTED_ACK` on connect (filtered to the strategies of each worker). Requires the `X-API-KEY` header.

**Request Body:**

```json
{
  "magic_map": {
    "MT5_GOLD_M5_V1": 20260409,
    "SIDEWAY_M15_V1": 20260617
  }
}
```

Values must be integers and at least one entry is required (`422` otherwise), so an accidental empty submission can't wipe the map. `409` when a strategy is newly given the number another strategy has an MT5 position open under: the worker would hold that number back until the position is closed. The map is stored as canonical JSON text. Every worker with a [key of its own](nats.md#worker-keys) is then sent the entries of its strategies in a `WORKER_STRATEGIES_UPDATE`, so a strategy mapped while it runs is traded from the next signal on; the operator channel names any worker that could not be sent it. With the shared token (`NATS_USER` blank) the broker does not know who trades what, and workers pick the map up on their next `WORKER_CONNECTED`. The Telegram bot's `/admin_magicmap` command wraps this endpoint.

---

## POST `/admin/settings/notification-timezone`

Sets the `notification_timezone` broker setting: the UTC offset (in hours) applied to the `Time:` line of Telegram notifications. Requires the `X-API-KEY` header.

**Request Body:**

```json
{
  "utc_offset_hours": 7
}
```

`utc_offset_hours` must be between `-12` and `14` (`422` otherwise). Signal timestamps are normalised to UTC first, then shifted by this offset before formatting, e.g. `Time: 2026-07-06 12:55:00 (UTC+7)`. Defaults to `7` (UTC+7) when unset.

---

## GET `/admin/settings/notification-timezone`

Reads the current `notification_timezone` offset. Requires the `X-API-KEY` header.

**Response:**

```json
{
  "setting": "notification_timezone",
  "value": "7"
}
```

Returns the default `"7"` when the setting is unset or holds an unparseable value, so the caller always gets the offset actually in effect. This is what lets the [Telegram bot](telegram.md) render times in the same zone as broker-sent notifications — the bot talks only to the HTTP API and never reads `broker_settings` itself.

---

## GET / POST `/admin/settings/public-reply-ttl`

Reads or sets how long, in seconds, a reply notice stays in the **public** broadcast chats, counted from its own posting (see [Public replies are deleted after a day](telegram.md#public-replies-are-deleted-after-a-day)). Requires the `X-API-KEY` header.

**Request Body** (`POST`):

```json
{
  "seconds": 86400
}
```

**Response** (both methods):

```json
{
  "setting": "public_broadcast_reply_ttl_seconds",
  "value": "86400"
}
```

`seconds` must be between `3600` and `165600` (46 hours), or `0` to never delete the replies; `422` otherwise. `86400` (1 day) while unset. A new value also applies to the replies already posted and still waiting, from the next hourly sweep.

---

## GET / POST `/admin/settings/closed-message-expiry`

Reads or sets whether the broadcast message of a closed trade expires: cut down to three lines when the trade closes, then edited down to the single line `[CLOSED]Signal: <id>` by a nightly job (see [Closed messages collapse to one line](telegram.md#closed-messages-collapse-to-one-line)). Requires the `X-API-KEY` header.

**Request Body** (`POST`):

```json
{
  "enabled": true
}
```

**Response** (both methods):

```json
{
  "setting": "broadcast_closed_message_expiry",
  "value": "1",
  "state": "ENABLED"
}
```

Enabled when unset. While disabled, trades that close are left as they are and nothing is collapsed; messages that were already given a deadline are collapsed once it is enabled again.

---

## GET / POST `/admin/settings/closed-message-ttl`

Reads or sets how long, in seconds, the message of a closed trade keeps its body before it is due to be cut down to one line. Requires the `X-API-KEY` header.

**Request Body** (`POST`):

```json
{
  "seconds": 259200
}
```

**Response** (`POST`; `GET` has no `rescheduled`):

```json
{
  "setting": "broadcast_closed_message_ttl_seconds",
  "value": "259200",
  "rescheduled": 8
}
```

`seconds` must be between `60` and `315360000` (10 years), `422` otherwise. While the setting is unset, `GET` returns `BROADCAST_CLOSED_MESSAGE_TTL_SECONDS` (default `259200`, 3 days). A new value applies to trades that close from then on and to the closed ones still waiting to be collapsed: their deadline is counted again from when the broker recorded their close, and `rescheduled` is how many there were. A shorter value can make some of them due at the next midnight. Messages already collapsed, and trades that closed while the feature was off, are left as they are.

`500` means the setting was not saved, or was saved but not applied to the closed trades. Sending it again is safe.

---

## GET `/admin/broadcast-messages`

How many signal messages still show a whole trade in the Telegram broadcast chats, per clean scope, and how the latest [clean run](telegram.md#collapsing-signal-messages-on-request) is doing. Requires the `X-API-KEY` header.

**Response:**

```json
{
  "counted_at": "2026-12-17T03:21:04Z",
  "trades_per_run": 500,
  "scopes": {
    "ALL": { "trades": 13, "messages": 26, "unconfirmed": 2 },
    "CLOSED": { "trades": 10, "messages": 20, "unconfirmed": 2 }
  },
  "run": {
    "scope": "CLOSED",
    "state": "RUNNING",
    "trades": 10,
    "capped": false,
    "processed": 4,
    "collapsed": 8,
    "failed": 0,
    "started_at": "2026-12-17T03:21:09Z",
    "finished_at": null
  }
}
```

| Field | Meaning |
| --- | --- |
| `counted_at` | When the counts were taken. Send it back as the clean's `created_before` so the run covers what was counted here and nothing broadcast since |
| `trades_per_run` | How many trades one clean run takes unless the request asks for another number. A scope with more than this needs several runs |
| `scopes.*.trades` | Trades with at least one **public** message that still shows the whole trade |
| `scopes.*.messages` | Such messages, over every public chat. What a clean leaves alone is not counted: the private chats, which keep the whole trade, and the reply notices |
| `scopes.*.unconfirmed` | Messages probably posted but never confirmed by Telegram. There is no id to edit them by |
| `run` | The run in progress, else the last one since the broker started; `null` if there has been none |
| `run.state` | `RUNNING`, `FINISHED`, `FAILED` (gave up before the end) or `STOPPED` (the broker shut down) |
| `run.trades` / `run.processed` | Trades listed when the run started / trades it has been through |
| `run.capped` | Whether the limit left trades out. `true` means there is more to collapse: run the clean again and it carries on from the oldest trade left |
| `run.collapsed` | Confirmed one-line edits recorded in the database. Missing messages are excluded |
| `run.failed` | Trades with an unresolved edit or database write after retries |

`503` if the messages cannot be counted.

---

## POST `/admin/broadcast-messages/clean`

Starts cutting the signal messages still in the **public** broadcast chats down to the single line `[CLOSED]Signal: <id>`. The private chats are never touched. The messages are edited, not deleted — Telegram refuses a bot's delete 48 hours after a message was posted. **The body cannot be restored** in the chat, though [`GET /v1/telegram/{telegram_user_id}/signals/{signal_uxid}`](#get-v1telegramtelegram_user_idsignalssignal_uxid) re-renders it from the stored events. Requires the `X-API-KEY` header.

**Request Body:**

```json
{
  "scope": "CLOSED",
  "created_before": "2026-12-17T03:21:04Z",
  "limit": 500
}
```

| `scope` | Trades whose messages are collapsed |
| --- | --- |
| `CLOSED` | Closed, including those closed before messages could expire |
| `ALL` | Those, and the ones still running (`RUNNING` or `TP1`) |

There is no scope for the running trades alone. A cleaned trade is silent from then on — its message stops updating and its close is never posted — so the live ones are reached only as part of `ALL`, never as a group of their own.

`created_before` is optional and bounds the run to the trades broadcast before that moment: normally the `counted_at` of the `GET /admin/broadcast-messages` whose numbers the operator agreed to, so what is collapsed is what was counted. Leave it out to cover whatever is there when the run starts.

`limit` caps the run at 5000 trades and defaults to `trades_per_run` (500).
The broker takes the oldest trades first. The duration depends on how many
public copies each trade has. If the response includes `capped: true`, run
the clean again for the remaining trades.

**Response** `202`, the run that just started (the `run` object of `GET /admin/broadcast-messages`). The editing happens in the background, about one message a second.

| Status | When |
| --- | --- |
| `409` | A run is already in progress, or Telegram is switched off on the broker (`detail` says which) |
| `422` | `scope` is missing or neither of the two, `created_before` is not a timestamp, or `limit` is outside 1–5000 |
| `503` | The messages to collapse could not be listed |

Cleanup edits messages in place without touching positions or publishing to NATS. The single line replaces all Rich Message blocks, including the chart. Legacy photo messages keep their picture and receive the line as a caption. When the run ends, the public reply notices of the cleaned trades are deleted too, unless they are over 48 hours old or [`public-reply-ttl`](#get--post-adminsettingspublic-reply-ttl) is `0`.

---

## GET `/admin/broadcast-messages/{signal_uxid}`

One trade, by the `signal_uxid` its broadcast carries — and all that is left of a message collapsed to `[CLOSED]Signal: <id>`. The operator's way back to the copy that still shows the trade. Requires the `X-API-KEY` header.

The id is matched case-insensitively. Nothing is posted and nothing is changed.

**Response:**

```json
{
  "signal_uxid": "4330216F2E02A8B9",
  "symbol": "XAGUSD",
  "strategy": "momentum",
  "timeframe": "15",
  "status": "CLOSED",
  "latest_action": "TP2",
  "created_at": "2026-12-14T08:15:00Z",
  "expires_at": "2026-12-17T08:15:00Z",
  "cleaned_at": null,
  "expiry_enabled": true,
  "body": "🟩✅ LONG XAGUSD · M15 · TP2\n-----------\n…",
  "chats": [
    {
      "audience": "PRIVATE",
      "chat_id": "-1002173777783",
      "message_id": "4821",
      "telegram_state": "ON_TELEGRAM",
      "link": "https://t.me/c/2173777783/4821",
      "collapsed_at": null
    },
    {
      "audience": "PUBLIC",
      "chat_id": "@my_channel",
      "message_id": "915",
      "telegram_state": "EXPIRED",
      "link": "https://t.me/my_channel/915",
      "collapsed_at": "2026-12-18T17:00:00Z"
    }
  ]
}
```

| Field | Meaning |
| --- | --- |
| `body` | The **private** body, re-rendered whole from the trade's stored events: the position block, the action timeline, the strategy and the worker table. Rendered however the trade ended and whatever its messages were cut down to — this is the detail a collapsed message no longer carries |
| `expires_at` | When this closed trade's public messages become due to be cut down. `null` while it is open, or if it closed with [the feature](#get--post-adminsettingsclosed-message-expiry) off |
| `cleaned_at` | When an operator asked for this trade's messages to go, `null` if nobody did |
| `expiry_enabled` | Whether closed messages are being collapsed at the moment. While `false`, `expires_at` is on hold |
| `chats[].telegram_state` | What that chat's message is: `NOT_SENT`, `ON_TELEGRAM`, `UNCONFIRMED`, `GONE`, or the two collapsed states `EXPIRED` (the nightly job) and `CLEANED` (a clean run) |
| `chats[].link` | `t.me` link that opens the message itself. `null` when Telegram publishes no link to the chat (a conversation with the bot) or nothing was posted there |
| `chats[].collapsed_at` | When the broker cut that chat's message down to its one line, `null` while it is not collapsed |

| Status | When |
| --- | --- |
| `404` | No trade carries that signal id |
| `503` | The trade could not be looked up |

---

## GET `/v1/telegram/{telegram_user_id}/signals/{signal_uxid}`

The same trade, for an end user: what `/signal` in the bot answers with. Requires the `X-API-KEY` header, and the Telegram user must be linked to an account.

**Response:**

```json
{
  "signal_uxid": "4330216F2E02A8B9",
  "symbol": "XAGUSD",
  "timeframe": "15",
  "status": "CLOSED",
  "latest_action": "TP2",
  "body": "🟩✅ LONG XAGUSD · M15 · TP2\n-----------\n…"
}
```

`body` is the **public** body — price, levels and the action timeline, the same content the broadcast channel was given, re-rendered however the trade ended. What only the operator's copy carries stays out of it: no strategy name, no worker table, no raw payload, no chat ids.

The trade itself is not scoped to the caller's account, because a broadcast is not either: it goes to the channel, and the id was read off a message anyone there can see.

| Status | When |
| --- | --- |
| `404` | No trade carries that signal id, or the Telegram user has no linked account |
| `503` | The trade could not be looked up |

---

## `/admin/worker-keys`

The NATS login of each worker ([docs/nats.md](nats.md#worker-keys)). All of them require the `X-API-KEY` header. `strategies` is `null` for every strategy and `[]` for none.

| Request | Body | Answer |
| --- | --- | --- |
| `GET /admin/worker-keys` | | `in_force` (false while NATS runs on the shared token) and `workers`: name, `key_last4`, strategies, account, `status` (`online`, `offline`, `unactivated`, `unknown`), `connections`, `open_strategies` (one entry per open position), `unfollowed_strategies` (those among them it gets no exits for, because its key did not allow the strategy) |
| `POST /admin/worker-keys/match` | `{"selector": "tung"}`: a name, a key, its last 4 characters or `all` | The same, matching workers only |
| `POST /admin/worker-keys` | `{"name": "tung", "strategies": ["MT5_GOLD_M5_V1"]}`, both required | `201` with `key` and `nats_url`. **The only response that carries the key.** `409` name in use, `422` name or strategy not acceptable, `503` NATS did not take it and nothing was issued |
| `PUT /admin/worker-keys/{name}/strategies` | `{"strategies": []}` | The worker. `422` when there is none by that name |
| `POST /admin/worker-keys/revoke` | `{"ids": ["<uuid>"]}` | `names`, and `disconnected`: false when NATS has not cut them off yet, which the broker keeps retrying |

## POST `/admin/flat`

Publishes a `FLAT` directive to workers over NATS. Scope can be narrowed by passing optional fields in the JSON body. An account-scoped FLAT (see below) goes to a private per-account subject; an unscoped FLAT is broadcast on the shared `ADMIN` subject.

**Request Body (all fields optional):**

```json
{
  "strategy": "wt_cross_v1",
  "symbol": "XAUUSD",
  "account_id": "MT5-12345678",
  "market": "FOREX",
  "gateway": "MT5"
}
```

Omit all fields (or send an empty body `{}`) to flat every open position across all workers.

When `account_id` is set, `market` and `gateway` are **required** with it (422 otherwise) — since `account_id` is no longer globally unique (see [`accounts` table](database.md#accounts-table)), all three together identify one account. The FLAT is then published to the private subject `ADMIN.<market>.<gateway>.<account_id>` that **only that account's worker** is subscribed to, so no other worker ever sees the `account_id` and each worker stays isolated to its own account. Omitting `account_id` (a strategy/symbol-scoped or flat-everything directive) broadcasts on the shared `ADMIN` subject to **every** connected worker, which filters for itself client-side (worker-side code, outside this repo). A blank `gateway` counts as omitted.

The response carries `signals_left_open` besides `action` and `scope`. With a `market` or `gateway` filter and no `account_id`, it is the number of open Telegram signals in the `strategy` / `symbol` scope that no worker took: such a filter never closes them. It is `null` for any other scope, with Telegram off, or when the count could not be read.
