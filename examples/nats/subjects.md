# NATS subjects & example payloads

Every subject the broker and its workers exchange messages on, with a runnable
JSON example for **every action that can occur**. Files are named
`<subject-group>.<action>.json`; open the file linked next to each action.

The subjects are grouped by direction of flow:

- [**Broker → Worker**](#broker--worker) — signals, admin directives, and
  configuration the broker pushes down to workers.
- [**Worker → Broker**](#worker--broker) — position events and the connect
  handshake workers push up to the broker.
- [**Producer → Broker**](#producer--broker) — the drill subject a signal
  producer fires to prove its path to Telegram without commanding anything.
- [**Internal (Broker → Broker)**](#internal-broker--broker) — the durable
  JetStream webhook buffer the broker feeds itself.

`account_id` appears in two forms across these subjects: the **bare** id stored
in the `accounts` table (e.g. `123456`, used on `ADMIN`/`TRADE`) and the
**worker id** `<market>-<gateway>-<account_id>` (e.g. `CRYPTO-BINANCE-7654321`,
used on `SYSTEM`).

For a cTrader worker configured with `account_id = 123456` and `login = 7890`,
only `ctidTraderAccountId` (`123456`) identifies the account on the broker.
The displayed `traderLogin` (`7890`) stays on the Worker. Use these fields
in the [handshake](system.worker_connected.json) and [trade report](trade.created.opened.json).

| Message | `market` | `gateway` | `account_id` |
| --- | --- | --- | --- |
| `WORKER_CONNECTED` | `FOREX` | `CTRADER` | `FOREX-CTRADER-123456` |
| `TRADE` | `FOREX` | `CTRADER` | `123456` |
| Account-scoped `ADMIN` | `FOREX` | `CTRADER` | `123456` |

**Two sets of subjects.** The ones below are for workers on the shared token. A
worker with a login of its own (the broker runs with `NATS_USER=broker`)
exchanges the same payloads on subjects that carry its login, and may use no
others:

| Shared token | Own login |
| ------------ | --------- |
| `{strategy}` | `WORKER.<login>.SIGNAL` |
| `ADMIN.<market>.<gateway>.<account_id>` | `WORKER.<login>.ADMIN` |
| `SYSTEM`, broker → worker | `WORKER.<login>.SYSTEM` |
| `SYSTEM`, worker → broker | `WORKER_CONNECTED.<login>` |
| `TRADE` | `TRADE.<login>` |
| `ADMIN` | `ADMIN` |

Its strategies are chosen on the broker, not by what it subscribes to or
announces. See [docs/nats.md](../../docs/nats.md#worker-keys).

**These files are shared, byte for byte.** `algo-trading-worker/examples/nats/`
holds the same `entry`, `close`, `admin`, `reply`, `system` and `trade` files, and
`quant-trading-engine/examples/algo-trading-broker/` the same `chart_*` and drill
files. Each one is written exactly as its sender's model sends it, `null` fields
included. Change one here and copy it there; `tests/test_message_contracts.py`
checks this side, and compares the copies when it is told where they are:

```bash
ALGO_TRADING_WORKER_DIR=../algo-trading-worker \
QUANT_TRADING_ENGINE_DIR=../quant-trading-engine \
  uv run pytest tests/test_message_contracts.py -q
```

---

# Broker → Worker

## `{strategy}` — trade signals

Each signal is published on the subject **equal to its `strategy` field** (e.g.
`MT5_GOLD_M5_V1`) — there is one subject per strategy, and a worker subscribes
only to the strategies it handles, so it never sees another strategy's traffic.

- **Entry / target / stop payloads** are a full `TradingSignal`: `signal_id`,
  `signal_uxid`, `timestamp`, `strategy`, `action`, `symbol`, `price`,
  `quantity`, plus the
  optional `sl` / `tp1` / `tp2` / `tp` / `risk_percent` risk levels and the
  optional `use_equity_sizing` flag (size off account equity instead of
  balance). A **scale-in**
  additionally sets `is_scale_position: true`, `scale_strategy`, and a
  `scaling` block of **multipliers** (`tp` / `sl` / `quantity`, `0.5` = half).
  The sender has already applied them: the payload's own levels and quantity are
  final, and a worker re-applies only `scaling.quantity`, when it sizes the entry
  itself.
- **`risk_levels`** (entries only, else `null`) is the same trade at other
  risks, keyed `"1"` to `"5"`: `price`, `quantity`, `sl`, `tp1` / `tp2` / `tp` and
  `risk_percent`. The top-level fields stay the book's default. A worker takes the
  level its account's `settings.risk_level` names. `entry.long.tp.json` has all five.
- **The FLAT directive** is a lighter payload carrying only `signal_id`,
  `signal_uxid`, `strategy`, `timestamp`, `action`, `symbol` — no
  price/quantity, because it means "close everything on this strategy".

Two ids travel with every payload and they answer different questions:

- `signal_id` — **this one signal**, minted per persisted signal, so it is
  unique per action. It is the **de-duplication key**: a worker that sees a
  signal live and then again inside a `WORKER_CONNECTED_ACK`'s `retry_signals`
  drops the duplicate by this id.
- `signal_uxid` — the **trade cycle** the signal belongs to, shared by the entry
  and every TP/SL/FLAT that follows it. Use it to **correlate** a close with the
  position it opened — never for de-duplication, since a whole trade shares one
  value.
`action` is one of `SignalActionEnum`: `LONG`, `SHORT`, `TP1`, `TP2`, `TP`,
`R_SL`, `SL`, `FLAT`. A single-target entry carries `tp` instead of
`tp1`/`tp2`, and its one exit is `TP`, a full close handled like `TP2`.

| Action | Meaning | Example |
| ------ | ------- | ------- |
| `LONG` | Open a long entry | [`entry.long.json`](entry.long.json) |
| `SHORT` | Open a short entry | [`entry.short.json`](entry.short.json) |
| `LONG` (scale-in) | Add to an existing position (`is_scale_position` + `scaling` block) | [`entry.long.scale.json`](entry.long.scale.json) |
| `LONG` (single target) | Open a long whose one take-profit is `tp` | [`entry.long.tp.json`](entry.long.tp.json) |
| `TP1` | First partial-close target hit | [`close.tp1.json`](close.tp1.json) |
| `TP2` | Second (final) close target hit | [`close.tp2.json`](close.tp2.json) |
| `TP` | The one target of a single-target trade hit | [`close.tp.json`](close.tp.json) |
| `R_SL` | Runner stop-loss (SL moved into profit) | [`close.r_sl.json`](close.r_sl.json) |
| `SL` | Stop-loss hit | [`close.sl.json`](close.sl.json) |
| `FLAT` | Close-all directive for the strategy (lightweight payload) | [`close.flat.json`](close.flat.json) |

## `ADMIN` / `ADMIN.<market>.<gateway>.<account_id>` — admin directives

Payload is an `AdminSignal` (`action`, `timestamp`, optional `strategy` /
`symbol` / `account_id` / `market` / `gateway`). `action` is one of
`AdminActionEnum`: `FLAT`, `BLOCK_SIGNAL`, `ALLOW_SIGNAL`.

**Routing depends on whether the directive is scoped to a single account:**

- **Account-scoped** — `account_id` is set, and `market` + `gateway` are
  **required** with it (an account id is only unique within a market/gateway
  pair). The directive is published to the **private** per-account subject
  `ADMIN.<market>.<gateway>.<account_id>` (e.g. `ADMIN.FOREX.MT5.123456`) that
  **only that one account's worker is subscribed to**. No other worker ever sees
  the message — nor the `account_id` — so each worker stays isolated to its own
  account.
- **Broadcast** — no `account_id` (a strategy/symbol-scoped or flat-everything
  directive). Published to the shared `ADMIN` subject and fanned out to **every**
  connected worker, which filters for itself client-side.

`BLOCK_SIGNAL` / `ALLOW_SIGNAL` are always account-scoped today (a user
toggling new-signal blocking for their own account), so they always go to the
private subject.

| Action | Scope | Subject | Example |
| ------ | ----- | ------- | ------- |
| `FLAT` | one account | `ADMIN.FOREX.MT5.123456` (private) | [`admin.flat.json`](admin.flat.json) |
| `FLAT` | strategy / symbol | `ADMIN` (broadcast) | [`admin.flat.broadcast.json`](admin.flat.broadcast.json) |
| `FLAT` | everything | `ADMIN` (broadcast) | [`admin.flat.all.json`](admin.flat.all.json) |
| `BLOCK_SIGNAL` | one account | `ADMIN.FOREX.MT5.123456` (private) | [`admin.block_signal.json`](admin.block_signal.json) |
| `ALLOW_SIGNAL` | one account | `ADMIN.FOREX.MT5.123456` (private) | [`admin.allow_signal.json`](admin.allow_signal.json) |

### `WORKER.<login>.ADMIN` — prop statistics requests

`PROP_REPORT` and `PROP_STATS_RESET` are the only `ADMIN` messages with an answer.
They are core NATS requests, sent to one worker with a login of its own and never
on the `ADMIN` subjects above, and their payload is a `PropRequest`: `action`,
`timestamp`, `market`, `gateway` and the bare `account_id`, all required. The
worker answers once, on the request's reply inbox, within 8 seconds.

| Action | Request | Answer |
| ------ | ------- | ------ |
| `PROP_REPORT` — read the statistics | [`admin.prop_report.json`](admin.prop_report.json) | [`reply.prop_report.json`](reply.prop_report.json) |
| `PROP_STATS_RESET` — delete every row, cannot be undone | [`admin.prop_stats_reset.json`](admin.prop_stats_reset.json) | [`reply.prop_stats_reset.json`](reply.prop_stats_reset.json) |
| either, refused | | [`reply.refused.json`](reply.refused.json) |

`error` is `PROP_DISABLED`, `WRONG_ACCOUNT`, `INVALID_REQUEST` or `UNAVAILABLE`.
`total.balance`, `real_balance`, `remaining_max_loss`, `remaining_daily_loss` and
`remaining_daily_equity` may be `null`. See
[docs/nats.md](../../docs/nats.md#prop-statistics-requests).

## `SYSTEM` — configuration & handshake replies (broker side)

The broker's outgoing half of the `SYSTEM` conversation. Each payload is a
`SystemSignal` subclass keyed by `action` (`SystemActionEnum`) and addressed to
a worker by its worker id (`account_id` in `<market>-<gateway>-<account_id>`
form). The handshake reply is sent on the request's **reply inbox** (from the
worker's NATS `request`) rather than the shared `SYSTEM` subject, so it reaches
only the worker that asked.

**A handshake gets exactly one reply.** A NATS reply inbox accepts a single
message — `request()` resolves its future (or, `old_style`, auto-unsubscribes at
`max_msgs=1`) on the first one and silently drops the rest — so the whole answer
travels inside one `WORKER_CONNECTED_ACK`:

- `strategy_magic_map` — strategy → magic number, from the `strategy_magic_map`
  setting, filtered to the strategies the worker announced. Always present;
  `{}` means nothing matched.
- `retry_signals` — every SIGNAL persisted in the last `max_retry_timeout`
  seconds for those same strategies, shaped exactly like the live payloads on
  the `{strategy}` subject so the worker can replay them through the same
  handler and de-duplicate by `signal_id`. Always present; `[]` means nothing
  to replay.
- `settings` — the worker's own `accounts.settings` blob: what its owner set
  from the bot — `signal_blocked` (`/prevent` → `true`, `/allow` → `false`),
  `max_open_orders` (`/maxorders`) and `risk_level` (`/risk`, `0` = default,
  never `null`). Always present and always complete — an
  account that has never run a command gets the defaults — so a worker
  connecting after a restart, or reconnecting after being offline, honours what
  was set while it was away instead of coming up unblocked. The
  `BLOCK_SIGNAL`/`ALLOW_SIGNAL` ADMIN message and the `WORKER_SETTINGS_UPDATE`
  below stay the *live* push; this is the durable copy.

  `max_open_orders` caps how many positions the account may hold at once (`0` =
  no cap) and is **always a number here**, never `null`: it has two scopes on
  the broker — the account's own value in `accounts.settings`, and the
  broker-wide `max_open_orders` setting it falls back to (default `5`) — and the
  broker resolves them before replying, so a worker never has to know the global
  default exists. It is also what the worker enforces instead of its own
  `MAX_OPEN_ORDERS` env var, which no longer exists: a worker falls back to its
  built-in default of `5` only if the broker sends no value at all.
- `strategies` — the strategies the broker sends this worker: `null` for all,
  `[]` for none.
- `crypto_leverage_init` — allowed `symbols` + `default_leverage`, **only** for
  a crypto worker; `null` for every other market.

| Action | Sent | Meaning | Example |
| ------ | ---- | ------- | ------- |
| `WORKER_CONNECTED_ACK` | reply inbox (or `SYSTEM` for a fire-and-forget worker) | Handshake accepted; carries the worker's whole initial configuration | forex: [`system.worker_connected_ack.json`](system.worker_connected_ack.json) — crypto: [`system.worker_connected_ack.crypto.json`](system.worker_connected_ack.crypto.json) |
| `WORKER_CONNECTED_ERROR` | reply inbox | Handshake received but the broker could not build the initial config (carries `reason`). Sent *instead of* the ACK, never after it | [`system.worker_connected_error.json`](system.worker_connected_error.json) |
| `CRYPTO_LEVERAGE_INIT` | `SYSTEM` | Push allowed crypto `symbols` + `default_leverage` to workers that are **already connected**, after an admin changes the setting. A worker's connect-time copy rides inside the ACK instead | [`system.crypto_leverage_init.json`](system.crypto_leverage_init.json) |
| `WORKER_SETTINGS_UPDATE` | `SYSTEM` | Push the account's resolved `settings` block to a worker that is **already connected**, after its owner changes a value from the bot (`/maxorders`, `/risk`) or an admin changes the broker-wide default. Same block, same values and same worker-side code path as the ACK's, so the two can never disagree. A worker that was offline for the change picks it up in its next handshake | [`system.worker_settings_update.json`](system.worker_settings_update.json) |
| `WORKER_STRATEGIES_UPDATE` | `WORKER.<login>.SYSTEM` | The operator changed which strategies a **connected** worker is sent. Carries the magic numbers it needs, those of strategies it still holds a position on included | [`system.worker_strategies_update.json`](system.worker_strategies_update.json) |

---

# Worker → Broker

## `TRADE` — position events

Published as plain core NATS. The broker's JetStream stream `TRADES` captures
the subject, so a report sent while the broker is down is stored and applied
when it comes back rather than lost; nothing changes on the worker side.

Payload is a `PositionEvent`, published by a worker whenever a row in its local
`positions` table is inserted (`event: CREATED`) or updated (`event: UPDATED`).
Besides the trade fields (`symbol`, `action`, `volume`, `opened_price`,
`closed_price`, `sl`/`tp1`/`tp2`/`tp`, …) it carries an **account snapshot**
(`account_id`, `account_name`, `gateway`, `account_leverage`,
`account_balance`) the broker needs to create/upsert the trade and address the
worker later. `ref_id` is the gateway's own order/ticket reference; `signal_id`
echoes back the id the worker was given on the SIGNAL payload, which ties the
event to the originating signal — and, through that signal's `signal_uxid`, to
the broadcast message the broker renders for the trade.

What the events carry is worth knowing before reading them: `volume` is always the
entry's, also after a partial close. `sl` / `tp1` / `tp2` / `tp`, `risk_percent` and
`signal_id` come from the last signal that acted on the position, so they are `null`
or the close's own once a close signal arrived, and still the entry's after a close
by the platform or an `ADMIN` `FLAT`. Times are UTC, written without an offset.

`status` is the **worker** position status; the broker maps it onto its own
trade lifecycle state via `broker/domain/trade_status.py` (shown in the last
column). A `REJECTED` event says in `comment` why the worker refused the SIGNAL —
e.g. its MAX ORDER limit was hit, or it already holds an open position for that
symbol/strategy so the broker's new SIGNAL cannot be taken. The broker also accepts
a `reject_reason`, which `algo-trading-worker` does not send.

| `event` | `status` | → Broker trade status | Example |
| ------- | -------- | --------------------- | ------- |
| `CREATED` | `OPENED` | `OPENED` | [`trade.created.opened.json`](trade.created.opened.json) |
| `CREATED` | `REJECTED` | `REJECTED` (MAX ORDER limit, reason in `comment`) | [`trade.created.rejected.json`](trade.created.rejected.json) |
| `CREATED` | `REJECTED` | `REJECTED` (open position exists, reason in `comment`) | [`trade.created.rejected.open_position.json`](trade.created.rejected.open_position.json) |
| `UPDATED` | `TP1` | `PARTIALLY_CLOSED` | [`trade.updated.tp1.json`](trade.updated.tp1.json) |
| `UPDATED` | `TP2` | `CLOSED` | [`trade.updated.tp2.json`](trade.updated.tp2.json) |
| `UPDATED` | `TP` | `CLOSED` | [`trade.updated.tp.json`](trade.updated.tp.json) |
| `UPDATED` | `SL` | `CLOSED` | [`trade.updated.sl.json`](trade.updated.sl.json) |
| `UPDATED` | `R_SL` | `CLOSED` | [`trade.updated.r_sl.json`](trade.updated.r_sl.json) |
| `UPDATED` | `TERMINAL_CLOSED` | `CLOSED` | [`trade.updated.terminal_closed.json`](trade.updated.terminal_closed.json) |
| `UPDATED` | `FORCED_CLOSED` | `CLOSED` | [`trade.updated.forced_closed.json`](trade.updated.forced_closed.json) |
| `UPDATED` | `FLATTED` | `FLAT` | [`trade.updated.flatted.json`](trade.updated.flatted.json) |

## `SYSTEM` — connect announcement (worker side)

The worker's outgoing half of the `SYSTEM` conversation. Right after it connects
to NATS the worker publishes a single `WORKER_CONNECTED` announcing itself and
requesting initial configuration. The broker answers on the request's reply
inbox with exactly one message: a `WORKER_CONNECTED_ACK` carrying the whole
configuration, or a `WORKER_CONNECTED_ERROR`.

| Action | Meaning | Example |
| ------ | ------- | ------- |
| `WORKER_CONNECTED` | Worker announces its `account_id` (worker id), `market`, `gateway`, and the `strategies` it subscribes to; the strategies select both the `strategy_magic_map` entries and the `retry_signals` replay it gets back | [`system.worker_connected.json`](system.worker_connected.json) |

---

# Internal (Broker → Broker)

## `SIGNALS.<strategy>` — durable webhook buffer (JetStream)

Not exchanged with workers. The webhook endpoint (`POST /secret/webhook`)
enqueues the raw TradingView envelope onto the JetStream stream `SIGNALS`
(subject `SIGNALS.<strategy>`) and returns `202` immediately. The broker's own
`SignalWorker` then consumes each envelope and fans it out to the matching
`{strategy}` subject in the Broker → Worker section. The envelope wraps a
`WebhookPayload` (strategy, symbol, timeframe, the `position` block, and
optional `indicators` / `inputs`) under a `payload` key.

`timestamp` is required, and for a `LONG` / `SHORT` published here it must be
within `SIGNAL_MAX_AGE_SECONDS` (default `60`) of the broker's clock when the
`SignalWorker` first handles the envelope — otherwise the entry is stored as a
`REJECTED` signal, the operator is told, and the closes that follow it on the
same `signal_uxid` are refused as well. Closes are never refused for their own
age. The dated samples below are shapes, not payloads to replay: stamp a fresh
`timestamp` (ISO-8601, `Z` or an offset) before publishing one.

The envelope the broker writes from `POST /secret/webhook` carries
`"source": "WEBHOOK"` beside `payload`; an envelope published here without it
is read as a direct publish and is always held to the limit, while a webhook
delivery is held to it only when `SIGNAL_MAX_AGE_GATES_WEBHOOK=true`. A
producer does not need to send the key — not sending it is the stricter
treatment — and it is outside `payload`, so it changes no alert's identity.

| Message | Example |
| ------- | ------- |
| Webhook envelope | [`signals.webhook_envelope.json`](signals.webhook_envelope.json) |

---

# Producer → Broker

## `SIGNALS_DEMO.<strategy>` — the end-to-end drill (core NATS)

Not exchanged with workers, and never will be. A signal producer — today
[Quant-Trading-Engine](https://github.com/rockingrow/quant-trading-engine), via
its `make demo-signal` — publishes the **same** webhook envelope here that it
would publish to `SIGNALS.<strategy>`, and the broker's `DemoSignalConsumer`
records it onto its broadcast cycle and posts one line to the operator channel.
That is all: the drill answers "does a signal from this strategy still reach
Telegram, rendered correctly, with the payload this producer builds?" without
a worker opening anything.

Three properties make that safe, and the first is the reason for the subject's
name:

- **It is a different first token, not `SIGNALS.DEMO.*`.** The JetStream stream
  `SIGNALS` captures `SIGNALS.>`, so a demo published one token deeper would be
  stored in the very buffer `SignalWorker` drains and *would* reach workers.
  `SIGNALS_DEMO` cannot match that filter.
- **The consumer holds no publisher.** It is constructed without one, so there
  is no branch that could forward a drill by mistake.
- **A drill is not persisted into `signals`.** It must not be: the
  `WORKER_CONNECTED_ACK` handshake replays every signal persisted in the last
  `max_retry_timeout` seconds into `retry_signals`, which would hand a drill to
  the next worker that connects.

It is backed by no stream, so nothing here is durable or redelivered — a drill
that did not arrive is a drill to run again. Access to NATS is the
authentication, exactly as on `SIGNALS.<strategy>`: the envelope carries
`token` and the consumer does not verify it, because `POST /secret/webhook` is
the path that checks tokens.

| Message | Example |
| ------- | ------- |
| Demo envelope | [`signals_demo.envelope.json`](signals_demo.envelope.json) |

## `CHARTS.<strategy>` — position charts (core NATS)

Not exchanged with workers either. QTE draws a candlestick picture of each
cycle — the setup with its entry, stop and targets at the **entry**, the whole
trade at the **close** — and publishes each as a JSON envelope carrying the
PNG in base64 and the cycle key (`symbol` + `strategy` + `signal_uxid`).
`PositionChartConsumer` (`broker/services/chart_service.py`):

- validates the envelope (`broker/schemas/chart_schema.py`): `schema_version`
  `1`, a 16-hex `signal_uxid`, a `symbol`/`timeframe` safe to put in a file
  name, a real PNG under `CHART_MAX_IMAGE_BYTES`;
- writes the PNG to `CHART_DIR` as
  `<symbol>_<timeframe>_<signal_uxid>_<timestamp>.png` with an additional
  `_exit_<digest>` suffix on exit images;
- hands it to `BroadcastDispatcher.attach_chart`, which adds a photo block
  to the cycle's message in each PRIVATE and PUBLIC chat. `editMessageText`
  supplies the current chart and body together. At the close the exit
  chart replaces the entry chart. The JSON index beside the PNGs records
  the file name per chat with a `rich:` prefix for Rich Messages. Existing
  bare file names identify legacy Telegram photos.

QTE publishes the chart right behind the signal, so it normally arrives before
the dispatcher has posted the broadcast message. Nothing waits for it: the
cycle's first send includes the chart using `sendRichMessage` if available.
The dispatcher is the only writer of a message, so a picture edit always
carries the current body and never puts back an older one.

Expiry and admin cleanup replace the public Rich Message with one line.
Legacy photos keep their chart. Only those messages need the caption
budget (`CHART_CAPTION_LIMIT`, at most 1024 characters). The raw dump goes
first, then the worker table, the settings line and the oldest actions.

A separate first token, so it is captured by no stream; the consumer holds no
publisher and no signal repository. The envelope's `caption` is not shown by
the broker. QTE uses it for its own chats.
QTE publishes only cycles the broker accepted (`sent` or `sent_pending`), and
`make demo-chart` publishes a drill with `"demo": true`.

| Message | Example |
| ------- | ------- |
| Entry chart | [`chart_entry.json`](chart_entry.json) |
| Exit chart | [`chart_exit.json`](chart_exit.json) |

## `CHART_REDRAW` — replacement exit chart (core NATS request/reply)

The exit envelope carries `exit_at` and `exit_price` for the depicted event.
`created_at` records when QTE rendered it. The broker checks the action,
time and price against the stored broadcast close. When a worker closes a
charted cycle before the picture arrives or the picture conflicts, the
broker requests a redraw using the recorded closing price and timestamp.
For workers the timestamp is when the broker recorded the close. An
aggregate `FLAT` stays `FLAT`, including when the workers disagree.

The [redraw request](chart_redraw.json) is answered with an
[exit envelope](chart_exit.json) in the NATS inbox. The consumer checks
the cycle and close again before touching Telegram. If the close has no
usable price or QTE cannot verify the entry, the broadcast keeps its
caption and any entry picture. A refused media edit retries independently
of the caption. Neither a redraw nor a retry sends another notice.
