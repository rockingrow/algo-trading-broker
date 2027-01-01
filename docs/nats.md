# NATS Subjects

Every NATS client authenticates; see [Authentication](#authentication) for the two modes and how to switch. Where a subject differs between them, "login" marks the mode in which every worker has its own.

| Direction | Subject | Purpose |
| --------- | ------- | ------- |
| Publish (broker → workers) | `{strategy}` | Signal routed to subscribers of that strategy (e.g. `wt_cross_v1`) |
| Publish (broker → workers) | `ADMIN` | Broadcast administrative messages (no `account_id`) — every worker receives and filters for itself |
| Publish (broker → one worker) | `ADMIN.<market>.<gateway>.<account_id>` | Account-scoped administrative message on a private per-account subject; only that account's worker is subscribed, so no other worker learns the `account_id` |
| Publish (broker → one worker, login) | `WORKER.<login>.SIGNAL` | The signals of the strategies this worker is allowed, instead of `{strategy}` |
| Publish (broker → one worker, login) | `WORKER.<login>.ADMIN` | Account-scoped administrative message, instead of `ADMIN.<market>.<gateway>.<account_id>` |
| Request (broker → one worker, login) | `WORKER.<login>.ADMIN` | `PROP_REPORT` and `PROP_STATS_RESET`, the two messages a worker [answers](#prop-statistics-requests) |
| Publish (broker → one worker, login) | `WORKER.<login>.SYSTEM` | `CRYPTO_LEVERAGE_INIT`, `WORKER_SETTINGS_UPDATE` and `WORKER_STRATEGIES_UPDATE`, instead of `SYSTEM` |
| Publish (broker → workers) | `SYSTEM` | The `WORKER_CONNECTED_ACK` answering a worker's announcement (magic map, signal replay, crypto leverage), plus the `CRYPTO_LEVERAGE_INIT` pushed to already-connected workers on an admin change |
| Publish (broker → broker) | `SIGNALS.<strategy>` (JetStream stream `SIGNALS`) | Durable webhook envelope buffer — the webhook endpoint enqueues here, the broker's own `SignalWorker` consumes and fans out to `{strategy}` |
| Subscribe (producer → broker) | `SIGNALS_DEMO.<strategy>` (core NATS, no stream) | The end-to-end drill: the same webhook envelope, rendered to Telegram by `DemoSignalConsumer` and **never fanned out to a worker**. A separate first token, because the `SIGNALS` stream captures `SIGNALS.>` — see [`examples/nats/subjects.md`](../examples/nats/subjects.md) |
| Subscribe (producer → broker) | `CHARTS.<strategy>` (core NATS, no stream) | QTE's position charts are stored in `CHART_DIR`. `RUNNING` and `TP1` use the entry chart. A `CLOSED` broadcast checks the exit action, `exit_at` and `exit_price` before swapping the picture. New charts appear as removable Rich Message blocks. Legacy photos retain their 1024-character caption limit. |
| Request (broker → QTE chart worker) | `CHART_REDRAW` (core NATS, no stream) | Request an exit PNG for the recorded close when a worker closes before the chart arrives or the inferred chart differs. A verified response is applied under the cycle lock. See [the contract](../examples/nats/subjects.md) and [request](../examples/nats/chart_redraw.json). |
| Subscribe (workers → broker) | `TRADE` (captured by JetStream stream `TRADES`) | Position events reported by workers after execution. Workers publish plain core NATS; the stream stores each report until `TradeEventConsumer` (durable consumer `broker_trade_handler`) has persisted it |
| Subscribe (workers → broker) | `SYSTEM` | `WORKER_CONNECTED` announcements published by a worker right after it connects (payload carries `account_id` in `<market>-<gateway>-<account_id>` format, plus `market`, `gateway`, and `strategies`) |
| Subscribe (one worker → broker, login) | `TRADE.<login>` (JetStream stream `WORKER_TRADES`) | The same position events. The subject says who reports, and must match the account in the body |
| Subscribe (one worker → broker, login) | `WORKER_CONNECTED.<login>` | The same announcement, answered on `_INBOX_<login>` |

Each signal is published to the subject that matches its `strategy` field. Workers subscribe only to the strategies they handle, eliminating cross-strategy noise. A worker with its own login subscribes to none: the broker sends it copies of the signals it is allowed ([Worker keys](#worker-keys)).

Every signal payload — whether it's a full `TradingSignal` (LONG/SHORT/TP/…) or the shorter FLAT directive — carries a `signal_id`. That is the same id the broker uses inside the handshake's `retry_signals` replay, so a worker that sees a signal live and then again as part of a reconnect replay can de-duplicate by `signal_id`.

### One alert, one `signal_id`

Because a worker de-duplicates on `signal_id`, two `signal_id` values for one alert mean two positions. The broker therefore keys each alert by its own content — a SHA-256 over the `WebhookPayload` with `token` excluded and object keys sorted, stored as `signals.idempotency_key` under a unique constraint and looked up on every delivery.

This matters to anything that publishes straight onto `SIGNALS.<strategy>` rather than through `POST /secret/webhook` (QTE does): **re-publishing a byte-identical payload is safe**, however many times and whether or not `Nats-Msg-Id` is set. The second message resolves to the row the first one wrote, so no further signal reaches a worker, and the cycle's Telegram message gains no second line. A payload that differs in any field — price, quantity, levels, `signal_uxid`, timestamp, indicators — is a different alert and is processed as one.

On the HTTP path the same digest is sent as `Nats-Msg-Id`, so a re-POST inside the stream's duplicate window (`JETSTREAM_DUPLICATE_WINDOW_SECONDS`, 120s) is dropped by JetStream before it is ever stored.

## Authentication

`NATS_USER` in the broker's `.env` picks the mode.

| `NATS_USER` | Who logs in with what | What a leaked worker credential can do |
| --- | --- | --- |
| blank (default) | every client uses the one `NATS_TOKEN` | everything: `ADMIN` `FLAT`, signals to every worker, deleting the streams |
| `broker` | the broker, QTE and **each worker** have a login of their own | read that worker's signals and report trades for that worker's account, until the key is revoked |

| Login | Password | May publish | May subscribe |
| --- | --- | --- | --- |
| `broker`, `sys` | `NATS_TOKEN` | everything | everything |
| `engine` (QTE) | `NATS_ENGINE_TOKEN` | `SIGNALS.>`, `SIGNALS_DEMO.>`, `CHARTS.>`, read-only state of the `SIGNALS` stream, the reply to a `CHART_REDRAW` | `CHART_REDRAW`, `_INBOX_engine.>` |
| `<worker>` | its key | `TRADE.<worker>`, `WORKER_CONNECTED.<worker>`, one reply to each request the broker sends it | `WORKER.<worker>.>`, `ADMIN`, `_INBOX_<worker>.>` |

The first two are in [`config/nats/users.base.conf`](../config/nats/users.base.conf), which is tracked and holds no secret. A new subject for QTE goes there, and one for workers in `render_worker_entry` (`broker/services/nats_user_directory.py`); forgotten, NATS refuses it with a `Permissions Violation` in the client's log.

The reply rights are `allow_responses`: the server lets a login publish once to the inbox of a request it received, and to no other. Only the broker may publish to a worker, so only the broker can be answered. A broker that writes worker entries differently from the one before it replaces them at start and has the server read them again; connected workers keep their connection and get the new rights at once.

Replies come back on an inbox named after the login. JetStream hands the broker every signal, webhook token included, and every trade report on a subject under `_INBOX`, so nobody else may listen there. A client of your own must set the same prefix (`inbox_prefix` in nats-py), or its first request is refused.

### Worker keys

One worker, one key, handed out from the Telegram bot by an admin in a private chat with it:

| Command | What it does |
| --- | --- |
| `/admin_worker_add <name> [strategies]` | Issue a key and show the three `.env` lines the worker needs. The key is shown once; the broker keeps a hash |
| `/admin_worker_list` | `online`, `offline` or `unactivated` (never used), account, strategies, last connection, and a warning when one key has more connections than one worker opens |
| `/admin_worker_strategies <name> [strategies]` | Change what a worker is sent, while it runs |
| `/admin_worker_revoke <key, name, last 4 characters or all>` | Withdraw keys and disconnect their workers at once |

**A key works for one trading account**, the first one that uses it. The first use is announced on the operator channel with the account number; another account using the key is refused and announced too. A trade report naming any other account is dropped.

**The broker decides which strategies a worker is sent.** The worker has no such setting: it listens on its own subject, and the broker sends each signal to the workers whose list allows its strategy. The list is `all` (strategies added later included), some names, or `none`. A change takes effect with the next signal and touches neither the login nor the connection:

| Change while the worker is connected | Effect |
| --- | --- |
| a strategy added | Its next signal arrives. The worker is sent the strategy's magic number first |
| a strategy removed | No new entries. **While the account has a position open on it, its TP, SL and FLAT keep arriving**, and stop once that position is closed |
| none left | The worker stays online and is sent no entries |

**A worker cannot claim the exits of a strategy it was not given.** Which positions it has open is something only the worker can say. So the first report of a position counts only if the key allowed its strategy at that time, or until an hour before. Otherwise the trade is stored and shown, but brings no TP, SL or FLAT, and the operator channel is told: a real position then needs the strategy back, or closing by hand. What this cannot stop is a worker that was allowed a strategy and never reports a position on it as closed: it keeps getting that strategy's exits, not its entries. `/admin_worker_list` shows its open positions.

**`all` means every strategy of the worker's own market.** A signal does not say its market, so the broker goes by the symbol: a USDT, USDC, FDUSD or BUSD quote and a `.P` perpetual are crypto, and so is any symbol listed in `crypto_allowed_symbol` (a change there counts within a minute). Everything else is FOREX. The list has to hold the name your alerts use: with only `BTCUSDT` listed, a `BTCUSD` entry goes to the FOREX workers. A strategy you **name** for a worker is sent whatever its symbol, so do not name a gold strategy for a crypto worker: it would trade `XAUUSDT`. Exits follow the same rule, and also reach a worker whose account still holds a position on that strategy.

**Revoking does not close positions**, and afterwards nothing sent through the broker can. The bot shows how many are open and offers to send a `FLAT` first. If NATS cannot be told at that moment the bot says that the worker is *not* disconnected yet, and the broker tries again every minute.

How it works: keys live in the [`worker_keys` table](database.md#worker_keys-table). From it the broker writes the server's login list, `data/nats/users.conf` (`users.base.conf` plus one entry per worker, git-ignored, hashes only), and has the server read it again. A reload closes the connections of logins that are gone and leaves the others alone. The server checks logins by itself, so workers can reconnect while the broker is down. Never edit the generated file: the broker overwrites it.

### Workers outside your network

With `TAILSCALE_ENABLED=true` and `NATS_USER=broker`, NATS is also reachable from the internet at `tls://<TAILSCALE_HOSTNAME>.<TAILSCALE_DNS_NAME>:8443` ([docs/tailscale.md](tailscale.md)). The person running the worker installs nothing but the worker. The bot puts that address in the lines it shows; set `NATS_WORKER_URL` if your workers use another one. Without TLS in front of it, do not open NATS to the internet: keys and signals would travel in clear text.

### Switching to logins

The server accepts one mode at a time, so every client changes in the same window. A worker that is away for more than 60 seconds loses the signals of that gap: pick a moment with no position open.

1. Check that QTE runs on its own NATS server. `QTE_NATS__URL`, `QTE_MT5__NATS_URL` and the MT5 ingester's `NATS_HOST`/`NATS_PORT` must not point at the broker's, and `ALGO_BROKER__NATS_URL` must not be blank. **If they share one server, do not switch yet**: QTE's own bus and the ingester only know the shared token and no login covers their subjects, so QTE would stop completely.
2. Deploy this version of the broker and the bot. Nothing changes while `NATS_USER` is blank.
3. Issue a key for every worker with `/admin_worker_add`. They can be issued now and count from the switch on.
4. Save the present `NATS_TOKEN` and QTE's `ALGO_BROKER__NATS_USER`/`ALGO_BROKER__NATS_TOKEN`: going back needs them. Then, in the broker's `.env`, set `NATS_USER=broker`, a new `NATS_TOKEN` and a different `NATS_ENGINE_TOKEN`, 24 characters or more (`openssl rand -hex 24`). `NATS_TOKEN` must be new: every worker host holds the old value, and it would now be the unrestricted login's password. Set a new `BROKER_API_KEY` as well, here and in the bot, if a worker's `.env` ever held the real one: older workers asked for it, and it opens the whole admin API, worker keys included.
5. Install the worker version that knows keys on every worker, and put the three lines from the bot in its `.env`. That version needs a key, so it cannot run before the switch, and an older one cannot run after it. In QTE's `.env`: `ALGO_BROKER__NATS_USER=engine`, `ALGO_BROKER__NATS_TOKEN=<NATS_ENGINE_TOKEN>`.
6. `make start` on the broker, then start the workers and QTE. `/admin_worker_list` must show every worker online, and `make status` the engine as connected.
7. Before inviting anybody, connect one worker of your own through port 8443 from outside the tailnet.

If NATS does not come up, `docker logs algo_trading_broker_nats` names the missing, short or reused password. To go back, blank `NATS_USER`, **put the `NATS_TOKEN` saved in step 4 back**, run `make start`, and give the workers and QTE their previous version and `.env`. With the new token still in place, every one of them would be refused.

## `TRADE` events

A worker can return the optional `exit_reason` from a trading signal
alongside its execution status. QTE reports early strategy exits as `R_SL` with
the trigger reason, such as `H6_RED_CANDLE`, even on a profitable position. The optional numeric `realized_pnl` is the position
total in account currency, including partial exits and costs. Zero means
break-even. Missing or null means unknown. Balance snapshots remain
account-wide and must never be subtracted to estimate position results.

Workers publish a `TRADE` message (a `PositionEvent`) whenever a row in their local `positions` table is inserted or updated. The broker upserts it into the `trades` table keyed by `(market, gateway, account_id, ref_id)` — not `account_id` alone, since the same bare `account_id` can exist under a different market/gateway (see [`accounts` table](database.md#accounts-table)). A blank `gateway` is read as a missing one. The worker's position status becomes a broker trade `status`:

| Worker position status | Broker trade `status` | Running? |
| ---------------------- | --------------------- | -------- |
| `OPENED` | `OPENED` | Yes |
| `TP1` | `PARTIALLY_CLOSED` | Yes |
| `TP2`, `TP`, `SL`, `R_SL`, `TERMINAL_CLOSED`, `FORCED_CLOSED` | `CLOSED` | No |
| `FLATTED` | `FLAT` | No |
| `REJECTED` | `REJECTED` | No |

**Delivery**: the `TRADES` stream captures every report on `TRADE`, so a report sent while the broker is down or its database is unreachable is delayed, not lost. A report is acked once the `trades` row is written; a failed write is NAK-ed and redelivered every 5 s for up to an hour (720 deliveries), then given up on at `error`; a report that cannot be parsed (bad JSON, not an object, schema mismatch) is terminated. If the stream cannot be used at startup (JetStream limits, another stream owning `TRADE`), the broker logs an `error` and consumes `TRADE` over core NATS as before, at most once, rather than refusing to start. Trade cards and the broadcast execution table are best-effort on top of the persisted row and never hold up the ack. Workers need no change — the stream sits on the same subject they already publish to.

**`REJECTED`** is emitted when a worker refuses to place an order — for example when its **MAX ORDER** limit is reached. The worker still records the order in its own database and fires the `TRADE` event, so the broker persists a terminal, non-running trade carrying the worker's reason in `comment` (`algo-trading-worker` leaves `reject_reason` empty). `comment`, `reject_reason` and `account_name` may be of any length: the broker stores the first 254 characters and a `…` when one is longer than 255. `REJECTED` ranks below every other status, so an event for an already-existing `ref_id` is treated as a lifecycle downgrade and ignored — only a brand-new order is recorded as rejected.

## JetStream signal pipeline

The webhook endpoint is a fast enqueue-only path. Everything else runs from a background handler, with a retry loop that can re-try failed signals a bounded number of times.

1. **Webhook** (`POST /secret/webhook`) verifies the `token` and pushes the raw envelope onto the JetStream stream `SIGNALS` (subject `SIGNALS.<strategy>`). No DB write, no block check, no fan-out — the response is `202 {"status":"queued"}` as soon as JetStream ack-s the write, so TradingView is never held open across the pipeline.
   - That ack is waited for under a hard deadline (`WEBHOOK_ENQUEUE_TIMEOUT`, default `1.0s`). nats-py would otherwise wait `5s` for it, which is longer than TradingView waits for the whole request: one slow ack — a NATS reconnect, a busy file store — and the alert dies as **"request took too long and timed out"**, never to be re-sent.
   - Past the deadline the envelope goes to the in-memory **`DeferredEnqueuer`**, the response is `202 {"status":"deferred"}`, and a background task keeps re-publishing it every `WEBHOOK_DEFERRED_ENQUEUE_INTERVAL` seconds up to `WEBHOOK_DEFERRED_ENQUEUE_MAX_ATTEMPTS` times. Giving up (or a full backlog) is logged at `error`. If the queue cannot take the envelope at all, the webhook answers `503` immediately — a refusal TradingView shows in its alert log beats a timeout it can only report as "too slow".
   - Every enqueue carries a `Nats-Msg-Id` header — the payload digest — that stays the same across those retries, and the stream sets a 120s `duplicate_window`. So a first publish whose ack was merely *slow* (the message did land) is de-duplicated by JetStream instead of reaching the workers twice as a second position.
   - A backlog can keep an envelope waiting longer than that window, past which the stream no longer recognises its id. It is published anyway and the age is logged at `warning`: the stream may then hold the alert twice, but `signals.idempotency_key` resolves both stored messages to one signal, whereas dropping the envelope would lose an alert that may never have been stored at all.
   - On shutdown the `DeferredEnqueuer` tries every envelope it still holds once more (5 s budget in total) before reporting the rest as lost — the backlog lives in memory only.
   - Each webhook response is logged with the elapsed milliseconds — raised to `warning` past the deadline — since TradingView's own timeout leaves no trace on the server.
2. **`SignalWorker`** (`broker/services/signal_processing_service.py`) is a durable pull consumer (`broker_signal_handler`) that fetches envelopes from the stream. On the first attempt it runs the block gate (a blocked entry is refused, see below), persists the row (`status=QUEUED`, `attempts=SIGNAL_MAX_ATTEMPTS`, `last_attempt=NULL`), and calls the shared fan-out (`_fanout`) which publishes to workers on `{strategy}` — a `FLAT` included, as the shorter directive described in the subject table above, and **not** on `ADMIN`, which carries the operator's own close (`/flat`) and the signal-block toggles instead — flips the DB row to `status=PUBLISHED`, and then records the signal on its Telegram broadcast cycle.
   - `PUBLISHED` means **the NATS server has the signal**. The broker refuses to publish without a live connection, and after publishing waits up to 2 s for the server to answer a flush. It does not mean that a worker took it: core NATS does not say who listened, and a signal that no worker is to receive is `PUBLISHED` as well.
   - A publish that is not confirmed may still have arrived. It is sent again under the same `signal_id`, which a worker does not execute twice.
   - Every row records the JetStream message it came from in `delivery_key` (stream sequence + store time). JetStream redelivers a message whose ack never arrived — the broker crashed after the fan-out, the ack was lost — and a redelivery that finds its row does **not** mint a second `signal_id`: a row still `QUEUED` with no recorded attempt is fanned out again under the **same** `signal_id` (workers de-duplicate on it), anything else is acked and dropped.
   - The fan-out's two halves are recorded separately, because only one of them can be taken back: `status=PUBLISHED` says the NATS server has the signal, `broadcast_at` says the Telegram cycle write landed. A row that is `PUBLISHED` with `broadcast_at IS NULL` is resumed by retrying **the cycle write alone** — nothing is published a second time, which is what a redelivery of a failing broadcast write used to do on every delivery.
   - The **rejection gates** run right after it, for a signal that owns no row yet. They refuse by writing the signal as a `REJECTED` row (`attempts=0`) and sending a `Broker signal rejected` line to the operator channel; nothing is published to a worker and nothing joins a broadcast cycle. The row is the point — a producer that published straight onto `SIGNALS.<strategy>` is never told, so the table is the only place the decision can be read back from — and its `idempotency_key` is what makes a redelivery of a refused signal find the decision instead of re-running the gate and re-notifying every 5 s for an hour. `REJECTED` is terminal and distinct from `FAILED`: "decided not to deliver" rather than "meant to deliver and could not". Neither the retry job (`attempts > 0`) nor the reconnect replay (`PUBLISHED`/`QUEUED` only) ever picks such a row up.
     - **A strategy named after a system subject.** The strategy is the subject the fan-out publishes on, and the broker may publish anywhere, so a strategy called `ADMIN` or `$JS.API.…` would let its producer write where only the broker may. Refused for every action, a `FLAT` included, and on both paths, when the name up to its first dot is `ADMIN`, `SYSTEM`, `TRADE`, `SIGNALS`, `SIGNALS_DEMO`, `CHARTS`, `CHART_REDRAW`, `WORKER` or `WORKER_CONNECTED`, or starts with `$` or `_INBOX`. A name that only begins like one (`ADMIN_HEDGE_V1`) is a normal strategy. The webhook still answers `202`: the refusal shows in the operator channel and in the table.
     - **A stale entry.** A `LONG` / `SHORT` whose payload `timestamp` is more than `SIGNAL_MAX_AGE_SECONDS` (default `60`) from the broker's clock, in either direction — a future stamp is a producer whose clock is wrong. The age is measured at first handling, so an envelope that sat in the stream through a restart or a database outage is refused too, while a redelivery of an entry already accepted is still finished; an entry sent again by the retry job is measured again, see step 4. A close is never refused for its age: it still has a position to close, and over NATS its producer is not told otherwise. `0` disables the limit, and the drill subject `SIGNALS_DEMO` is not gated at all.
     - **Which path the limit covers.** The broker stamps `"source": "WEBHOOK"` on the envelopes it writes from `POST /secret/webhook`, so `SignalWorker` can tell a webhook delivery from a direct publish; an envelope without the key is read as a direct publish, the stricter of the two. The limit covers direct publishes always and webhook deliveries only when `SIGNAL_MAX_AGE_GATES_WEBHOOK=true`, because a TradingView alert template may interpolate the bar's *open* time and would otherwise have every entry on an M5 chart refused the day this is switched on. The marker sits beside `payload`, never inside it: the payload schema stays one for every producer, and the idempotency digest is taken from the payload alone.
     - **A close whose cycle's entry was rejected.** Nothing was opened for it to close, so forwarding it would hand a worker an orphan `FLAT` — which a worker that tracks positions per `(strategy, symbol)` rather than per cycle reads as "close everything on this strategy" and answers by flattening an unrelated live position. Matched on `strategy` + `signal_uxid`, not on `symbol` (the column holds it exactly as the producer spelled it), and true only when *every* entry persisted for the cycle is `REJECTED` — a cycle re-entered fresh is live again. A cycle with no persisted entry is left alone, and a failed lookup is NAK-ed rather than read as "the entry is fine". This gate is not scoped by source: the question is what the broker's own records say, not who is asking.
   - The block gate stops **entries only**. While `signal_blocked` is on, a `LONG` / `SHORT` ends as a `REJECTED` row with a `Broker signal rejected` line to the operator channel, exactly like the refusals above. A TP, SL or `FLAT` goes out as usual: its producer sends it once, and the position it closes is still open. The row matters for the exits of the blocked entry itself: their cycle's entry is `REJECTED`, so they are refused too, also after the block is lifted. An unchanged copy of a blocked entry that arrives later is a duplicate and is not sent either.
   - **That link needs a `signal_uxid`.** Without one, nothing tells the exit of a blocked entry from the exit of a trade that is still open, so both are sent: dropping the wrong one would leave a position without its exit. A worker that holds one position per symbol may then close an earlier trade with it.
   - The block gate **fails closed**: if `signal_blocked` cannot be read, the entry's envelope is NAK-ed and retried rather than forwarded past a block the operator may have set. An exit does not read the setting.
   - A payload that cannot be turned into a `TradingSignal` is marked `FAILED` at once — the same input fails the same way on every retry.
   - An envelope whose handling raised (e.g. the database is down) is first retried **in place** — 0.5 s, 1 s, 2 s, 4 s — so a transient failure cannot let a later signal of the same cycle (its FLAT, its SL) overtake it. Only then is it NAK-ed with a 5 s delay, so a longer outage is retried at a steady pace instead of in a tight loop.
   - A fan-out failure (or an unparseable payload) whose outcome cannot be written to the row is handed back to JetStream too: a row left `QUEUED` with no recorded attempt is one the retry job never revisits.
   - An envelope still failing the same way after 720 deliveries (about an hour at the 5 s NAK delay) is terminated at `error` rather than redelivered for ever — the same bound `TRADE` reports have. By then the failure is not transient and the alert is far too stale to send to a worker.
3. On a fan-out failure the row stays `QUEUED` but `record_attempt_failure` decrements `attempts` and stamps `last_attempt`. The JetStream message is `ack`-ed regardless — retries are driven by the DB rather than JetStream redelivery so the two mechanisms cannot race.
4. **`SignalRetryJob`** (`broker/services/signal_retry_job.py`) ticks every `settings.signal.RETRY_INTERVAL_SECONDS` (default `15`), looks up rows still `QUEUED` with `attempts > 0` and `last_attempt` older than that same interval, and hands each to `SignalProcessingService.retry_signal`. The retry rebuilds the `WebhookPayload` from `row.raw` and calls `_fanout` again.
   - **An entry passes the gates again first.** It is not sent when signals are blocked, when a TP, SL or `FLAT` of its cycle was handled after it (nothing would close the position it opened), or when it is older than `SIGNAL_MAX_AGE_SECONDS`. The age runs from the payload `timestamp` if that was within the limit on arrival, otherwise from the moment the broker stored the signal. Such an entry ends as `FAILED` and the operator channel is told why. It is not `REJECTED`, because the exits of a rejected entry are refused, and the attempt that was not confirmed may have opened a position.
   - The second of those gates also applies to an entry JetStream redelivers because its first fan-out was interrupted.
   - **Without a `signal_uxid`** the broker gives every payload an id of its own, so an entry and its exit do not share one. An exit whose id no entry carries therefore counts as well when it has the same strategy and symbol (exchange prefix and case aside).
   - **An exit is never gated**: the position it closes may still be open.
   - **A tick does nothing while NATS is down**, and one that loses the connection halfway stops there, so an outage does not use up the attempts of an exit. It goes out on the first tick after the connection is back.
   - **An exit still owed goes out before the next entry.** A worker that holds one position per symbol closes by strategy and symbol, so an exit arriving behind the next entry would close the position just opened. Before any `LONG` / `SHORT` is sent, first time or again, the broker sends the exits of that strategy whose publish had failed. If one fails once more, the entry is held back and retried like a failed publish; that costs the exit no attempt. An exit given up on (`FAILED`) holds nothing back, and an exit never waits for another one.
5. Once `attempts` would drop below `1`, the row is flipped to `status=FAILED` and no longer picked up.

**The Telegram message does not wait for the workers**: the signal joins its broadcast cycle on the first attempt, whether or not the publish succeeded, and a retry does not write it again. The channel can therefore show an entry that no worker received. Only when that write failed as well does a retry make up for it; the line then carries `Attempt: N`.

**Notifications never sit on the signal path**: the fan-out hands its Telegram message to a `QueuedNotifier` and moves on. `api.telegram.org` is throttled or filtered on many networks — the connection is accepted and no response arrives, so a send hangs for the whole `TELEGRAM_HTTP_TIMEOUT` — and the `SignalWorker` handles envelopes one at a time, so awaiting that send would delay the *next* signal's delivery to the trading workers by the same amount. NATS lifecycle alerts are queued for the same reason: nats-py awaits those callbacks inside its own reconnect loop.

**The broker's own connection repairs itself.** nats-py reconnects after a network drop, but after most `-ERR` answers (a refused login, a connection limit) it closes the client for good. `broker/nats_recovery.py` then has a new client built, pausing 1 s, 2 s, 4 s… up to 30 s between attempts. Streams are ensured and every subscription and consumer is restored before the connection counts as recovered. When JetStream refuses the consumer of a `TRADE` stream, reports are read over core NATS instead, as at startup, so signals are not held up by it. The operator channel gets `NATS Still Down` once, after about a minute without success, and `NATS Reconnected` once the new connection has held for 30 s (if the network happens to be down at that moment, once it is back); a server that accepts the login and closes again is one outage, not many. A deliberate shutdown sends neither. While an ordinary drop lasts, each distinct error, such as a refused login, is logged at `error` once and at `warning` for the attempts after it.

Enable JetStream on your NATS server (`nats-server -js -sd <path>`) — the bundled `docker-compose.yml` already does so and mounts the `nats_data` volume for durability.

## `SYSTEM` handshake

The broker accepts worker keys for `FOREX/MT5`, `FOREX/CTRADER` and
`CRYPTO/BINANCE`. Use a separate key per account. Both Forex gateways receive
the same handshake format and strategy magic map rules.

For cTrader, the numeric ID is the Open API `ctidTraderAccountId` configured
in `[ctrader].account_id`. The Worker checks `traderLogin` separately.
Send `FOREX-CTRADER-<ctidTraderAccountId>` on `SYSTEM` and the bare ID as a
string on `TRADE` and account-scoped `ADMIN`. All three use `market: "FOREX"`
and `gateway: "CTRADER"`. See the [example](../examples/nats/subjects.md).

When a worker successfully connects to NATS, it announces itself on the `SYSTEM` subject. `account_id`, `market`, and `gateway` are all required — messages missing any of them are rejected by validation. `strategies` is optional; when set, it lists the strategy subjects the worker subscribes to and selects both the magic-map entries and the signal replay it gets back. A worker with its own login sends the same message on `WORKER_CONNECTED.<login>`; its `strategies` are ignored, because its key says what it may have.

```json
{
  "action": "WORKER_CONNECTED",
  "account_id": "CRYPTO-BINANCE-7654321",
  "timestamp": "2026-06-30T00:00:00+00:00",
  "market": "CRYPTO",
  "gateway": "BINANCE",
  "strategies": ["wt_cross_v1", "MT5_GOLD_M5_V1"]
}
```

### Request/reply (recommended)

Workers should announce themselves with **NATS request/reply** (`nc.request(...)`) rather than a fire-and-forget publish. The broker replies **directly on the request's inbox** with the outcome of the handshake, so:

- the reply reaches only the worker that asked (no fan-out to every `SYSTEM` subscriber), and
- the worker's `request` **always resolves** — on success or on an error — instead of hanging.

Because the reply is worker-driven, a worker that connects while the broker is **down or restarting** simply **times out and retries**; the handshake is idempotent, so retries are safe. This closes the delivery gap of plain fire-and-forget pub/sub, where a `WORKER_CONNECTED` published before the broker's subscription was active would be lost silently.

**One handshake, one reply.** A NATS reply inbox accepts a *single* message: `request()` resolves its future (or, in the `old_style` form, auto-unsubscribes at `max_msgs=1`) on the first reply and silently drops everything after it. So the broker answers with exactly one of two actions, and the successful one carries the worker's **whole** initial configuration:

| Situation | Reply action | Payload |
| --------- | ------------ | ------- |
| Config loaded | `WORKER_CONNECTED_ACK` | `strategy_magic_map`, `retry_signals`, `settings`, and `crypto_leverage_init` (crypto only) |
| Crypto settings missing/invalid | `WORKER_CONNECTED_ERROR` | `reason` |
| Broker settings unreadable (database error), any market | `WORKER_CONNECTED_ERROR` | `reason: "broker settings unavailable"` — retry the handshake |
| The key is tied to another account, or the account already has another key | `WORKER_CONNECTED_ERROR` | `reason`. The worker trades nothing and asks again every 30 seconds, so it starts by itself once the other key is revoked. Until then it does not track its open positions either: revoke the old key first when you replace one |

```json
{
  "action": "WORKER_CONNECTED_ACK",
  "account_id": "CRYPTO-BINANCE-7654321",
  "timestamp": "2026-06-30T00:00:00+00:00",
  "strategy_magic_map": { "wt_cross_v1": 20260617 },
  "retry_signals": [],
  "settings": { "signal_blocked": true, "max_open_orders": 3, "risk_level": 0 },
  "crypto_leverage_init": {
    "symbols": ["BTC", "ETH"],
    "default_leverage": 10
  }
}
```

The four blocks are always present, so a worker can parse them unconditionally:

- **`strategy_magic_map`** — the strategy → magic-number map, see [Strategy magic map](#strategy-magic-map) below. `{}` when nothing matched.
- **`retry_signals`** — the catch-up replay, see [Signal replay on reconnect](#signal-replay-on-reconnect) below. `[]` when there is nothing to replay.
- **`settings`** — the account's own settings, see [Account settings](#account-settings) below. Always complete: an account that has never run a command gets the defaults.
- **`crypto_leverage_init`** — `symbols` + `default_leverage` from the `crypto_allowed_symbol` and `crypto_max_leverage` `BrokerSetting` rows, for a crypto worker. `null` for every other market.

Examples: `examples/nats/system.worker_connected_ack.json` (forex) and `examples/nats/system.worker_connected_ack.crypto.json`.

If a crypto worker's settings are missing or invalid, it gets an explicit error it can log or retry on — **instead of** the ACK, never after it — rather than being told it is configured when it is not:

```json
{
  "action": "WORKER_CONNECTED_ERROR",
  "account_id": "CRYPTO-BINANCE-7654321",
  "timestamp": "2026-06-30T00:00:00+00:00",
  "reason": "crypto settings not configured"
}
```

A worker of **either** market gets the same `WORKER_CONNECTED_ERROR` with `reason: "broker settings unavailable"` when the broker cannot read the crypto settings, the strategy magic map, the account's own `settings` or the broker-wide `max_open_orders` (a database outage). The ACK is what a worker runs on until it reconnects, so the broker refuses to answer with an empty magic map or a false "not configured" it would then keep; the worker should retry the handshake after a short delay.

### Strategy magic map

The `strategy_magic_map` block of the ACK carries the strategy → magic-number map the worker needs, for **both** markets. It is sourced from the `strategy_magic_map` `BrokerSetting` (stored as JSON text) and filtered down to just the strategies the worker announced in `strategies`, so each worker only receives its own entries. Because it is filtered per worker, it rides on the request's reply inbox (or, for a fire-and-forget `publish`, on the shared `SYSTEM` subject with the `account_id` for the worker to filter). It is mandatory — present even when the resulting map is empty (the worker announced no mapped strategy, or the setting is unset).

```json
{
  "strategy_magic_map": {
    "MT5_GOLD_M5_V1": 20260409,
    "MT5_MULTI_M5_V1": 20260708
  }
}
```

Edit the map with `POST /admin/settings/strategy-magic-map` (or the Telegram bot's `/admin_magicmap`); every worker with a key of its own is sent its part of the new map at once, in a `WORKER_STRATEGIES_UPDATE`. A strategy with a position open on MT5 keeps its old number there until that position is closed, and the broker refuses to give that number to another strategy meanwhile (`409`, with the reason in the bot). Give a new strategy a number that was never used. With the shared token, workers pick it up on their next connect.

### Account settings

The `settings` block of the ACK carries what the account's **owner** set from the bot — as opposed to the broker-wide `BrokerSetting` rows behind `strategy_magic_map` and `crypto_leverage_init`. It is the `accounts.settings` JSONB column of that one account, so each worker only ever sees its own.

```json
{
  "settings": {
    "signal_blocked": true,
    "max_open_orders": 3,
    "risk_level": 0
  }
}
```

| Key | Type | Set by | Meaning |
| --- | ---- | ------ | ------- |
| `signal_blocked` | bool (default `false`) | bot `/prevent` → `true`, `/allow` → `false` | The owner has blocked new entries for this account. Same state the `BLOCK_SIGNAL` / `ALLOW_SIGNAL` ADMIN messages push live |
| `max_open_orders` | int (never `null` on the wire) | bot `/maxorders`, else the `max_open_orders` `BrokerSetting` | How many positions the account may hold at once; `0` disables the cap. This is what the worker enforces as its `MAX_OPEN_ORDERS` limit |
| `risk_level` | int `0`–`5` (default `0`, never `null`) | bot `/risk` | The risk of every new entry, for all books: level N takes the signal's `risk_levels[N]`. `0` leaves it to the worker's `.env`, else to the signal. It is a number because a worker reads `null` as "not pushed" and would stay on the old level |

**`max_open_orders` has two scopes, and the worker sees one.** The owner's own
value lives in `accounts.settings`; when they have set none, the account
inherits the broker-wide `max_open_orders` `BrokerSetting` (default `5` when
that row is unset or unreadable). The broker resolves the two **before** it
replies, so the ACK always carries a concrete number and a worker never has to
know a global default exists. On the worker side this replaces its old
`MAX_OPEN_ORDERS` env var, which no longer exists: a worker falls back to its
own built-in default of `5` only if the broker sends no value at all.

Both scopes are editable at runtime, each by whoever owns it:

| Scope | Edited by | Applies to |
| ----- | --------- | ---------- |
| Account | bot `/maxorders`, or `POST /v1/telegram/{id}/settings/max-open-orders` | That one account. Sending `null` clears the override and goes back to inheriting |
| Broker-wide | bot `/admin_max_orders`, or `POST /admin/settings/max-open-orders` | Every account that has **not** set its own; the ones that did keep theirs |

A change does not wait for the worker to reconnect: both endpoints push the
account's resolved `settings` block to the worker(s) concerned as a SYSTEM
`WORKER_SETTINGS_UPDATE` — the same block, the same values and the same
worker-side code path as the ACK's, so the live push and the next handshake can
never disagree. The push is best-effort (an account with no `gateway` recorded
yet has no worker id to address, and a NATS failure is logged, not surfaced):
the stored value is the contract, and the next handshake re-delivers it.

**Why it is in the handshake at all.** A command like `/prevent` publishes an ADMIN message, which only reaches a worker that is connected *right now*. Before this block existed, a worker that restarted came back **unblocked** — it had no way to learn that its owner had stopped it while it was away. `POST /v1/telegram/{id}/commands/prevent` now writes `signal_blocked` to the account **before** publishing, and every handshake replays it: the ADMIN message is the live push, the column is the durable state, and a worker reconciles to it on every connect.

Enforcement lives in the worker — the broker records and reports the setting, it does not filter signals per account on its behalf.

The block is read fresh from the row on every handshake (deliberately **not** cached like the broker-wide settings, which are per-broker and shared by every worker): a command run between two connects must reach the second one. Unknown keys in the column are dropped from the payload, so a worker only ever receives keys this broker version knows — they are not erased from the row, since writes merge (`settings || patch`) rather than replace.

Adding a setting is a field on `AccountSettings` (`broker/schemas/account_schema.py`) plus its key in `broker/constants.py`, written from the command's endpoint — no migration, the column is a blob. A setting that also has a broker-wide default resolves in `broker/services/account_settings_service.py`, which is the single place both the handshake and the live push go through.

### Fire-and-forget (backward compatible)

A worker may still `publish` `WORKER_CONNECTED` without a reply inbox. In that case the broker broadcasts the same `WORKER_CONNECTED_ACK` on the shared `SYSTEM` subject and every worker filters by `account_id`; error outcomes can only be logged, not signalled back. Request/reply is preferred precisely because it removes that blind spot and keeps one worker's configuration out of every other worker's inbox.

The broker filters its own outgoing `SYSTEM` actions (`CRYPTO_LEVERAGE_INIT`, `WORKER_CONNECTED_ACK`, `WORKER_CONNECTED_ERROR`) by `action`, so it never reacts to its own messages.

### Signal replay on reconnect

The `retry_signals` block of the ACK carries every signal the broker persisted in the last `max_retry_timeout` seconds (default `60`, tunable via the `max_retry_timeout` broker setting) whose `strategy` is in the worker's announced `strategies` list and whose status is `PUBLISHED` or `QUEUED`. A `LONG` / `SHORT` whose publish failed is left out while it is `QUEUED`: the retry job sends it, after the gates of step 4 above. A `FAILED` signal — one the broker gave up on, or one the block gate dropped — is never replayed. It is a **list** of the same signal objects normally published on the `{strategy}` subject, so the worker can feed them straight back into its usual signal handler and de-duplicate against live signals by `signal_id`.

Empty when the worker has no strategies, or when there is nothing recent to replay. For a worker with its own login the list comes from its key, plus any strategy its account still holds a position on, for which exits are replayed and entries are not.

```json
{
  "retry_signals": [
    {
      "signal_id": "sig_123456789_long",
      "timestamp": "2026-07-15T23:59:30+00:00",
      "strategy": "wt_cross_v1",
      "action": "LONG",
      "symbol": "XAUUSD",
      "price": 2350.5,
      "quantity": 0.1,
      "sl": 2340.0,
      "tp1": 2370.0,
      "tp2": 2390.0,
      "risk_percent": 1.0,
      "use_equity_sizing": true
    }
  ]
}
```

### Live config push on admin update

The handshake pushes crypto config when a worker *connects*. To also update workers that are **already connected**, `POST /admin/settings/crypto-allowed-symbol` and `POST /admin/settings/crypto-max-leverage` send a `CRYPTO_LEVERAGE_INIT` on the shared `SYSTEM` subject right after persisting the change, so the new value applies immediately instead of waiting for the next reconnect (up to the ~30s settings cache).

The broker looks up every **crypto account** in the `accounts` table and addresses one message per account to its `<market>-<gateway>-<account_id>` worker id — built from the account's `market`, `gateway`, and `account_id` — so each worker filters by its own id:

```json
{
  "action": "CRYPTO_LEVERAGE_INIT",
  "account_id": "CRYPTO-BINANCE-7654321",
  "timestamp": "2026-06-30T00:00:00+00:00",
  "symbols": ["BTC", "ETH"],
  "default_leverage": 10
}
```

Both `symbols` and `default_leverage` are read back from `BrokerSetting`, so whichever setting the admin did *not* just change is included from the DB. The push is best-effort: the setting is already persisted (and still reaches workers on their next handshake), so if the complementary setting is missing or invalid, a crypto account has no `gateway` recorded yet, or a publish fails — the affected message is logged and skipped while the endpoint still returns `200`.

The same pattern covers the account `settings` block, for both markets. A change
to `risk_level` (bot `/risk`), or to `max_open_orders` — by its owner from the bot's `/maxorders`
(`POST /v1/telegram/{id}/settings/max-open-orders`) or by an admin changing the
broker-wide default (`POST /admin/settings/max-open-orders`) — publishes a
`WORKER_SETTINGS_UPDATE` carrying that account's **resolved** block:

```json
{
  "action": "WORKER_SETTINGS_UPDATE",
  "account_id": "FOREX-MT5-12345678",
  "timestamp": "2026-06-30T00:05:00+00:00",
  "settings": { "signal_blocked": false, "max_open_orders": 3, "risk_level": 2 }
}
```

The whole block goes out, not just the field that changed: the worker applies it
through the very same code path as the ACK's `settings`, which reads every
setting it knows. An account-scoped change pushes to that one account; a change
to the broker-wide default pushes one message per account, each carrying the
value *that* account resolves to — so an account with its own cap receives the
value it already had rather than the new default. Best-effort on the same terms
as above.

Because every message carries the whole block, the broker sends an account's
settings, `/prevent` and handshake answers in the order in which they were stored.
An account that cannot be read is skipped rather than sent defaults.

### Strategies changed while connected

`/admin_worker_strategies` sends the worker a `WORKER_STRATEGIES_UPDATE` on `WORKER.<login>.SYSTEM`, before the first signal of a new strategy can follow it on the same connection:

```json
{
  "action": "WORKER_STRATEGIES_UPDATE",
  "account_id": "FOREX-MT5-12345678",
  "timestamp": "2026-12-24T00:00:00+00:00",
  "strategies": ["MT5_GOLD_M5_V1"],
  "strategy_magic_map": {"MT5_GOLD_M5_V1": 20260409}
}
```

`strategies` is `null` for all and `[]` for none; the `WORKER_CONNECTED_ACK` carries the same field. `strategy_magic_map` also covers strategies the account still holds a position on. The worker subscribes to nothing new: it needs the magic numbers to place orders, and the list only to show it. One that is offline gets both in its next handshake.

## Prop statistics requests

A worker that trades a prop account keeps one row of statistics per UTC day, in its own database only. The broker asks for them, or has them deleted, when the owner runs `/dailyreport` or `/resetpropstats` in the bot. Both are core NATS requests to `WORKER.<login>.ADMIN`, answered on the request's inbox within 8 seconds (`broker/services/prop_stats_service.py`):

```json
{"action": "PROP_REPORT", "timestamp": "2027-01-01T10:00:00Z", "market": "FOREX", "gateway": "MT5", "account_id": "12345678"}
{"action": "PROP_STATS_RESET", "timestamp": "2027-01-01T10:00:00Z", "market": "FOREX", "gateway": "MT5", "account_id": "12345678"}
```

`account_id` is the bare id, as in the other account-scoped `ADMIN` messages. The answers:

```json
{"ok": true, "action": "PROP_REPORT", "account_id": "12345678", "generated_at": "2027-01-01T10:00:00Z", "currency": "USD",
 "total": {"capital": 10000.0, "balance": 1000.0, "real_balance": 9880.0, "trades": 12, "profit": 300.0, "loss": 420.0, "max_loss": 1000.0, "remaining_max_loss": 880.0},
 "daily": {"day": "2027-01-01", "balance": -120.0, "trades": 3, "profit": 40.0, "loss": 160.0, "max_daily_loss": 300.0, "remaining_daily_loss": 180.0, "remaining_daily_equity": 150.0},
 "unpriced_exits": 0}
{"ok": true, "action": "PROP_STATS_RESET", "account_id": "12345678", "deleted_rows": 7}
{"ok": false, "error": "PROP_DISABLED", "message": "…"}
```

- `error` is `PROP_DISABLED`, `WRONG_ACCOUNT`, `INVALID_REQUEST` or `UNAVAILABLE`. What the fields mean, and what the broker makes of each failure, is in [API](api.md#get-v1telegramtelegram_user_idprop-stats).
- The broker ignores fields it does not know, and drops an answer that names another action or account.
- **No answer to a reset does not mean that nothing was deleted**, and neither does `UNAVAILABLE` or a code the broker does not know. The bot says so instead of reporting a failure. While the broker is not connected to NATS it sends no request at all: nats-py would keep it and deliver it later.
- A worker that is too old logs the unknown action and does not answer, which ends as a timeout. Update the broker first: until it has given the worker's login the right to reply, NATS refuses the answer.
- Workers on the shared token have no login and cannot be asked.
