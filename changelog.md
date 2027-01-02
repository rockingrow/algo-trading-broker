# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Forex accounts can use `CTRADER` alongside `MT5` in account registration,
  worker key binding and Telegram's gateway pickers. Deploy the broker and
  bot before starting the cTrader worker. Crypto still uses `BINANCE`.
- **`/dailyreport` shows the prop trading statistics of the active account**, as its
  worker has them at that moment: the totals and the current UTC day. The broker
  asks the worker over NATS (`PROP_REPORT`) and keeps no copy. The bot says so when
  the worker is offline, does not answer, or has prop trading switched off. Backed by
  `GET /v1/telegram/{telegram_user_id}/prop-stats`.
- **`/resetpropstats` deletes those statistics on the worker** (`PROP_STATS_RESET`)
  after a confirmation tap, and sets the totals to 0. Backed by `POST
  /v1/telegram/{telegram_user_id}/prop-stats/reset`.
- **`/exporttrades` sends the whole trade history of the active account as a CSV
  file.** Numbers have a decimal point, and the bot warns that a spreadsheet set to
  decimal commas misreads them. Backed by `GET /v1/telegram/{telegram_user_id}/trades/export`.
- A worker's NATS login may answer a request the broker sends it, once per request.
  The broker rewrites the existing logins when it starts; no key has to be issued
  again. Deploy the broker and bot before the worker that answers. No database
  change is required.
- **Reply notices leave the public broadcast chats after a day.** An hourly job
  deletes each one 24 hours after it was posted, and a clean run deletes those of
  the trades it cleaned. Private chats keep theirs. Change the lifetime, or switch
  the deletion off, with `/admin_public_reply_ttl` or `POST
  /admin/settings/public-reply-ttl`. Replies posted before the upgrade stay. Apply
  Alembic revision `b5d2f8a1c360` before starting the broker.

### Changed

- Forex workers now require an exact gateway match to update an existing
  account or trade. [Check legacy rows](docs/database.md#before-enabling-ctrader)
  before upgrading, and first update any worker older than 2026-07-19: it sends no
  gateway and could not close its open trades. Migration `1a5a13884d8b` backfills verified MT5 rows and
  stops the upgrade if any Forex account or open trade remains ambiguous
  or an open broadcast has conflicting legacy and MT5 holders.

### Fixed

- A market or gateway filter on an admin FLAT also limits which Telegram
  cycles close. A worker outside the filter can still hold the position.
  Signals no worker took stay open under such a filter; the bot, the admin
  notice and `signals_left_open` in the API response now say how many.
- `POST /admin/flat` reads a blank `gateway` as no filter. It sent the FLAT to
  every worker but closed no Telegram cycle.
- Text in the `/exporttrades` file can no longer start a formula after a `;` or
  a line break, where a spreadsheet set to decimal commas begins a new cell.
- The cTrader documentation and examples identify accounts by the
  Open API `ctidTraderAccountId`. The displayed login is a separate field.
- Closed Telegram cards now accept late PnL and exit reason corrections without repeating unchanged edits.
- Telegram trade cards and lists now use worker-reported net position PnL. Closed cards show the strategy exit reason when supplied. Apply Alembic revision `8df12aeb6051` before starting the broker.
- Migration `1a5a13884d8b` also runs on an empty database. It used the `TP1`
  broadcast status in the transaction that adds it, so a new broker restarted
  in a loop.
- Migration `d9a3c6e1f472` joins `c41d7e09b2a5` and `b5d2f8a1c360`.
- Migration `c41d7e09b2a5` joins `1a5a13884d8b` and `8df12aeb6051`. A database
  that has only one of them gets the other on the next start. To roll back, name
  the target: `make db-downgrade rev=f3b7c1d8e492`. Back up the database first: this
  deletes the PnL and the exit reason of every trade, and a later upgrade does not
  bring them back.

## [1.4.1] - 2026-12-28

### Added

- **`/risk` sets how much an account risks per trade: level 1, 2, 3, 4, 5 or
  Default.** Level N risks N percent on every new entry of every book; Default
  goes back to the worker's own `.env` or each book's risk. The level is stored on
  the account (`accounts.settings.risk_level`), pushed to a running worker at once
  and sent again on every connect. Backed by `GET` and `POST
  /v1/telegram/{telegram_user_id}/settings/risk-level`. No database change is
  required. Update the workers first: an older one ignores the setting and logs an
  error about it on every connect.
- **An entry can carry the same trade at five risks.** `position.risk_levels` is
  optional and holds price, quantity, SL, TP and risk for the levels `"1"` to
  `"5"`. It is forwarded to the workers as it came. The other fields stay the
  book's default. The private broadcast chats list every level, the public ones
  and `/signal` show only the default. An unusable level is dropped and logged; it
  never refuses the signal.
- **The sample messages are checked field by field.** `examples/nats/` now holds
  what the broker and the worker really send, `null` fields included, and the same
  files are kept in `algo-trading-worker`; the webhook, chart and drill samples are
  the same in `quant-trading-engine`. A test fails when a field is renamed or added
  on one side only. No message changed.
- **`scaling` is documented as what it is: multipliers.** `docs/api.md` and the
  scale-in sample described price levels and lots; every sender and the worker use
  factors, such as `0.5` for half.
- **`make lock-check` catches a stale lockfile.** It fails when `uv.lock` or
  `bot/uv.lock` no longer matches its `pyproject.toml`, and `make check` now
  runs it before the linter.
- **`/admin_signal` says where each public message stands.** Every public copy
  gets a `Status` line: `opened`, `closed` (with when it is due to be collapsed)
  or `cleaned` (with when it was). `GET /admin/broadcast-messages/{signal_uxid}`
  now returns `chats[].collapsed_at` and `expiry_enabled`; no time is promised
  while collapsing is switched off. No database change is required.
- **Workers are managed from Telegram.** `/admin_worker_add` issues a key and
  shows the lines to paste into the worker's `.env`, `/admin_worker_list` shows
  who is online, offline or has never connected, `/admin_worker_strategies`
  changes which strategies a worker is sent, and `/admin_worker_revoke`
  disconnects one or all of them at once. A key works for the first trading
  account that uses it. The database gains a `worker_keys` table.
- **The broker decides which strategies a worker receives.** A change applies
  from the next signal, without a reconnect. A strategy taken away sends no new
  entries, but while the account has a position open on it, its TP, SL and FLAT
  still arrive. A worker cannot claim such a position on a strategy it was never
  given; the operator channel is told when one tries. "All strategies" means those of the worker's own market, told
  apart by the signal's symbol.
- **A new magic number reaches the workers that are already running.** Saving the
  map sends each worker with a key the numbers of its strategies; it used to take
  a restart of the worker. An open MT5 position keeps the number it was opened
  under until it is closed, and that number cannot be given to another strategy
  meanwhile; the bot now says why a map was refused.
- **Workers can connect from outside your network.** With Tailscale on and
  `NATS_USER=broker`, NATS is reachable over TLS at port 8443 of the node's
  public name. Whoever runs the worker does not need Tailscale.

### Changed

- **The docs say that no worker is needed.** The broker is a complete signal
  publisher to Telegram on its own, so a signal that no worker takes is a normal
  outcome and not a delivery failure. Nothing in the broker changed.
- **The Telegram message no longer waits for the workers.** A signal appears in
  the channel on the first attempt even when it could not be handed to NATS; it
  used to wait for a retry, and never appeared when every retry failed. The
  channel can therefore show an entry that no worker received, and the
  `Attempt: N` line is now rare.
- **A signal that no worker is to receive is logged at `info`.** It is normal
  for a broker that only feeds Telegram.
- **Image builds fail on a stale lockfile.** The broker and bot images run
  `uv sync --locked`, so an `uv.lock` that no longer matches its
  `pyproject.toml` stops the build instead of being relocked inside the image.
- **A new closed-message lifetime reaches trades already closed.** Setting it
  with `/admin_closed_ttl` or `POST /admin/settings/closed-message-ttl` used to
  apply only to later closes. It now also moves the deadline of closed trades
  still waiting to be collapsed, counted from when the broker recorded their
  close, and the response
  carries how many as `rescheduled`. A shorter value can make some due at the
  next midnight. No database change is required.
- **`broker/api/admin.py` and `broker/api/telegram.py` are packages**, one module
  per subject. Paths, responses and the generated API docs are unchanged. The
  logger names in the broker's log gain the module, e.g.
  `broker.api.admin.trading`.
- **`broker/services/broadcast_service.py` keeps only the writer.** The dispatcher
  that edits the Telegram messages is in `broadcast_dispatcher.py`, with
  `broadcast_chat_delivery.py`, `broadcast_collapse.py` and `broadcast_charts.py`
  beside it. Messages are unchanged; log lines carry the new module names.

### Fixed

- **The broker starts again with `TELEGRAM_LOG_ERRORS_ENABLED=true`.** With that
  and `TELEGRAM_ENABLED` on, the migration step crashed on a circular import
  (`cannot import name 'Account'`) and the container restarted forever.
- **The block switch no longer drops the exits of open trades.** With
  `signal_blocked` on (`POST /admin/settings/block-signal`, `/admin_settings`) the
  broker dropped every signal, the TP, SL and `FLAT` of positions already open
  included, and nothing sent them later. It now stops `LONG` and `SHORT` only. A
  blocked entry is stored as `REJECTED` instead of leaving no trace, so the exits
  of its own cycle are refused, also after the block is lifted: they used to reach
  the workers then and could close another trade on the symbol. The operator
  message names the strategy, action and cycle. **If you used the switch to freeze
  open positions, it no longer does that.** `/prevent` for one account is decided
  in the worker, which has the same fix. **Update with the switch off**: an entry
  the old version blocked left no record, so its exits would be sent. The same
  holds for producers that send no `signal_uxid`, whose exits cannot be tied to
  the entry they belong to.
- **A database error no longer lifts `/prevent` or an account's own limits.** When a
  worker connected while the broker could not read its account, it was told the
  defaults: not blocked, the broker-wide cap on open positions. The broker now
  answers `WORKER_CONNECTED_ERROR` ("broker settings unavailable") and the worker
  asks again every 30 seconds. A running worker trades on with the settings it has.
  One that has just started opens nothing until the database answers.
  `/maxorders` now fails with nothing changed when the broker-wide cap cannot be
  read, instead of pushing the built-in one.
- **Settings reach a worker in the order they were given.** `/maxorders`, a change of
  the broker-wide cap and a handshake each send the account's whole block, and one
  composed just before a `/prevent` could arrive after it and unblock the worker.
- **An entry is no longer sent after its own FLAT.** An entry whose first
  publish failed was sent again up to three times whatever had happened since,
  and nothing closed the position it opened. It is now given up on when signals
  are blocked, when an exit of its cycle has been handled, or when it is past
  `SIGNAL_MAX_AGE_SECONDS`; the row ends `FAILED` and the operator is told why.
  Alerts that carry no `signal_uxid` are matched by strategy and symbol.
  Exits are still retried unconditionally. A worker that connects meanwhile is
  not handed such an entry in its replay either.
- **A late exit no longer closes the next trade.** An exit whose publish failed
  went out up to half a minute later, possibly behind the next entry of the same
  strategy, and a worker that closes by symbol then closed the new position. The
  broker now sends owed exits first and holds the entry back while that fails.
- **A signal counts as `PUBLISHED` only once the NATS server has it.** While the
  broker was reconnecting, signals were recorded as sent although they were only
  waiting in memory. They now fail and are retried, and an outage does not use
  up the attempts of an exit.
- **The broker recovers when NATS closes its connection for good.** After an
  error such as a refused login it stayed up without NATS until it was
  restarted. It now builds a new connection, restores its subscriptions and
  tells the operator once if that takes more than a minute.
- **A NATS outage reports each error once, not once per attempt.** With
  `TELEGRAM_LOG_ERRORS_ENABLED` on, Telegram repeated the same one about once a
  minute. A login that is refused after the connection was lost is reported too,
  as the reason why waiting does not bring it back.
- **Stopping the broker while NATS is reconnecting no longer raises**, and an
  ordinary stop no longer announces `NATS Disconnected`.
- **A rejected order with a long reason is no longer lost.** A worker's `comment`,
  `reject_reason` or `account_name` of more than 255 characters did not fit its
  column, so the whole report was refused, sent again for about an hour and then
  dropped, and the owner never learned that the order had been rejected. Such a
  text is now cut to 255 characters, ending in `…`. No worker or database change
  is required.

### Security

- **A linked Telegram user only sees and closes the trades of their own account.**
  Two accounts on different markets or gateways can have the same account id, and
  `/trades`, `/status` and the endpoints behind them (`GET
  /v1/telegram/{telegram_user_id}/trades` and `/positions`) then showed each
  owner the trades of both. They now match on market and gateway as well. A
  trade stored without a gateway is still shown, unless another account with the
  same id and market could own it. An account whose gateway was never recorded
  used to match every gateway of its market, so its owner could also open another
  owner's trade card and close the position with its Exit button. It now gets a
  trade only when no other account with the same id and market could own it. The
  live trade cards follow the same rule. Two accounts linked to the same user do
  not hide such a trade from that user. One gap is left: an account with no
  gateway that nobody is linked to does not count as another account, so trades
  its worker reports without a gateway still show under the other one. No
  database change is required.
- **A trade card stops following a trade its reader may no longer see.** A card
  already in a chat kept receiving the price and status until the trade closed,
  even after `/unlink` or a token rotation, or when the trade was another
  owner's and the card had been sent before the rule above. The next report on
  the trade now replaces the card with "This trade is no longer available.",
  without buttons. A card is still updated after `/unsubscribe`, and cards of
  finished trades are left as they are. No database change is required.
- **A worker no longer takes over another owner's account that has no gateway on
  file.** The first worker to connect or report a trade with the same account id
  and market used to write its own gateway onto that account, whoever was linked
  to it. The linked user then saw that worker's trades and could close its
  positions, and the worker was given that user's `/prevent` and `/maxorders`
  settings. A missing gateway is now filled in only by a worker on the one gateway
  the broker supports for that market (`MT5` for forex, `BINANCE` for crypto); any
  other worker gets an account of its own. A blank gateway now counts as a missing
  one instead of being stored, and rows that already hold one are still found. The
  takeover could happen only with the shared NATS token, where a worker can name
  any gateway; one that falsely names the supported gateway is stopped only by a
  key per worker. Accounts already taken over are not repaired. No database change
  is required.
- **NATS can give everybody a login of their own, and workers get theirs from
  Telegram.** One `NATS_TOKEN` shared by the broker, QTE and every worker meant
  that a token leaked from one worker host could flatten every account, send
  signals to every worker and delete the streams. With `NATS_USER=broker` in
  `.env`, QTE may only hand in signals and charts, and each worker has a key
  that reads its own messages and reports for its own account. Off by default,
  and nothing changes until it is set. Switching needs `NATS_ENGINE_TOKEN`, a
  new `NATS_TOKEN` (24 characters or more each), a key per worker, the worker
  version that uses keys, and QTE on a NATS server of its own; the steps are in
  `docs/nats.md`, "Authentication". Change `BROKER_API_KEY` too if a worker's
  `.env` ever held it: older workers asked for it without using it, and it opens
  the whole admin API.
- **A signal whose strategy is named after a system subject is rejected.** The
  strategy is the subject the broker publishes on, so a producer could have the
  broker write on `ADMIN` or `$JS.API...`, where its own login may not. Such a
  signal is now stored as `REJECTED` and reported to the operator channel, and
  nothing is published. It applies when the name up to its first dot is `ADMIN`,
  `SYSTEM`, `TRADE`, `SIGNALS`, `SIGNALS_DEMO`, `CHARTS`, `CHART_REDRAW`,
  `WORKER` or `WORKER_CONNECTED`, or starts with `$` or `_INBOX`; rename a
  strategy called exactly that.
- **Rotating a link token always hits the account you chose.** Two accounts on
  different markets or gateways can have the same account id, and the rotation
  took whichever the database returned first. It could unlink another owner's
  Telegram users and give out a token that opens that owner's account.
  `/admin_rotate` now shows market and gateway, asks which account is meant when
  the typed id belongs to several, and says before you confirm that every linked
  user is unlinked. **The endpoint changed**: it is now `POST
  /admin/accounts/{account_uuid}/link-token/rotate`, with the `id` from `GET
  /v1/accounts`, and a call with the old account id is refused with `422`. Its
  answer also carries `market` and `gateway`. Update the broker and the bot
  together; until both are, a rotation fails and changes nothing. Rotate buttons
  already in a chat have expired. No database change is required.
- **Link tokens are only shown in a private chat.** `/admin_rotate`,
  `/admin_newaccount` and `/admin_invite_url` also answered in a group, where any
  member could open the spoiler and link themselves to the account. They are now
  ignored there, like the worker commands.
- **Users are no longer asked for their link code in a group.** `/link` and
  `/start` did so, and the code still works for whoever copies it. They now point
  to a private chat, and a code sent with `/start` in a group is not used.
- **Link tokens stay out of the logs.** A database error while linking wrote the
  still valid token to the log and, with `TELEGRAM_LOG_ERRORS_ENABLED`, to the log
  chat. Database errors no longer show the values of the failed statement.
- **After a rotation, the new token really is the only way in.** Two rotations of
  one account at the same moment left two valid tokens, and somebody sending the
  old token just as it was being revoked could still be linked. Rotations of an
  account now run one after the other, and a token being revoked is refused.

## [1.4.0] - 2026-12-18

### Added

- **New broadcast charts are removable.** The broker sends a Rich Message
  when a chart is ready and adds a late chart to the existing text message.
  Expiry and admin cleanup replace the whole public message with one line,
  keeping its ID and link. Legacy photos keep their picture and receive the
  line as a caption. No database change is required.

- The bot accepts `/admin_signal` and `/find_signal` only in private chats
  with admins. Chat links page alongside their status rows. Both lookup
  commands split long histories into complete Telegram messages.

- **A collapsed trade can be read back by its signal id.** `/signal <id>` in the
  bot shows any linked user the trade again — the position block and the whole
  action timeline, re-rendered from the events the broker stored, however old
  the trade is and whatever its message in the channel now shows. `/admin_signal
  <id>` answers an admin with the private body instead, plus every chat the
  trade was broadcast to, what each chat's message is now, and a `t.me` link
  into each, so one tap lands on the message that still shows the trade. Both
  read a pasted `[CLOSED]Signal: <id>` line as the id, and both ask for one when
  sent bare. Behind them: `GET
  /v1/telegram/{telegram_user_id}/signals/{signal_uxid}` (the public body) and
  `GET /admin/broadcast-messages/{signal_uxid}` (the private body and the
  chats). Both lookups return text and leave the broadcast untouched.

- **Signal messages can be cut down to one line on request.**
  `/admin_clean_signals` in the bot, or `POST /admin/broadcast-messages/clean`,
  edits the messages of the closed trades (`CLOSED`) or of every trade (`ALL`)
  down to `[CLOSED]Signal: <id>`, in the background; `GET
  /admin/broadcast-messages` reports what still shows in full and how the run is
  doing. There is no scope for the running trades alone — a cleaned trade never
  updates again, so `ALL` is the only way to one, and its confirmation says what
  that costs. Nothing more is posted about a trade a clean has claimed, from the
  moment it claims it. One run takes the oldest 500 trades (`limit`, at most
  5000) and answers `capped` when it left more behind, so a channel years deep is
  cleared in runs an operator can wait out. The run is bounded to the trades
  counted on the confirmation screen (`created_before`, the `counted_at` of the
  overview), and a confirmation older than five minutes is not acted on.
  `broadcast_message_chats.telegram_state` records per chat what its message is,
  `broadcast_messages.cleaned_at` that an admin asked for the trade to be cut
  down. Migration `e9d2a7c4b351` adds and backfills both: run `make db-upgrade`
  before the broker restarts on this code.

- **The broadcast message of a closed trade collapses to one line.** A cycle that
  closes has its message edited down to four lines (`[CLOSED] TP2`, symbol ·
  timeframe · side, entry and levels, signal id) and is stamped with
  `broadcast_messages.expires_at`. A new job edits the message down to the single
  line `[CLOSED]Signal: <id>` at the first midnight (notification timezone) after
  that moment. On by default with a 3-day time to live
  (`BROADCAST_CLOSED_MESSAGE_TTL_SECONDS`); switched and tuned at runtime with
  `/admin_closed_expiry` and `/admin_closed_ttl`, or `GET`/`POST
  /admin/settings/closed-message-expiry` and
  `/admin/settings/closed-message-ttl`. Trades that closed before the upgrade are
  untouched. Migration `c4b8e2f6a190` adds the columns behind it: run `make
  db-upgrade` before the broker restarts on this code.

  The messages are **edited, not deleted**: the Bot API only lets a bot delete a
  message for 48 hours after it was posted, and with any sensible time to live
  every message is older than that when its turn comes, so deleting them was
  always refused. A refused edit retains the message id for retry. Only a
  confirmed missing message loses its id. Charts disappear from Rich Messages.
  Legacy photos and existing reply notices remain.
  `broadcast_messages.delete_first_refused_at` is now unused.

  **Only the public chats are collapsed** by this job and the clean run.
  Private copies keep the closing summary. Late charts cannot restore a
  collapsed message. A reopened trade that closes before delivery updates
  its original message with the new close unless an admin cleaned it.

- **A new `LONG` / `SHORT` is only taken on while its `timestamp` is fresh, and
  a refusal is now a row.** An entry whose payload `timestamp` is more than
  `SIGNAL_MAX_AGE_SECONDS` (default `60`, `0` disables) from the broker's clock
  — older, or stamped ahead of it by a wrong producer clock — is refused when
  the `SignalWorker` first handles it. The age is measured at first handling, so
  an envelope that waited out a restart or a database outage is refused too,
  while a redelivery of an entry already accepted is still finished. `TP1`,
  `TP2`, `TP`, `R_SL`, `SL` and `FLAT` are never refused for their own age, because a
  late exit still has a position to close and over NATS the producer is not told
  otherwise; the `SIGNALS_DEMO` drill is not gated at all. `timestamp` was
  already a required field of `WebhookPayload`; tests now pin that.

- **`signals.status` gained `REJECTED`**, and every refusal is persisted under
  it with `attempts = 0` rather than dropped. A refusal that left only a log
  line was invisible to everything that reads the broker's state, and a producer
  that published straight onto `SIGNALS.<strategy>` is never told — so the table
  is the only place the decision can be read back from. It is deliberately not
  `FAILED`: that one is "meant to deliver and could not", this one is "decided
  not to deliver". Neither the retry job (`attempts > 0`) nor the reconnect
  replay (`PUBLISHED`/`QUEUED` only) ever picks such a row up, and its
  `idempotency_key` is what makes a JetStream redelivery of a refused signal
  find the decision instead of re-running the gate and re-notifying every 5 s
  for an hour. The operator channel gets a `Broker signal rejected` line
  carrying the reason. Migration `d7c1e4a92b58` adds the enum label.

- **The closes of a rejected cycle are refused with it.** A `TP1`/`TP2`/`TP`/`SL`/
  `R_SL`/`FLAT` whose cycle's entry was rejected has no position to close, and
  forwarding it handed a worker an orphan `FLAT` — which a worker that tracks
  positions per `(strategy, symbol)` rather than per cycle reads as "close
  everything on this strategy" and answers by flattening an unrelated live
  position. Matched on `strategy` + `signal_uxid` (not on `symbol`: the column
  holds it exactly as the producer spelled it) and true only when *every* entry
  persisted for the cycle is `REJECTED`, so a cycle re-entered fresh keeps
  closing normally. A cycle with no persisted entry is left alone, and a failed
  lookup is handed back to JetStream rather than read as "the entry is fine".

- **`SIGNAL_MAX_AGE_GATES_WEBHOOK`** (default `false`) says whether the
  freshness limit also covers alerts delivered through `POST /secret/webhook`.
  The limit was written for producers that stamp the moment a decision was made
  and publish it immediately, so it covers direct publishes onto
  `SIGNALS.<strategy>` always; a TradingView template that interpolates the
  bar's *open* time would otherwise have had every entry on an M5 chart refused
  the day this shipped. Turn it on once the templates are known to send the time
  the alert fires (`{{timenow}}`). The broker tells the two apart by stamping
  `"source": "WEBHOOK"` on the envelopes it writes itself — beside `payload`,
  never inside it, so the payload schema stays one for every producer and no
  alert's identity changes. An envelope without the key is read as a direct
  publish, the stricter of the two.

- The `examples/webhook/` timestamps are now ISO-8601 UTC, the shape QTE sends,
  and the Bruno requests stamp the send time with `{{$isoTimestamp}}` so they
  are not refused by a limit they would otherwise trip.

- **A single-target trade has its own exit, `TP`, and its own target, `tp`.**
  A producer with one take-profit had to spell it `tp2` with `tp1 = null` and
  close it with `TP2`. `SignalActionEnum` gains `TP` and the webhook's
  `position` block gains `tp`, the entry's one take-profit, sent instead of
  `tp1`/`tp2`. A position naming both shapes is relayed untouched — the broker
  routes signals and never judges a bracket — and the worker rests `tp2`. `tp` is
  forwarded on the `SIGNAL` payload, stored on `signals` and `trades`, captured
  in the broadcast event and shown on the message, the trade card and the bot's
  card in place of `TP1`/`TP2`. A `TP` closes the broadcast cycle like `TP2`,
  a worker `TRADE` event with status `TP` closes the trade, and accounts that
  all left at `TP` close the cycle as `TP` rather than `FLAT`. Samples:
  `examples/webhook/{entry.long.tp,close.tp}.json`,
  `examples/nats/{entry.long.tp,close.tp,trade.updated.tp}.json`, Bruno
  `Webhook - TP`. Migration `7a3e5c9d1b24` adds `TP` to `signalactionenum`
  and the two columns: run `make db-upgrade` before the broker restarts on this
  code, and deploy workers that know `TP` before any producer sends it.

### Changed

- **A broadcast message and its reply notices open with a headline that reads
  while scrolling.** `[⏳RUNNING]` / `[🎯TP1]` / `[🏁CLOSED]` plus a separate
  `🟩 LONG XAGUSD (M15)` line told a reader neither the direction nor how a
  trade ended without opening the message. Both now sit on one line, in a
  fixed place, and the reply notice carries the same line so a phone's
  notification names the symbol and the direction too:
  `🟩⏳ LONG XAGUSD · M15`, `🟥🎯 SHORT BTCUSD · H1 · TP1`,
  `🟩✅ LONG XAGUSD · M15 · TP2`, `🟥❌ SHORT EURUSD · M5 · SL`.
  - The first glyph is the direction (🟩 / 🟥, 📡 for a cycle with no recorded
    entry); the second is how far the trade got. The outcome never reuses the
    direction's colours, so a green square means "long", not "won".
  - A stop-out after a `TP1` fill reads `⚖️ … · TP1 → SL` instead of a bare ❌:
    part of the trade was banked. ⚖️ is its own glyph, so it is not mistaken for
    the strategy's `R_SL` (🛡️).
  - `TP` / `TP2` are drawn ✅ (was 🚀) and `SL` ❌ (was ⭕, which sat next to the
    🟥 of a short) in the Actions list, the bot's trade card and every notice.
    QTE keeps its own copy of the glyph table and still sends the old ones.
  - The three-line closed body loses its `[CLOSED]` line and its `—` placeholders
    for levels the producer never sent.
  - **A closed trade is no longer wrapped in `<pre>`.** Telegram draws that box
    as a quote with a copy button. The closed body, the closing reply notice and
    the collapsed `[CLOSED]Signal: <id>` line go out as plain text; a running
    message, a `TP1` notice and a closed message that still carries its full
    history keep the box (the worker table needs the monospace). A message
    already in a chat changes the next time the broker edits it. Outside a box
    Telegram links anything that looks like a domain, so a symbol such as
    `US30.cash` is wrapped in `<code>` there; a message with a chart sends each
    line as its own paragraph block.
  - The collapsed line itself is unchanged: the bot reads it back as an id and
    the Telegram probe pins its exact text. The owner's trade card in the bot
    keeps its own `[STATUS]` bracket.

- **The broadcast's Workers table now says *how* each account left the trade.**
  Its one `Status` column carried the worker's broker-side status
  (`OPENED` / `PARTIALLY_CLOSED` / `CLOSED` / `FLAT` / `REJECTED`), so five
  different ways of ending a position all read as the same word and a reader
  could see that an account was out but never how it got out. The table is now
  three columns: `Status` answers only whether the account is still in the
  trade — `OPENED` (the worker's `OPENED` and `TP1`, since a partial
  take-profit leaves the rest live), `CLOSED`, or `REJECTED` for a worker that
  refused the entry and therefore never held the position — and a new `Last`
  column names the action behind it: `TP1`, `TP2`, `SL`, `R_SL`, `FLAT`
  (`FLATTED`), `MANUAL` (`FORCED_CLOSED` — the worker force-closed it for an
  opposing entry, an unplaceable SL or a liquidation) and `TERMINATED`
  (`TERMINAL_CLOSED` — the broker or exchange closed it first, including a
  close by hand in the terminal). `Last` is blank for a worker that has only
  opened and for a rejection, which the `Status` column already names. Both
  columns are relabelled in `broker/domain/trade_status.py` at render time
  while `broadcast_message_workers` keeps the worker's own status raw, so rows
  written before this read the same way as the ones written after and no
  migration is involved. `trades.last_action` and the owner's trade card are
  untouched.

- **Every list in the Telegram bot is paginated to fit an iPhone 14 Pro.** The
  pickers of `/admin_flat` (strategy, market, gateway, account), `/admin_trades`,
  `/admin_rotate`, `/admin_linkaccount` and `/admin_invite_url` grew one button
  per item without limit, as did the open positions in `/status` and the
  existing ids in `/admin_newaccount`. All of them, and the lists that already
  paged, now go through one `PagedList` pattern whose page size is computed from
  what a row costs on screen; **All** stays on every `/admin_flat` page. Page
  sizes change for `/trades` (10 → 11), `/myaccounts` (10 → 23), `/switch`
  (10 → 6) and `/admin_accounts` (50 → 11).

### Fixed

- **Closed broadcasts verify the pictured action, time and price.** The
  broker checks `exit_at` and `exit_price` and requests a matching exit PNG
  over `CHART_REDRAW` when necessary. Telegram media retries continue after
  a successful caption update without repeating notices.
- **Exit charts wait for the broadcast to close.** When the engine infers
  a fill before the worker reports it, the broker keeps the entry picture
  until `CLOSED`. It also keeps both files when the engine renders them
  within the same second, so Telegram can replace the original photo.

- **A broadcast cycle now closes when the last worker holding it leaves the
  trade.** The header went `CLOSED` only on a strategy exit or an operator
  FLAT, and a strategy does not always send one — when MT5 hits the SL itself,
  QTE sends nothing — so a closed position kept reading `[⏳RUNNING]` until an
  admin FLAT swept it; 55 of 214 production cycles ended that way. When a
  TRADE report takes the last account out of a `RUNNING` / `TP1` cycle that at
  least one account took, the broker appends a closing event with
  `"source": "WORKERS"` (`TP2` / `SL` / `R_SL` when every taker left that way,
  `FLAT` otherwise, priced at the report's `closed_price`), so the header,
  the Actions box and the reply notice follow in PRIVATE and PUBLIC chats
  alike. A workers' close is the one close that can be undone: an account that
  takes the trade afterwards (a worker that reconnects and gets the signal
  replayed, a late OPENED) reopens it with a `"reopen": true` event that takes
  the header back to `RUNNING` / `TP1`, while a strategy exit or an operator
  FLAT stays final. See `docs/telegram.md`, "What closes a cycle".
- **A Telegram rate limit can no longer drop a cycle's last event.** Every
  notification and every 30-second sweep spent a delivery attempt, with no
  backoff and no regard for a 429's `retry_after`, so a burst of rate limits —
  an admin FLAT over 55 cycles produced one — used up an entry's five attempts
  in about two minutes and left its message showing the trade as live for
  good. `BroadcastNotifier` now honours `retry_after` per chat (every call to
  that chat inside the window answers `FAILED` without reaching Telegram; the
  other chats, and other owners' trade cards, carry on), the dispatcher hands
  a pass back without counting the attempt when every chat it missed was
  rate limited, failed entries back off (30 s doubling, capped at 30 min) and
  get ten attempts instead of five. A chat inside its window logs its refused
  calls at `debug` rather than one `WARNING` per call and per pass. The log
  line for an `editMessageMedia` / `editMessageCaption` exception now names
  the exception type, which a timeout's empty message used to hide.
- **A reply notice refused after its edit landed is no longer lost.** The edit
  moved the chat's `delivered_seq` forward and the entry was finished, so a
  429 between the edit and its reply left that notice unsent until the cycle's
  next event — and a close is usually its last. A notice held back by a 429
  now keeps the entry pending (a rate-limited pass spends no attempt), and a
  chat already showing the body gets only the missing reply on the next pass.
  A reply refused for any other reason still lets the entry finish, so a chat
  that never accepts replies cannot mark a delivered body `FAILED`, and waits
  for the cycle's next event rather than being retried on every pass. The
  chat row's `last_error` tells the two apart (`notice rate limited` /
  `notice refused`).
- **A failed write to the Workers table now retries the TRADE report instead
  of losing it.** `record_worker_execution` logged and swallowed every database
  error, and the TRADE consumer acked the report anyway, so one connection
  blip on a closing report left the account reading `OPENED` for the life of
  the cycle. The error now propagates as `BroadcastRecordError` and the report
  is NAK-ed for redelivery, like a failed trade persist; the signal lookup
  behind it (`get_by_id(..., raise_on_error=True)`) no longer turns a database
  error into "no such signal" either.
- **A redelivered worker report could advertise a closed position as live
  again.** `record_worker_execution` overwrote `broadcast_message_workers`
  with whatever TRADE event arrived last, with none of the forward-only
  guards its neighbours have — `merge_status` on the cycle header,
  `TradeStatusPolicy.is_downgrade` on the trade row. A report NAK-ed and
  redelivered after a later one landed (a `TP1` write that failed, retried
  once the `SL` was already stored) took the row back to
  `PARTIALLY_CLOSED` / `TP1`, so the Workers table read `OPENED` for an
  account that was out while the header above it said `CLOSED`. A rejection
  arriving after the account had taken the cycle did worse: it denied the
  account ever held the position and dropped it out of an operator FLAT's
  scope (`close_open_cycles` skips a `REJECTED` row). The row now ignores any
  report that would move it backwards, logged at `debug`; a worker whose
  *first* report is a refusal is still recorded as `REJECTED`.

- **An operator FLAT now closes the broadcast message.** `POST /admin/flat`,
  the bot's `/flat` and a trade card's Exit only published the directive to the
  workers, so the cycle's Telegram message kept reading `[⏳RUNNING]` until the
  strategy sent its own exit — which never comes for a position the operator
  closed. After publishing, the broker now appends a `FLAT` event
  (`"source": "ADMIN"`) to every `RUNNING` / `TP1` cycle in the FLAT's scope —
  for an account-scoped FLAT, the cycles that account took (not just
  `REJECTED`, matched on account id, market and gateway) and no other account
  still holds; for a trade card's Exit, only when exactly one cycle matches —
  through the
  same write path a strategy `FLAT` takes: the header goes `[🏁CLOSED]` in
  PRIVATE and PUBLIC chats, the Actions box gets a `FLAT` line and a reply
  notice is posted. Worker reports (`TERMINAL_CLOSED` and the like) close it
  too now, once no account holds the cycle — see the first entry above. No
  schema or payload change. Cycles already stuck before
  this release are not backfilled.

## [1.3.0] - 2026-12-06

### Added

- **Position charts inside the broadcast message.** QTE now publishes a
  candlestick picture of each cycle on core NATS `CHARTS.<strategy>` — the
  setup with entry, stop and targets at the entry, the whole trade at the
  close. `PositionChartConsumer` validates the envelope and writes the PNG to
  `CHART_DIR` (`<symbol>_<timeframe>_<signal_uxid>_<timestamp>.png`, git-ignored,
  a volume in Docker; nothing goes into Postgres). `BroadcastDispatcher`, the
  only writer of a broadcast message, then puts the picture into the cycle's
  message in every PRIVATE and PUBLIC chat: posted as a photo when the chart
  came first, turned from text into a photo (`editMessageMedia`) when the text
  went out first, its picture swapped for the exit chart at the close, and its
  later bodies edited with `editMessageCaption`. A caption holds 1024
  characters, so a photo's body sheds the raw dump, the worker table, the
  settings line and then the oldest actions to fit (`CHART_CAPTION_LIMIT`).
  Reply notices are unchanged. The consumer holds no publisher. New settings
  `CHART_ENABLED`, `CHART_DIR`, `CHART_REPLY_RETRY_SECONDS`,
  `CHART_MAX_IMAGE_BYTES`, `CHART_CAPTION_LIMIT`; samples in
  `examples/nats/chart_*.json`.

### Fixed

- **Three statements about the signal contract corrected in the docs.** No
  behaviour changed; what was written did not match the code. (1) The JetStream
  pipeline note said `_fanout` publishes a `FLAT` on `ADMIN`. It publishes it on
  the `{strategy}` subject like every other signal — `publish_flat` names that
  subject, and the subject table above it already said so, so the page
  contradicted itself. `ADMIN` carries the operator's own close and the
  signal-block toggles. (2) `signal_uxid` was documented as lowercase hex, and
  as required with a `422` when omitted. The validator upper-cases before it
  matches, so the stored, published and printed form is **uppercase**, and an
  omitted, `null` or blank value mints a fresh id instead of being rejected —
  only a value present and malformed is a `422`. The database tables said
  lowercase for stored columns too. (3) The accepted alphabet is now stated:
  `[0-9A-F]{16}`, a letter past `F` rejected, which matters to a producer
  publishing straight onto `SIGNALS.<strategy>` because it sees no `422`, only a
  terminated envelope.
- **One alert can no longer open two positions.** Every de-duplication guard
  on the signal path was about *transport*: `Nats-Msg-Id` covered one publish
  inside the stream's 120s duplicate window, and `delivery_key` covered one
  stored JetStream message however often it was redelivered. Neither
  recognised one alert arriving as two separate stored messages — a producer
  re-publishing to `SIGNALS.<strategy>`, a replayed request — so each minted
  its own `signal_id`, which is exactly what a worker de-duplicates on. The
  broadcast layer's own content check meanwhile kept the Telegram message
  showing a single line, so nothing about it was visible. Alerts now carry
  `signals.idempotency_key`, a SHA-256 over the payload (`token` excluded,
  keys sorted) under a unique constraint and looked up on every delivery, and
  the HTTP path sends that same digest as `Nats-Msg-Id`. Re-publishing a
  byte-identical payload is safe; changing any field makes it a new alert.
  Migration `60b00ea13191`.
- **The deferred webhook enqueue reports a spent duplicate window instead of
  dropping the alert.** Its retry loop sleeps inline and re-queues failures at
  the back of a 500-slot queue, so one envelope can wait well past the
  window — after which a first publish that had landed with a slow ack is
  stored again. The envelope is still published and the age logged at
  `warning`: `signals.idempotency_key` resolves both stored messages to one
  signal, so the copy reaches no worker, whereas dropping the envelope would
  lose an alert that may never have been stored at all.
- **A replayed signal no longer doubles a line in its Telegram message.** The
  cycle's duplicate check only compared the last recorded event, so an entry
  re-fired by the retry job *after* its own TP had been recorded was appended
  a second time, along with a notice announcing the entry after the trade had
  taken profit. Events now carry their `signal_id` and are matched against the
  whole list.
- **A trade card whose send timed out is no longer posted once per event.**
  `TradeCardService` collapsed `SendOutcome.UNKNOWN` into "failed", so the DM
  sat in the chat with nothing recorded and every subsequent TRADE event
  posted another copy. The card is now recorded with a NULL `message_id`
  (migration `f0ce07c22a2d`), which suppresses the re-post; the next status
  change replaces it, leaving at most one orphan.
- **A broadcast reply notice whose send timed out is no longer repeated.**
  `reply_message` returned a bool, so a timeout counted as a failure and the
  next dispatcher pass posted the same notice again. It now reports a
  `SendOutcome`, and an unanswered reply counts as announced.
- **The `accounts` upserts converge under concurrency.** `upsert_gateway`
  (SYSTEM subscription) and the trade path's account upsert (TRADES consumer)
  both read-then-inserted with no lock, so a worker that connected and
  reported a trade at once could make one of them fail on the unique key; and
  with both an exact-gateway row and a legacy NULL-gateway one present, an
  unordered `.first()` could pick either and write the gateway onto the wrong
  row. Both now order the exact-gateway row first and retry once on an
  integrity error.
- **`broker_settings` writes are a single upsert.** The read-then-write lost a
  concurrent writer: two admin calls on one key both read "missing" and both
  inserted, so one reported the setting as not applied. The statement sets
  `updatedAt` itself, since the column's ORM `onupdate` hook does not run for
  a conflict Postgres resolves.
- **A cycle change that fails to persist is retried instead of lost — and
  retried without publishing the signal again.** The write is the durable
  record the Telegram body is re-rendered from, but a failure was logged and
  swallowed while the fan-out marked the signal PUBLISHED, so the line was
  missing for the rest of the trade with nothing to replay it from. It now
  raises. The row records the fan-out's two halves separately, because only
  one of them can be taken back: `status=PUBLISHED` once the workers have the
  signal, `signals.broadcast_at` once the cycle write lands (migration
  `125875cbf61f`, which backfills rows already PUBLISHED). A redelivery that
  finds a published row with no `broadcast_at` retries **the cycle write
  alone** — nothing goes to a worker twice. Attempts are deliberately not
  spent either, so a database problem cannot mark FAILED a signal the workers
  already executed.
- **A `SIGNALS` envelope is no longer redelivered for ever.** One whose
  handling keeps failing the same way is terminated at `error` after 720
  deliveries — about an hour at the 5 s NAK delay, the same bound `TRADE`
  reports already had. By then the failure is not transient and the alert is
  far too stale to hand a worker.

- **A database blip no longer hands a worker an empty configuration.** The
  `WORKER_CONNECTED` handshake read the crypto settings and the strategy magic
  map through calls that turn a failed read into "not set", then cached that
  answer for 30s. A worker connecting during the blip got an empty
  `strategy_magic_map` (which it keeps until it reconnects), and a crypto
  worker was told its settings were not configured. Both reads now fail
  loudly, are never cached when they fail, and the worker gets
  `WORKER_CONNECTED_ERROR` with `reason: "broker settings unavailable"` so it
  retries. Workers of either market may now receive that error.
- **The reconnect replay no longer resends `FAILED` signals.** `retry_signals`
  replayed every recent row regardless of status, including a redelivery the
  block gate had marked `FAILED` — so a reconnecting worker could execute a
  signal the gate stopped. Only `PUBLISHED` and `QUEUED` rows are replayed now,
  and the query reads two columns instead of whole rows.
- **The webhook secret is no longer stored in `signals.raw`.** Every persisted
  payload kept its `token`, i.e. `WEBHOOK_SECRET`. New rows are written without
  it, the retry job and the replay rebuild the payload without it, and the
  migration `b7b5db860df2` strips it from existing rows (its downgrade is a
  no-op: the secret is not restored). No wire contract changes.
- **Startup and shutdown no longer wait on a throttled Telegram.** The
  start/stop notices are capped at 3s. Unbounded, the startup notice kept the
  webhook from serving and the shutdown notice could exhaust Docker's 10s stop
  grace period, SIGKILLing the broker with deferred enqueues still in memory.
  The broker service also gets `stop_grace_period: 30s`.

## [1.2.1] - 2026-11-07

### Fixed

- **Turning broadcasting off mid-trade no longer freezes a posted message
  for good.** With `SILENT_SIGNAL` set, or with both audiences' chat ids
  emptied, the dispatcher marked the cycle's pending write-log entries
  *delivered* without sending anything. For a trade no chat had seen that is
  right — the first message it ever gets renders the whole history. For a
  trade whose message was already in the channel it meant the edit that
  entry stood for was thrown away: the message kept showing the position as
  running, and only a *later* event could re-render it. A cycle silenced on
  its closing `FLAT` had no later event, so the stale body was permanent.

  Such a pass is now *parked* rather than closed: when a chat still holds a
  message older than the cycle's latest `seq`, the entry goes back to
  `PENDING` through the new `defer_logs`, which also rolls the attempt
  counter back — a deferral is not a failed delivery, so a day of silence
  cannot quietly exhaust `max_attempts`. The sweeper picks the cycle up once
  broadcasting is on again and the message catches up with the full history.
  The parked events are caught up on reply notices silently, the way an
  audience with replies switched off is: the edit is one quiet correction,
  not a burst of notices about a trade that is already over.
- **A redelivered signal no longer becomes a second position.** JetStream
  redelivers a `SIGNALS` message whose ack never arrived (a crash after the
  fan-out, a lost ack), and every redelivery inserted a fresh row with a fresh
  `signal_id` that workers could not recognise. Rows now carry the message's
  identity in a unique `signals.delivery_key` (migration `22876e598a6d`); a
  redelivery reuses its row — re-sent under the same `signal_id` if its first
  fan-out was never confirmed, dropped otherwise.
- **Two dispatches of one broadcast cycle could run at once.** The per-cycle
  lock was discarded when it read as unlocked, which is also true in the gap
  between a release and the next waiter waking up; a third dispatch then got a
  fresh lock and delivered the same cycle concurrently. The lock is now kept
  while any dispatch holds or awaits it.
- **The `signal_blocked` gate fails closed.** A failed settings read answered
  "not set" and let signals through a block; it now NAKs the envelope for a
  retry.
- **`TRADE` reports survive a broker or database outage.** They were consumed
  over core NATS and dropped if the write failed. A `TRADES` JetStream stream
  now captures the subject; reports are acked only once persisted, retried for
  up to an hour, and the broker falls back to core NATS if the stream cannot
  be used. Workers are unchanged.
- **A failing envelope is retried in place before it is NAK-ed**, so a
  transient database error cannot let a later signal of the same cycle
  overtake it; the NAK that follows waits 5 s instead of redelivering at once.
- **A fan-out whose failure cannot be recorded goes back to JetStream** instead
  of leaving a `QUEUED` row nothing revisits — the same for an unparseable
  signal, and for a redelivery that meets the block gate.
- **One bad message no longer ends a JetStream consumer.** The pull loop
  survives an exception a handler did not settle, and invalid UTF-8 or a
  non-object `TRADE` report is terminated instead of crashing it.
- **A failed stream setup closes the NATS connection** it opened, rather than
  leaving it reconnecting behind a failed startup.
- **An unparseable signal is marked `FAILED` at once** instead of spending
  every retry on an input that fails the same way each time.
- **The deferred-enqueue backlog is flushed on shutdown**, and the envelope the
  loop held while waiting out its retry interval is no longer lost on cancel.
- **The webhook token and `X-API-KEY` are compared in constant time.**
- **A rejected JetStream envelope no longer logs the webhook token.** The
  malformed-JSON, missing-payload and invalid-payload error lines printed the
  envelope — `token` included — and ERROR lines reach Telegram. They now go
  through `redact_secrets`, moved to `broker/security/redaction.py` so the
  HTTP layer and the consumer share it.
- **The docs no longer promise HMAC `X-Signature` validation**, which was never
  implemented (and cannot be sent by TradingView). `WEBHOOK_SECRET` is the
  shared payload `token`, and `.env.example` now ships a placeholder for it.
- The two unused imports `ruff check` flagged in migration `ee01d4811f96`.

- **The test suite matches what the code does again.** 51 of 701 tests were
  red on `dev`, none of them a product bug: the suite had been left behind by
  three deliberate changes. `signal_uxid` is upper-cased at ingress, so every
  fixture that keyed a cycle by lowercase hex missed it — including the 20
  broadcast-dispatcher tests, which looked their own cycle up by the wrong
  key. The broadcast body is a monospace `<pre>` layout now, so the 27
  assertions still looking for `<b>`/`<code>` markup, for a timestamp on the
  entry block and for an `Executions (n)` table could not match. A partial
  take-profit has had its own `TP1` status since that header state was added,
  so "TP1 keeps the cycle running" asserted the status it replaced.
  `action_to_emoji(SL)` was still spelled as the cross the hollow red circle
  replaced, and two tests reached for settings fields that no longer exist
  (`TelegramSettings.CHAT_ID`) or compared a compose mount against a Windows
  path separator.
- **`signal_uxid` rejects a non-hex id again.** Upper-casing the id widened
  its pattern to `[0-9A-Z]`, which accepted letters past `F` — a uxid is a
  slice of a UUID4's hex, so `9F2C4B7E18A3D60Z` is malformed and could key a
  cycle of its own. Back to `[0-9A-F]`, and the error message says "hex"
  rather than "alphanumeric".
- **A broadcast that Telegram never answered is no longer posted again.**
  `sendMessage` ran on one five-second budget for connecting *and* for the
  reply. A slow `api.telegram.org` therefore raised `ReadTimeout` on a message
  it had already accepted, and the dispatcher, told only that the send
  "failed", had no `message_id` to edit and posted the whole cycle afresh on
  every 30-second pass — forty duplicate messages on 2026-11-03.

  A send now reports a `SendOutcome`, the way an edit already reported an
  `EditOutcome`: `OK` with an id, `FAILED` when Telegram answered and refused
  (nothing was posted, so a retry is safe), and `UNKNOWN` when the request
  broke mid-flight or came back without an id. `UNKNOWN` marks the body
  delivered instead of sending it again — the message is assumed to be in the
  chat — while a genuinely newer event still gets its own message. The read
  budget is also separated from the connect budget
  (`TELEGRAM_HTTP_READ_TIMEOUT`, 20s), so a slow reply is no longer mistaken
  for a lost message.

### Changed

- **`broker/db/repository.py` is a package**, one module per aggregate, with
  the same import path. Sessions open through `repository._session`, the one
  attribute tests patch.
- **`SignalWorker` and `TradeEventConsumer` share `JetStreamPullWorker`**
  (`broker/services/jetstream_service.py`): the fetch loop, idle/backoff
  handling and ack/NAK/term live in one place.
- **The app lifespan runs on an `AsyncExitStack`**: services stop in reverse
  start order, and a service that fails to start unwinds the ones before it.
- `SignalProcessingService` takes `enqueue_timeout` / `max_attempts` as
  optional constructor arguments; the unused `process` alias and
  `attempt_number_for_notification` wrapper are gone.
- The broker names its NATS connection `algo-trading-broker`; `make status`
  identifies it by that name now that it holds no core `TRADE` subscription.
- **The README is a landing page; the reference moved to `docs/`.** The
  ~114KB README is split into `docs/architecture.md`, `configuration.md`,
  `api.md`, `nats.md`, `database.md`, `telegram.md`, `tailscale.md` and
  `development.md`, unchanged in substance, with every cross-link rewritten to
  its new page. The README keeps the overview, the quick start and an index.
- **The public broadcast carries its `Signal:` line again.** The uxid is how a
  reader refers to a cycle and how the message matches the engine's own
  notification; only the private body had it, in its "Signal info" box. The
  public body now shows it under the entry levels, and it is never printed
  twice.
- **An entry reads as a green or a red square** (`🟩` / `🟥`). The two
  chart glyphs they replaced were a pixel apart at the size Telegram draws an
  emoji, and the dots that replaced those said nothing about being an entry: a
  circle in this table is also a position flag (`FLAG_ON`/`FLAG_OFF`), a
  broker or NATS status and a stop, and the engine draws one for service
  up/down notices and backtest severity badges too. A square is only ever an
  entry. `bot/app/emojis.py`, which re-renders the broker's trade card, moves
  with the table, and the direction assertions now read the constants instead
  of pasting a glyph in.

  `quant-trading-engine` carries the same change in
  [#50](https://github.com/rockingrow/quant-trading-engine/pull/50), so one
  trade reads the same in both services' messages. The Markdown backtest
  report and the HTML dashboard keep their themed `L` / `S` column.

### Added

- **`SIGNALS_DEMO.<strategy>` — a drill subject that notifies Telegram and
  commands nothing.** A signal producer (QTE's `make demo-signal`) publishes
  the *same* webhook envelope here that it would publish to
  `SIGNALS.<strategy>`, and `DemoSignalConsumer` records it onto its broadcast
  cycle — so the card is rendered by the ordinary renderer and reads like a
  real signal — and posts one `Demo signal received` line to the operator
  channel. That is all it does. It answers "does a signal from this strategy
  still reach Telegram, rendered correctly, with the payload this producer
  builds?" without a worker opening anything.

  Three properties keep a drill away from workers, and none of them is a
  branch someone has to get right:

  - **The subject's first token differs.** It is not `SIGNALS.DEMO.*`: the
    JetStream stream `SIGNALS` captures `SIGNALS.>`, so a demo published one
    token deeper would be stored in the very buffer `SignalWorker` drains and
    fanned out like any other signal. `SIGNALS_DEMO` cannot match that filter.
  - **The consumer accepts no publisher.** It holds nothing that could reach a
    worker.
  - **A drill is never persisted into `signals`.** It must not be:
    `WORKER_CONNECTED_ACK` replays every signal persisted in the last
    `max_retry_timeout` seconds into `retry_signals`, which would hand a drill
    to the next worker that connects.

  Core NATS, backed by no stream: nothing about a drill is durable or
  redelivered, and there is no block gate, no retry and no attempt counter. As
  on `SIGNALS.<strategy>`, access to the cluster is the authentication — the
  envelope carries `token` and the consumer does not verify it, because
  `POST /secret/webhook` is the path that checks tokens. Documented in
  `examples/nats/subjects.md` with `examples/nats/signals_demo.envelope.json`;
  the startup notification now names the subject it is listening on.

- **`/subscribeall` and `/unsubscribeall` switch live trade cards on or off for
  every linked account at once.** With the opt-in per account, a user holding
  several accounts needed a `/switch` plus `/subscribe` round for each one; the
  bulk pair covers all of them in one command and replies with how many accounts
  it touched. They compose with the per-account pair: `/subscribeall`, then
  `/switch` and `/unsubscribe` on one account, leaves the others on.

  - `POST /v1/telegram/{telegram_user_id}/broadcast/subscribe-all` and
    `…/unsubscribe-all` run one `UPDATE account_bot_links SET
    trade_cards_enabled` over the caller's links. Response:
    `{"subscribed": bool, "accounts": n}`; `404` when the caller holds no link,
    `500` when the write fails. Idempotent, and no new migration.
  - The switch covers the links held **now**: an account linked later starts
    off, and the bot's reply says so.
  - Command names are lowercase because Telegram only accepts `[a-z0-9_]`.
  - New `bruno/telegram/user` requests: `Broadcast - Subscribe All` and
    `Broadcast - Unsubscribe All`.

### Changed

- **`inputs.skip_windows` accepts a string or a list of strings.** The field
  was typed `str`, so a strategy sending the input as a JSON array failed
  `WebhookPayload` validation and the whole signal was rejected
  (`Input should be a valid string [...] input_type=list`). It is now
  `list[str]`, with a `before` validator wrapping a single string into a
  one-item list; a blank string becomes `[]`, and an omitted field stays
  `None`. Nothing routes on the field — it is audit payload — so both shapes
  are kept rather than one of them costing a signal.

- **`/subscribe` and `/unsubscribe` act on the active account, not on every
  account the user holds.** The live-trade-card opt-in was one row per Telegram
  user, so a user linked to accounts A and B who subscribed got cards for both
  and could not turn B off alone. It is now per account and follows `/switch`
  like `/flat` and `/maxorders` do: `/switch` to B, `/unsubscribe`, and A keeps
  its cards.

  - The flag is `account_bot_links.trade_cards_enabled` (default `false`);
    `trade_broadcast_subscriptions` and its model are gone. `list_broadcast_targets`
    now filters on the flag instead of joining that table.
  - It lives on the link, so `/unlink` and `/admin_rotate` discard it with the
    link. Before, the per-user row survived an unlink and silently resumed cards
    for the next account the user linked.
  - `GET` / `POST /v1/telegram/{telegram_user_id}/broadcast[/subscribe|/unsubscribe]`
    resolve the caller's active account and answer `404` when nothing is linked
    (they used to work for an unlinked id). The response keeps `subscribed` and
    adds `account_id`, `market` and `gateway`, so the bot can name the account it
    really changed. Request shape and URLs are unchanged; the `bruno/` collection notes
    describe the new behaviour.
  - The bot's confirmation names the account and says the others are unchanged;
    the `/help` text and the command-menu descriptions say "active account".

  **Migration:** `486671e7d451`. `scripts/docker-entrypoint.sh` runs
  `alembic upgrade head` (under `set -e`) before the broker starts, so a
  container deploy applies it by itself and there is nothing to run by hand.
  The revision adds the column and drops `trade_broadcast_subscriptions`.

  **Rolling back is not just an image swap.** The previous image does not know
  this revision, so its entrypoint's `alembic upgrade head` fails with `Can't
  locate revision identified by '486671e7d451'` and the container never starts.
  Run `make db-downgrade` first (it recreates `trade_broadcast_subscriptions`
  empty). The code also fails soft against a schema it was not written for —
  started by hand with `make run` on an unmigrated database it finds no card
  recipients and refuses linking, because every query that loads a whole link
  row breaks — so the symptom there is quiet, not a crash.

  **Every existing subscription is cleared — nothing is backfilled.** All links
  start with cards off, so after the deploy nobody gets a trade card until they
  `/subscribe` again, once per account they want (`/switch` between them). Tell
  users before rolling this out. The downgrade recreates the old table empty:
  a per-account flag cannot be folded back into a per-user row without guessing
  which account the user meant.

- **The broadcast header has a third state: `[🎯TP1]`.** A cycle whose `TP1`
  filled read `[⏳RUNNING]`, the same as an entry that had given nothing back
  yet — the one thing the header is there to tell apart. `TP1` is now its own
  `broadcast_messages.status`, so the header walks `RUNNING` → `TP1` →
  `CLOSED`:

  - `TP1` renders `[🎯TP1]` in the cycle's message body and in the two-line
    reply notice posted under it.
  - `TP2`, `SL`, `R_SL` and `FLAT` still render `[🏁CLOSED]` — `TP2` takes the
    rest of the position off, so it closes the cycle rather than getting a
    header of its own.
  - The status only moves forward (`broker/domain/broadcast_status.py`):
    `CLOSED` stays terminal against a replayed or late `TP1`, and `TP1` is
    sticky against a scale-in entry that would otherwise take the header back
    to `RUNNING`.
  - The owner-facing trade card reads the same three words off the *trade's*
    own status: `PARTIALLY_CLOSED`, or a `TP1` last action, renders `[🎯TP1]`.
    Both renderers changed — `broker/helpers/trade_card.py` and the bot's
    mirror in `bot/app/presenters/trade_card.py`.

  **Migration:** `e5f6a7b8c9d0` — apply it **before** restarting the broker:
  a broker running ahead of the migration fails the status write with an
  invalid-enum error, and `record_event` rolls the transaction back with the
  appended event in it, so that TP1 line would never reach the message body.
  The revision adds the `TP1` label to the
  `broadcaststatusenum` Postgres type (inserted before `CLOSED`, so the enum's
  order matches the lifecycle). Existing rows are not rewritten: a cycle that
  is mid-TP1 right now keeps `RUNNING` in the column until its next action
  arrives, but its message still renders `[🎯TP1]` — the body header is folded
  from the cycle's stored events as well as read off the row, which is how the
  reply notices have always been rendered and what keeps the two from
  disagreeing.
  The downgrade moves any `TP1` row back to `RUNNING` and leaves the label in
  place, since Postgres cannot drop an enum value.

### Fixed

- **Revision `e5f6a7b8c9d0` is back in the chain.** It had been deleted after
  the change above was merged, so a production broker ran the code that writes
  `status = 'TP1'` against a `broadcaststatusenum` type that only knew
  `RUNNING` and `CLOSED`. Every TP1 signal failed `record_event` with
  `invalid input value for enum broadcaststatusenum: "TP1"` and rolled the
  transaction back with the appended event in it, so the TP1 line never
  reached the broadcast body. The fan-out to the workers was unaffected --
  the signal was already published when the write failed. **Apply
  `make db-upgrade` before the next TP1 arrives**; cycles that lost their TP1
  event this way cannot have it back, since the body is rebuilt from the
  stored events.

- **Forwarded error logs are HTML-escaped.** `TelegramLogHandler` wraps a
  record in `<pre>` and sends it with `parse_mode=HTML`, so a traceback
  carrying an exception repr (`<class 'asyncpg...'>`) was rejected with
  `can't parse entities: Unsupported start tag "class"` -- losing exactly the
  alert worth forwarding. `TelegramLogNotification` now escapes the text
  before boxing it. Every other channel is untouched: those bodies are markup
  the formatters wrote on purpose.

## [1.2.0] - 2026-10-19

### Changed

- **The broker's HTTP port is off the public internet and off the tailnet.**
  `docker-compose.yml` publishes it on `PRIVATE_BIND_ADDRESS` like the NATS and
  Postgres ports, so with Tailscale on it binds `127.0.0.1` instead of
  `0.0.0.0`. It was the one FastAPI surface reachable by the VPS' public IP
  alone, which is what the `.env` / `phpunit` / `wp-admin` scanners were
  finding; `ufw` does not cover it either, because Docker's DNAT rules are
  traversed before ufw's `INPUT` chain. Nothing in the stack needed it
  published: the bot and the `tailscale` container both reach `broker:80` over
  `trading_net`.

  `config/tailscale/serve.json.template` drops the tailnet TCP forward for port
  80, and `config/tailscale/policy.hujson` drops the matching `tcp:80` grant for
  `tag:worker`, which then described a forward that no longer exists. Funnel on
  443 is the only route to the HTTP API; its proxy target is rendered from
  `WEBHOOK_PORT` rather than hardcoded to 80, so moving the port no longer
  breaks the webhook with a 502 that looks like a broker fault.

  **Operational note:** a worker or admin device that called the broker's HTTP
  API over the tailnet loses that route. Workers talk to the broker over NATS
  (4222, unchanged); anything else has to run on the host. Re-run `make
  tailscale-serve-config` after pulling, and re-paste `policy.hujson` into the
  Tailscale admin console - Tailscale does not read it from the repository.

  **Reverted before release: restricting Funnel to the webhook path.** An
  earlier revision of this entry claimed the 443 handler served only
  `/<prefix>/secret/webhook`. It cannot: Tailscale Serve strips the mount point
  before proxying, and a mount matches its whole subtree. Mounting the webhook's
  own path made the broker receive `POST /` and answer 404 for every alert -
  observed in production, with signals lost, since TradingView never re-sends.
  The shallowest mount that leaves `/secret/webhook` intact is `/<prefix>`,
  which forwards `/v1` and `/admin` too, so exposing a single path needs a route
  the stripped remainder can hit - an application change, not a `serve.json`
  one. The handler stays at `/`; the measurements are recorded in the Makefile,
  in README and in `test_the_funnel_handler_stays_mounted_at_the_root`, which
  fails if anyone narrows it again.

- **Several signal cycles per `symbol` + `strategy` at the same time** — a
  producer may now run more than one trade on the same symbol and strategy
  concurrently. Each one carries its own `signal_uxid` and its full action trail
  from entry to exit, and the broker keys a broadcast cycle on
  `(symbol, strategy, signal_uxid)` instead of `(strategy, signal_uxid)`, so the
  concurrent trades stay separate records and separate Telegram messages — a
  `TP1` belonging to one of them can no longer land on another.

  The webhook and NATS payloads are unchanged; the only requirement on a
  producer is the one that already held — one `signal_uxid` per trade, not
  reused by a second overlapping trade.

  **Migration `d4e5f6a7b8c9`** replaces `broadcast_messages`' unique constraint
  `uq_broadcast_messages_strategy_signal_uxid` with
  `uq_broadcast_messages_symbol_strategy_signal_uxid` on
  `(symbol, strategy, signal_uxid)`. The new constraint is weaker than the old
  one, so no existing row can violate it and no data is rewritten.
  `BroadcastMessageRepository.record_worker_execution` takes a `symbol` argument
  accordingly (the worker path reads it off the signal's row).

- **Containers run the venv interpreter directly, and every service has a
  memory ceiling.** The broker and bot images dropped the `uv run` wrapper
  from `CMD` in favour of `/app/.venv/bin` on `PATH`. `uv run` does not
  exec, so it stayed alive as the container's main process: ~30 MB per
  service, and one more hop between `docker stop`'s SIGTERM and FastAPI's
  shutdown handler. `scripts/docker-entrypoint.sh` runs `alembic upgrade
  head` through the same venv, and `make status` and the `db-*` targets
  exec `python`/`alembic` in the container instead of `uv run`. uv stays in
  the image as the build-time installer; nothing invokes it at runtime
  (`alembic` is a production dependency, so it ships in the image).

  `docker-compose.yml` gives postgres, nats, broker, bot and tailscale a
  `mem_limit` totalling ~2.3 GB. On a host without swap and without caps,
  the kernel OOM killer chooses by score and can take Postgres instead of
  the container that leaked; a cap keeps the kill on the offender, which
  `restart: always` then brings back. No image rebuild changes behaviour —
  `make dev` or `make start` picks both up.

### Added

- **`max_open_orders` — the open-position cap now comes from the broker, and a
  bot user can set their own.** Two scopes feed one value: the account's own,
  in the `accounts.settings` JSONB blob, over a broker-wide default in the new
  `max_open_orders` `BrokerSetting` (unset or unreadable = `5`). The broker
  resolves the two before it answers a handshake, so the `settings` block of
  every `WORKER_CONNECTED_ACK` carries a concrete number and a worker never has
  to know the global default exists. `0` is a value, not an absence: it
  disables the cap, and only an absent (or `null`) account key means "inherit".

  Both scopes are editable at runtime by whoever owns them. An account's owner
  uses the bot's new `/maxorders` (`GET`/`POST
  /v1/telegram/{id}/settings/max-open-orders`), which reports the effective
  value plus a `source` of `account` or `global` so the bot can tell "3 because
  I chose it" from "5 because nobody has"; sending `-` clears the override. An
  admin changes the default with `/admin_max_orders` (`GET`/`POST
  /admin/settings/max-open-orders`), which leaves every account that set its
  own cap alone.

  A change does not wait for a reconnect. Both endpoints publish the account's
  *resolved* block on the new SYSTEM `WORKER_SETTINGS_UPDATE` action — the same
  block, values and worker-side code path as the ACK's, so the live push and the
  next handshake cannot disagree. The admin endpoint sends one message per
  account, each carrying the value *that* account resolves to. Best-effort on
  the terms the crypto push already set: the stored value is the contract, an
  account with no `gateway` recorded yet has no worker id to address, and a
  publish failure is logged rather than failing the command — it is persisted
  before it is published, like `/prevent`, so a DB failure is what fails the
  call.

  Resolution lives in one place, `broker/services/account_settings_service.py`,
  which both the handshake and the live push go through. Neither the
  per-account row nor the broker-wide default is cached: the ACK is the
  *durable* path, so a cached read served inside a TTL would not cost an admin
  "up to the TTL" — it would hand a reconnecting worker the old cap and leave
  it there until that worker reconnected again, silently undoing the change for
  that one worker.

  `accounts.settings` is parsed **one field at a time**, mirroring the
  per-field salvage the worker already does on the same block. Parsing it as a
  unit meant a single hand-edited value took the whole blob down to its
  defaults — so a `max_open_orders` of `"garbage"` turned a *blocked* account
  into an unblocked one, on the ACK and on the live push, resuming trading on
  an account an operator had stopped. Each field now falls back to its own
  default and the rest survive.

  **⚠️ Rollout step — do this BEFORE deploying.** `max_open_orders` is unset on
  an existing broker, so it resolves to the default of `5`, while the worker
  release below stops reading the `MAX_OPEN_ORDERS` line in its `.env`. Those
  two together change how a running fleet trades: a host bootstrapped with
  `make init` carries `MAX_OPEN_ORDERS=0` from the old `.env.example`, i.e.
  **uncapped**, so after the upgrade it would silently start rejecting entries
  beyond the 5th. Seed the setting with the value the fleet is on today first,
  and the upgrade is a no-op:

  ```bash
  # 0 if your workers run uncapped today (the old .env.example default)
  curl -X POST "$BROKER_URL/admin/settings/max-open-orders" \
    -H "X-API-KEY: $BROKER_API_KEY" -H 'Content-Type: application/json' \
    -d '{"max_open_orders": 0}'
  ```

  Or from the bot: `/admin_max_orders`. Then tighten it deliberately, per
  account with `/maxorders` or fleet-wide with `/admin_max_orders`. Check what
  each host is on with `grep MAX_OPEN_ORDERS .env` before you pick the value.

  **Worker side (`algo-trading-worker`):** the matching release drops
  `MAX_OPEN_ORDERS` from `.env` entirely and enforces what the broker sends,
  falling back to its own default of `5` only when the broker sends nothing.
  No migration — `accounts.settings` is a blob and `broker_settings` is a
  key/value table. New examples `examples/nats/system.worker_settings_update.json`
  and the updated `system.worker_connected_ack*.json`; Bruno requests under
  `bruno/admin/Settings/` and `bruno/telegram/user/`.

- **`make status` — every link the broker depends on, on one screen.** Prints
  the stack's containers (and the tailnet peers when `TAILSCALE_ENABLED` is
  on), then runs the new `python -m broker.status` inside the broker
  container: PostgreSQL, NATS, the `SIGNALS` stream and whether `SignalWorker`
  is pulling from it, the API's `/v1/health`, and who is connected to NATS —
  the engine (QTE's `qte-broker-sink` connection) and the workers (the client
  subscribed to each private `ADMIN.<market>.<gateway>.<account_id>` subject),
  set against the `accounts` table so a missing worker is listed as offline.
  The engine and the workers are read off the server's `/connz` monitoring
  endpoint; nothing is sent to them and nothing is written. The exit code is
  non-zero only when one of the stack's own services is down. New setting
  `NATS_MONITOR_PORT` (default `8222`, already in `.env.example` as the host
  side of the mapping); `docker-compose.yml` pins it to `8222` inside the
  broker container, as it does `NATS_PORT`. The image has to be rebuilt once
  (`make start`) before the command exists in the container.

- **Tailscale Serve config is rendered from `.env`, and can publish the
  webhook over HTTPS.** `config/tailscale/serve.json` is no longer tracked:
  `make dev`/`make start` (and `make tailscale-serve-config` on its own)
  render it from the new `config/tailscale/serve.json.template`, substituting
  this deployment's tailnet FQDN. Serve addresses its HTTPS handler by full
  DNS name and `tailscaled` expands no environment variables inside
  `TS_SERVE_CONFIG`, so the name could not stay committed without baking one
  deployment into the repository. New setting `TAILSCALE_DNS_NAME` (the
  tailnet domain, admin console → DNS); with `TAILSCALE_HOSTNAME` it forms
  that FQDN, and `make tailscale-serve-config` fails fast when
  `TAILSCALE_ENABLED` is true and either is missing. The Makefile now reads
  `.env` through one `env-value` helper that strips comments, quotes and CRLF
  the way docker compose does.

  The template adds two entries the old file did not have: an HTTPS handler on
  443 proxying `/` to `broker:80`, and `AllowFunnel` for it. **That handler is
  public** — Funnel terminates TLS at Tailscale and forwards from the
  internet, so TradingView can POST to
  `https://<hostname>.<dns-name>/secret/webhook` without the host publishing
  `WEBHOOK_PORT`, and the webhook token/HMAC plus `X-API-KEY` are the only
  guard in front of it. Funnel must be enabled for the tailnet and the node
  must carry the `funnel` attribute; remove the `Web`/`AllowFunnel` blocks
  from the template to keep the node tailnet-only.

- **Optional Tailscale-secured NATS and Postgres, as a container** — one `.env`
  switch, `TAILSCALE_ENABLED` (default **`false`**). Turned on, `make dev`/
  `make start` also start a `tailscale` container (`tailscale/tailscale`,
  profile `tailscale`) that joins the tailnet as `TAILSCALE_HOSTNAME` and, via
  Tailscale Serve (`config/tailscale/serve.json`), forwards its tailnet ports
  4222 (NATS), 8222 (NATS monitoring) and 5432 (Postgres) to the stack; the
  NATS and Postgres host ports are then published on `127.0.0.1` only, so the
  tailnet is the only way in from another machine. Other services connect to
  `nats://<TAILSCALE_HOSTNAME>:4222`. Nothing is installed on the host and no
  tailnet IP is copied into `.env`: the only other variables are
  `TAILSCALE_AUTHKEY` (first login only — the node identity is kept in the new
  `tailscale_state` volume) and `TAILSCALE_HOSTNAME`. Turned off, the container
  is never pulled and every port binds `0.0.0.0` as before. The switch is read
  by the Makefile (`PRIVATE_BIND_ADDRESS`); a bare `docker compose up` ignores
  it and binds `0.0.0.0`.
  New `config/tailscale/policy.hujson` is the tailnet policy for the whole
  deployment — `tag:ingester` → `tag:engine:4222`,
  `tag:engine`/`tag:worker` → `tag:broker:4222`, admins → everything — with a
  `tests` block the admin console runs on every save. New
  `make tailscale-status`; `make stop` now also stops the `tailscale`
  container.
  Inside the stack NATS now always listens on 4222/8222: `NATS_PORT` and
  `NATS_MONITOR_PORT` only move the host side of the mapping, exactly like
  `POSTGRES_PORT` (the broker container is given `NATS_PORT=4222`). Nothing
  changes with the defaults.
  **If you ran the earlier `dev` version of this feature** (Tailscale installed
  on the host, `TAILSCALE_IP` in `.env`): `TAILSCALE_IP`, the
  `tailscale-check` container and `make check-tailscale` are gone. Remove
  `TAILSCALE_IP`, add `TAILSCALE_AUTHKEY`/`TAILSCALE_HOSTNAME`, and repoint
  remote NATS clients at the new node's name. The host's own Tailscale can
  stay (for SSH) or be removed; it is a separate node and no longer carries
  NATS.

- **`position.use_equity_sizing` on the webhook payload** — an optional boolean
  telling the worker to size the position off account **equity** (balance plus
  floating P/L) instead of the plain balance. It is accepted on the webhook
  `position` block, forwarded unchanged on the NATS `SIGNAL` payload
  (`TradingSignal`) and captured in the broadcast event. Omitting it (or
  sending `null`) keeps the previous behaviour: the worker's own default.

## [1.1.3] - 2026-08-21

### Added

- **Live trade cards** — `/subscribe` now delivers an owner a Telegram message
  the moment one of their linked accounts **opens** a trade, and that message
  **edits itself** for the rest of the trade's life: `OPENED` →
  `PARTIALLY_CLOSED` (TP1) → `CLOSED` / `FLAT` / `REJECTED`. An owner's chat
  holds one message per trade instead of a stream of them.

  While the trade is running the card carries two inline buttons:
  - 🔍 **Detail** / ⬆️ **Summary** — expands the card with strategy, account,
    market/gateway, leverage, risk, reference id and the worker's comment, and
    collapses it again.
  - 🛑 **Exit** — asks to confirm, then closes that trade (a FLAT scoped to its
    strategy + symbol) and notes on the card that the exit is in flight.

  On a terminal status the card is edited one last time and the buttons are
  dropped, since there is nothing left to act on.

  The card is posted with the *bot service's* token (`BOT_TELEGRAM_TOKEN`),
  which is what makes the buttons work at all: their taps arrive as ordinary
  callback queries on the bot's existing long poll, so there is no webhook and
  no second connection. Two new endpoints back them,
  `GET /v1/telegram/{id}/trades/{trade_id}` and
  `POST /v1/telegram/{id}/trades/{trade_id}/exit`, both authorised against
  **every** account the caller is linked to rather than the active one — a card
  outlives an account switch. `exit` answers `409` on an already-terminal trade
  so a stale card cannot close a newer position on the same symbol.

  New `trade_notifications` table (migration `b8c9d0e1f2a3`) maps
  `(trade_id, platform, chat_id)` → `message_id` plus the status that message
  currently shows. Only status *transitions* trigger an edit, so the worker
  re-emitting `TRADE` events for changes a card doesn't show (an SL nudge, a
  sync tick) costs nothing. A card already posted keeps being refreshed even
  after its owner unsubscribes — the opt-in gates *new* cards, and a frozen
  card claiming `OPENED` with a live Exit button would be worse than none.
  Telegram reporting a message as permanently unreachable (deleted, or the bot
  blocked) drops the row; transient failures keep it for the next event.

- **Broadcast reply notify toggle, per audience** — The two-line reply notice
  under a cycle's message (see "Broadcast update notices" below) can now be
  switched off independently for the private and the public audience, via two
  new broker settings (`private_broadcast_reply_notify`,
  `public_broadcast_reply_notify`; both default to **enabled**). Disabling one
  only silences its reply — the cycle's message keeps being edited in place as
  before. Editable from the admin API
  (`GET`/`POST /admin/settings/private-reply-notify` and
  `.../public-reply-notify`) and from the bot's new
  `/admin_private_reply_notify` and `/admin_public_reply_notify` commands,
  each taking `enable` or `disable` as its argument. Migration
  `0205b8abba12_add_broadcast_reply_notify_settings` seeds both rows as
  `"1"` (enabled) so they show up explicitly in `broker_settings` from the
  start.
- **Broadcast update notices: a two-line reply on every new action** — A
  cycle's message is edited in place, and Telegram notifies nobody when a
  message is rewritten: a reader who saw the trade open never learned that it
  hit TP1 or closed. Every new action of a cycle now *also* posts a short
  reply under that same message, in **both** audiences (private and public):

  ```
  [🏁CLOSED]
  🚀 TP2
  ```

  The reply carries only the cycle's status at that point and the action that
  produced it — the full body is one tap away, threaded above it. Notices are
  per event, so a dispatch that coalesces two actions posts one reply each and
  an intermediate TP1 is not back-dated to `CLOSED`. Worker executions change
  the body but announce nothing (no new action happened), and a new
  `broadcast_message_chats.notified_event_count` column (migration
  `c4e5f6a7b8d9_broadcast_chat_notified_event_count`) records what each chat
  has already been told, so a redelivery or a sweeper pass never repeats a
  notice and a failed reply is retried on the next pass. Rows written before
  the column existed are caught up silently rather than replaying a running
  trade's whole history into the channel.
- **Bot `/status`: open-positions count + table** — The command now shows an
  **Open positions** line (the number of currently running trades on the
  active account) beneath the existing account summary, and — whenever that
  count is above zero — the same monospace trade table `/trades` renders,
  filtered to just those open positions. Backed by a new broker endpoint,
  `GET /v1/telegram/{telegram_user_id}/positions`, which returns the
  account's `is_running` trades (`TradeRepository.list_open_by_account`).
  `/status` also moved up to the 2nd slot in the command menu, right below
  `/start`, so the account/positions overview is the first thing a linked
  user sees.
- **Signal-cycle broadcast: one Telegram message per trade, edited in place**
  — Every action the broker sees for one trade (LONG entry, TP1, TP2, SL, or
  FLAT close) now folds into a **single** Telegram message that is rewritten
  as the trade progresses, instead of four unrelated messages that a reader
  had to stitch together by eye. A cycle is keyed by
  ``strategy`` + ``signal_uxid`` (a strict 16-character lowercase-hex short
  uuid TradingView must send alongside the existing ``signal_id``): the
  ``signal_uxid`` is stable across the whole trade so its ``LONG`` entry and
  its ``TP2`` close land in the same message. The cycle carries a
  ``RUNNING`` / ``CLOSED`` badge that flips once a closing action arrives, an
  ``Attempt: N`` marker for any signal that reached workers on a retry, and
  the full timeline of actions in the order they happened. New
  ``broadcast_messages`` and ``broadcast_message_chats`` tables persist the
  cycle text and the per-chat message id (so the same trade can address
  several chats and keep editing each one) — see the new migration
  ``a2c3d4e5f6b7_add_broadcast_messages``.
- **CDC-driven delivery with an append-only write log** — Telegram sends never
  happen on the signal path any more. A signal (and every worker's TRADE
  event) commits its change **and** a new write-log entry
  (``broadcast_message_logs``) in the same transaction; a Postgres trigger
  fires ``pg_notify`` on the write log's ``broadcast_message_logs``
  channel; ``BroadcastDispatcher`` LISTENs for it and edits the affected
  chats. A per-cycle ``last_seq`` handed out under a row lock and a
  per-chat ``delivered_seq`` guard mean a slow edit can never overwrite a
  newer body with an older one, so a burst of signals for one trade always
  renders in order. A 30-second sweeper re-drains the log on a timer as a
  safety net — anything appended while the broker was down (``NOTIFY`` is
  fire-and-forget) is still delivered on the next tick.
- **Worker execution table on the private broadcast** — The private
  audience's copy of the cycle carries a two-column ``worker | latest
  status`` table that fills in as each worker acts on the signal. Backed by
  a new ``broadcast_message_workers`` row (one per worker per cycle, with
  the latest status the worker reported) written from the TRADE consumer
  via ``SignalBroadcastService.record_execution``. Account ids are masked
  to their last four characters (``MT5 ****5678``).
- **Two audiences, one cycle: private (operator) and public (subscribers)** —
  The **private** audience is the ``TELEGRAM_PRIVATE_BROADCAST_CHAT_IDS`` env
  var (a deployment concern) and its body carries the strategy name, the
  signal id, the worker/status table, and — when
  ``notification_include_signal_raw`` is on — the strategy's raw
  indicator/input dump. The **public** audience is a new
  ``public_broadcast_chat_ids`` broker setting, edited **at runtime** from
  ``POST /admin/settings/public-broadcast-chat-ids`` or the bot's new
  ``/admin_public_chats`` command; it gets only the bare
  price/level/timeline body — no strategy internals, no worker table. A
  chat listed in both audiences is broadcast to once. Both settings use the
  same comma-separated, topic-suffixed shape ``parse_chat_targets``
  understands, so either can address a specific topic inside a group with
  Topics enabled.
- **Bot ``/admin_public_chats`` command** — Read the current
  ``public_broadcast_chat_ids`` list, replace it, or clear it, from
  Telegram. Backed by the broker's new admin endpoint.
- **``signal_uxid`` on every wire payload** — The webhook, JetStream
  ``TradingSignal`` and FLAT publish all now carry ``signal_uxid`` alongside
  ``signal_id``. ``signal_id`` still identifies each individual signal
  (workers keep deduping on it); ``signal_uxid`` ties a whole trade
  together. Enforced as strict 16-character lowercase hex — a payload with
  any other shape is rejected with ``422``. Helper: ``broker/helpers/
  uxid_helper.py`` (``new_uxid``, ``is_valid_uxid``).
- **Bot: `/admin_flat` scope pickers (strategy · market · gateway)** —
  Running `/admin_flat` bare no longer jumps straight to the "confirm FLAT
  ALL" prompt. It now walks the admin through three sequential
  inline-keyboard pickers — strategy → market → gateway — each carrying an
  explicit **All** row so scope can stay broad at every step. Whatever
  survives is forwarded verbatim to `POST /admin/flat`, so an admin can
  e.g. FLAT one strategy across every account, or FLAT every strategy on
  a single market/gateway pair, without having to type raw command args.
  Selecting a specific market narrows the gateway picker to that market's
  gateways only (per `GATEWAYS_BY_MARKET`); with **All markets** the
  gateway picker offers the union of every configured gateway so the admin
  can still narrow one axis. Confirm shows the resolved scope inline
  (`strategy=… · market=… · gateway=…`, unset legs read as **ALL**) and
  Cancel never touches the broker. `/admin_flat <account_id>` (single-
  account confirm flow — resolves market/gateway from the live account
  list, ambiguous ids still open the disambiguation picker) is unchanged.
- **Bot: three new `/admin_flat` callbacks and their state** — `afls:{i|a}`
  (strategy), `aflm:{market|a}` (market), `aflg:{gateway|a}` (gateway),
  with `a` as the one-byte **All** sentinel to keep every scheme well
  clear of Telegram's 64-byte `callback_data` cap. Strategy picks travel
  as the index into a per-session FSM `aflat_strategies` list so raw
  strategy names (user-supplied text, up to 50 chars) never ride in
  callback data or get echoed back through Telegram; markets and gateways
  travel by name (they are enum-constrained). FSM data grows two new
  keys, `aflat_strategies` (the cached list) and `aflat_scope` (the
  running `{strategy, market, gateway}` selection); both are cleared once
  the confirm/cancel callback fires.
- **`GET /admin/strategies`** — Returns the distinct `trades.strategy`
  values the broker has ever recorded, alphabetically. Backs the bot's
  strategy picker above; an empty list simply means no trade has been
  observed yet, so the picker offers only **All**. Backed by a new
  `TradeRepository.list_distinct_strategies()` (added to the protocol in
  `broker/interfaces/db_protocol.py` and implemented in
  `SqlAlchemyTradeRepository`). Sourced from the trades table (not
  signals or accounts) so a strategy that has never traded won't appear
  in the picker — FLATting one worth nothing is worthless.
- **Bruno request for the new endpoint** — `bruno/admin/STRATEGIES.yml`
  covers `GET /admin/strategies` alongside the existing `FLAT.yml`.
- **Telegram notifications reach several chats, and land in the right group
  topic** — Every chat-id setting takes a comma-separated list — the signals
  channel `TELEGRAM_PRIVATE_BROADCAST_CHAT_IDS`, the management chat `TELEGRAM_BROKER_LOG_CHAT_IDS`
  and the error-log chat `TELEGRAM_LOG_CHAT_ID` alike, plus the per-call chat
  ids used for completed-trade owner DMs; none of them is special-cased, since
  they all resolve through one parser. So one channel can fan out to several
  groups, and an entry may address
  a single **topic** of a supergroup that has the Topics feature enabled by
  suffixing the topic id: `-1002173777783_924584`. Such an entry is split into
  the chat and its `message_thread_id` — the Bot API field for "the target
  message thread (topic) of a forum" — which is the only way a bot can post
  into a specific topic instead of *General*; both numbers are the ones in the
  topic's link (`t.me/c/2173777783/924584`). The field is sent **only** for
  topic entries, since Telegram answers `400 Bad Request: message thread not
  found` when it is passed for a chat without that thread. Only numeric chat ids may carry
  the suffix, so a username that itself contains underscores (`@my_group_2`)
  is never mistaken for one; plain ids, user ids and `@username` handles are
  unchanged. Each chat gets its own Bot API call, all issued concurrently so a
  slow group costs one `TELEGRAM_HTTP_TIMEOUT` for the batch rather than one
  each, and a chat that rejects the send (bot kicked, topic deleted) is logged
  without stopping delivery to the rest.
- **Webhook response timing in the log** — Every `/secret/webhook` response is
  logged with its elapsed milliseconds, raised to `warning` when it overruns
  `WEBHOOK_ENQUEUE_TIMEOUT`. TradingView reports a timeout with nothing on the
  server side to correlate it with; this is that record.
- **`WEBHOOK_ENQUEUE_TIMEOUT`** (default `1.0`) — Seconds the webhook may wait
  for the JetStream ack before deferring. Also
  `WEBHOOK_DEFERRED_ENQUEUE_INTERVAL` (`2.0`) and
  `WEBHOOK_DEFERRED_ENQUEUE_MAX_ATTEMPTS` (`15`) for the background retry, and
  `TELEGRAM_HTTP_TIMEOUT` (`5.0`) for the Bot API call that was previously
  hard-coded.
- **`503` on the webhook** — Returned when the enqueue failed *and* could not
  be deferred (no queue wired, or its backlog full). A refusal TradingView can
  show in its alert log is worth more than a request it can only report as too
  slow.
- **Bot: `PNL` column on `/trades` and `/atrades`** — Each row now shows the
  signed realised PnL (`account_balance − account_balance_init`), e.g.
  `+123.45`, with `—` when either balance is missing so an in-progress trade
  isn't misread as a break-even close. New `_fmt_pnl` helper in
  `app/presenters/messages.py`; the column sits between `BALANCE` and `TIME`.
- **The completed-trade DM names the event that ended the trade** — The
  subscriber's `Trade completed` notification carries the closing action in
  brackets after the status: `Status: CLOSED (TP2)`, `CLOSED (SL)`,
  `CLOSED (R_SL)`, `CLOSED (TERMINAL_CLOSED)`, `CLOSED (FORCED_CLOSED)`. Five
  different worker events all persist as `CLOSED`, and the row's `Action` line
  keeps the entry direction (`LONG`/`SHORT`), so until now the DM could not say
  whether a trade ran to target or was stopped out. The label comes from the
  `TRADE` event's own status — the row does not record it — via the new
  `TradeStatusPolicy.to_last_action`, which renames only `FLATTED` → `FLAT`. An
  admin FLAT already reads `Status: FLAT`, so it is not repeated as
  `FLAT (FLAT)`.

### Changed

- **Completed-trade broadcasts are now the end state of a live card** — the
  standalone "Trade completed" DM is gone; a closed trade is the final edit of
  the card its owner has been watching since it opened. `/subscribe` ·
  `/unsubscribe` and `trade_broadcast_subscriptions` are unchanged, and so is
  what counts as a completion, so an owner who was subscribed before still gets
  told when a trade ends — in the message they already have. An owner who
  subscribes mid-trade gets their first card on the next event; when that event
  is the close, the card simply arrives final and buttonless, matching the old
  behaviour.

  Internally `TradeBroadcastService` is replaced by `TradeCardService`, and
  `format_completed_trade_message` by `broker/helpers/trade_card.py` (body,
  keyboard and callback data in one place, mirrored bot-side by
  `bot/app/presenters/trade_card.py`). Sending reuses the existing
  `BroadcastNotifier` machinery — `TradeCardNotifier` subclasses it and only
  overrides the token, the body formatting (a card carries its own markup, so
  no `<pre>` box) and which errors count as unrecoverable, since a DM that
  can't be edited can't be re-sent either. `BroadcastNotifier` gained an
  optional `reply_markup` on send/edit, absent-not-null so the Bot API drops a
  card's keyboard when the trade ends.

  A new `trades.last_action` column (same migration) records the event that
  last moved a trade, so the card can say `Closed (SL)` — TP2, SL and R_SL all
  persist as `CLOSED` and `action` keeps the entry direction, so the row alone
  never said *how* a trade ended. It is persisted rather than passed alongside
  the event because the card is re-rendered later, by the bot on a Detail tap,
  with only the row to go on; that also puts it on `TradeResponse`, so both
  renderers show the same line.

  Like the signal path, nothing Telegram-shaped happens on the TRADE callback:
  `handle_event` only queues the trade and a single drain task does the Bot API
  work, so a throttled Telegram can't stall trade bookkeeping. `QueuedNotifier`
  couldn't serve here — a card needs the `message_id` its send returns — so the
  service owns the same bounded-queue shape one level up. One drain task means
  two events for the same trade can never be applied out of order.

- **Bot: `/admin_flat` bare-invocation semantics** — Was: immediately
  presented the "Confirm FLAT for **ALL** accounts?" prompt. Now: opens
  the strategy/market/gateway picker sequence described above. Picking
  All at every step reproduces the old flat-everything behaviour with
  three extra taps; anything else scopes the FLAT. `/admin_help` and the
  `/admin_flat` command description in the menu are updated to reflect
  the pickers.
- **Bot: `_aflat_confirm_text` renamed to `_aflat_target_confirm_text`**
  and joined by `_aflat_scope_confirm_text` / `_aflat_scope_text` — the
  single-account confirm path was the only shape the old helper needed
  to render; splitting the two makes each render exactly the fields it
  scopes on and keeps the picker's scope summary out of the account
  confirm text.
- **Bot: an unlinked user is shown `/start` and nothing else** — The command
  menu of a Telegram user with no linked account is now trimmed to `/start`;
  `/help` goes with the rest, since it is a tour of commands that all need an
  account behind them (and is refused with them until one is linked). Link
  status is re-checked on **every** update, so the menu also corrects itself
  after a change made elsewhere — an `/admin_rotate` that unlinked the user, an
  `/admin_linkaccount` that linked them — and it is re-applied the moment they
  link or `/unlink`, rather than on their next message. The full menu comes
  back exactly when an account is linked. Admins keep their `admin_` commands
  either way (those never needed a linked account) and lose only the user half
  of the menu while unlinked. A broker that can't be reached leaves the menu
  untouched: an outage is not evidence that anyone unlinked. The menu last
  applied to each chat is remembered in-process, so a linked user chatting
  away costs no extra Telegram calls, and the account resolved for the menu is
  handed to `AuthMiddleware`, so the check costs no extra broker calls either.
- **Per-account settings, stored on the account and replayed to the worker on
  connect** — New `accounts.settings` JSONB column (`NOT NULL`, default `{}`)
  holding what an owner set from the bot. It is sent to the worker in a new
  `settings` block of every `WORKER_CONNECTED_ACK`, alongside
  `strategy_magic_map`, `retry_signals` and `crypto_leverage_init`. Always
  present and always complete — an account that has never run a command gets
  the schema defaults (`{"signal_blocked": false}`) — so a worker can read
  `settings.signal_blocked` unconditionally.

  The first setting is `signal_blocked`, written by
  `POST /v1/telegram/{id}/commands/prevent` (the bot's `/prevent` and
  `/allow`). Until now that command only published a `BLOCK_SIGNAL` /
  `ALLOW_SIGNAL` ADMIN message, which reaches **only a worker that is
  connected at that moment**: a worker that restarted afterwards came back
  unblocked, with nothing to tell it its owner had stopped it. The ADMIN
  publish stays the live push; the column is the durable state the handshake
  reconciles the worker to on every connect. Enforcement remains the worker's
  responsibility — the broker records and reports the setting, it does not
  filter per account on the worker's behalf.

  The endpoint persists **before** publishing and answers `500` (publishing
  nothing) when the write fails: a command whose intent was not recorded has
  not taken effect. The response now echoes the stored blob in a `settings`
  field. The write is a server-side JSONB merge (`settings || patch`), not a
  read-modify-write, so two commands landing together cannot drop each other's
  key, and a key written by a newer broker version survives a round trip
  through an older one (unknown keys are dropped from the ACK payload, not
  from the row). The per-account read is deliberately **not** cached the way
  the broker-wide settings are — a command run between two connects has to
  reach the second one.

  JSONB rather than a column per toggle so a new command costs no migration;
  adding a setting is a field on `AccountSettings` plus its key in
  `broker/constants.py`, written from that command's endpoint. Migration
  `a7b8c9d0e1f2` adds the column, and both
  [`examples/nats/system.worker_connected_ack.json`](examples/nats/system.worker_connected_ack.json)
  and its crypto counterpart document the new block.

### Fixed

- **TradingView webhook: `request took too long and timed out`** — The webhook
  waited for JetStream's `PubAck` with nats-py's default timeout of **5s**,
  longer than TradingView waits for the entire request. One slow ack (a NATS
  reconnect, a busy file store) held the response past TradingView's patience
  and the alert was lost, since TradingView never re-sends a timed-out
  delivery. The wait is now capped at `WEBHOOK_ENQUEUE_TIMEOUT` (default
  `1.0s`, tunable): past it the envelope is handed to the new
  `DeferredEnqueuer` and the alert still gets its `202`, now with
  `status=deferred`. A publish attempted while the NATS client is disconnected
  raises immediately instead of buffering the write and waiting out a timeout
  for an ack that cannot arrive.
- **Telegram no longer delays signal delivery to the workers** — A send to a
  throttled or filtered `api.telegram.org` is accepted at the TCP level and
  then never answered, so it hangs for the full HTTP timeout before raising
  `httpx.ReadTimeout`. The JetStream `SignalWorker` processes envelopes one at
  a time, so the fan-out awaiting that send delayed the *next* signal's
  delivery by the same 5s. Signal/FLAT notifications now go through a
  `QueuedNotifier` — the fan-out queues the text and moves on, a single
  background task does the sending, in order. Completed-trade owner DMs and
  NATS lifecycle alerts are queued the same way: nats-py awaits a
  subscription's callback before pulling the next message, so a stuck DM
  stalled the trade bookkeeping behind it, and a stuck lifecycle alert slowed
  the very reconnect the webhook was waiting on.
- **An enqueue retry can no longer open a second position** — Webhook
  envelopes are published with a `Nats-Msg-Id` that stays the same across
  deferred retries, and the `SIGNALS` stream now sets a 120s
  `duplicate_window` (nats-py sends `duplicate_window: 0`, i.e. de-duplication
  off, unless it is set explicitly). A first publish whose ack was merely slow
  is therefore dropped by JetStream rather than replayed to the workers.
  `ensure_signal_stream` reconciles an existing stream with `update_stream`
  instead of only logging the config mismatch, so deployments created before
  this change pick the window up on their next start.
- **The webhook token no longer leaks into the logs** — A rejected alert is
  reported with the offending input attached, so the entire body — `token`
  included, which *is* `WEBHOOK_SECRET` — was written to the `422` log line
  and returned in the response. Secret values are now redacted in both,
  whether the body arrived parsed (a field-level error) or as raw text (a JSON
  syntax error). Anyone whose logs already carry a rejected alert should
  rotate the secret.
- **A malformed alert body now says where it broke** — TradingView parses an
  alert message itself and, when that fails, posts it as `text/plain`; FastAPI
  then hands the raw body to the model and pydantic answers `Input should be a
  valid dictionary or object to extract fields from`, which never mentions the
  syntax error that caused it. The `422` handler now re-parses such a body and
  logs (and returns, as `json_error`) the real reason with its position and a
  window around it — e.g. `Expecting property name enclosed in double quotes at
  line 1 column 230 — near: …"bar_index": 16,222}…` for a Pine
  `str.tostring` that emitted a thousands separator. Ordinary field-level
  validation errors are reported unchanged.
- **Signal-cycle broadcasts now render in the same ``<pre>`` box as every
  other Telegram notification** — `BroadcastNotifier` had started sending the
  cycle body as plain text, so the message rendered as floating text instead
  of the monospace box `TelegramNotification` wraps every other send in.
  Both the `PRIVATE` and `PUBLIC` audiences are boxed again. The public
  audience's worker/status table no longer opens its own nested `<pre>` (the
  outer box now covers it, and Telegram's HTML parser rejects a `<pre>`
  nested inside another).

## [1.1.2] - 2026-08-10

### Added

- **Strategy magic map sent to every worker on connect** — Every
  `WORKER_CONNECTED` handshake is now answered with a `strategy_magic_map`
  block, for **both** forex and crypto workers, carrying the strategy →
  magic-number map the worker needs. The map is sourced from a new
  `strategy_magic_map` `BrokerSetting` (stored as JSON text, e.g.
  `{"MT5_GOLD_M5_V1": 20260409, …}`) and filtered down to just the strategies
  the worker announced in `strategies`, so it is delivered privately on the
  request's reply inbox (or broadcast on `SYSTEM` for a fire-and-forget
  worker). It is mandatory — present even when the resulting map is empty. The
  setting read is cached for ~30s, mirroring the crypto-settings cache, to
  absorb reconnect storms. A new migration seeds the `strategy_magic_map` row,
  and
  [`examples/nats/system.worker_connected_ack.json`](examples/nats/system.worker_connected_ack.json)
  documents the payload.
- **The `WORKER_CONNECTED_ACK` payload is logged when it is published** — The
  existing per-connect log line gains a `payload=` field carrying the exact
  JSON sent to the worker, alongside the counts it already reported. Since the
  whole handshake answer now travels in that one message, this line is the
  record of precisely what a worker was told when it comes up misconfigured.
  Logged at `info` (one line per worker connect, so the volume is bounded by
  reconnects rather than by traffic) and reusing the serialized body, so it can
  never drift from the bytes actually published.
- **Edit the strategy magic map from the admin API and Telegram bot** — New
  `GET` / `POST /admin/settings/strategy-magic-map` endpoints read and replace
  the `strategy_magic_map` setting (values validated as integers; at least one
  entry required so an accidental empty submission can't wipe it). The Telegram
  bot gains an `/admin_magicmap` command that shows the current value and takes
  the new map as pasted JSON text. There is no live push to already-connected
  workers — they pick up the new map on their next `WORKER_CONNECTED` (within
  the settings cache), because the broker doesn't persist which strategies each
  connected worker holds.

### Added

- **Bot: admin can edit `crypto_allowed_symbol` and `crypto_max_leverage` from
  Telegram** — New admin commands `/admin_crypto_symbols` and
  `/admin_crypto_leverage` read the current setting, then prompt the admin for
  a new value (comma-separated symbol list for the first, a positive integer
  for the second) via a small FSM flow. Submitting POSTs the existing
  `/admin/settings/crypto-allowed-symbol` / `/admin/settings/crypto-max-leverage`
  endpoints, so the broker still normalises the input and pushes
  `SYSTEM.CRYPTO_LEVERAGE_INIT` to each crypto worker right away. To let the
  bot show the current value before editing, matching `GET` endpoints were
  added to the broker's admin router.

### Fixed

- **Webhook now returns 422 (not 500) when the body is invalid JSON** — When
  the client posts malformed JSON (e.g. `"max_notional_pct": 1,000` — the
  comma in the number breaks the parse), FastAPI raises
  `RequestValidationError` whose `errors()[i]["input"]` carries the raw body
  as `bytes`. The 422 handler used to hand that dict straight to
  `JSONResponse`, and `json.dumps` cannot serialize `bytes`, so the handler
  crashed with `TypeError: Object of type bytes is not JSON serializable`
  and Starlette fell back to **500**. `broker/app.py`'s
  `validation_exception_handler` now runs `exc.errors()` through
  `jsonable_encoder`, so the bytes are decoded to a string and the client
  actually receives the 422 explaining why the payload was rejected.

### Changed

- **BREAKING: the `WORKER_CONNECTED` handshake now answers with exactly one
  message** — A NATS reply inbox only ever accepts a single message:
  `request()` resolves its future (or, in the `old_style` form,
  auto-unsubscribes at `max_msgs=1`) on the first reply and silently **drops**
  everything after it. The handshake had grown to three replies on that one
  inbox, so a worker received only the first and lost the rest. All of it now
  travels inside the single `WORKER_CONNECTED_ACK`, which gained three blocks:
  - `strategy_magic_map` (always present, `{}` when nothing matched),
  - `retry_signals` (always present, `[]` when there is nothing to replay) —
    replaces the separate `SYSTEM.RETRY_SIGNALS` message,
  - `crypto_leverage_init` (`{symbols, default_leverage}` for a crypto worker,
    `null` otherwise) — replaces the connect-time `CRYPTO_LEVERAGE_INIT` reply.

  The `STRATEGY_MAGIC_MAP` and `RETRY_SIGNALS` actions are gone; every market
  now gets a `WORKER_CONNECTED_ACK` (crypto included). A crypto worker whose
  settings are missing or invalid still gets `WORKER_CONNECTED_ERROR`, sent
  *instead of* the ACK rather than after it, so it is never told it is
  configured when it is not. `CRYPTO_LEVERAGE_INIT` survives only as the live
  push to **already-connected** workers after an admin edits
  `crypto_allowed_symbol` / `crypto_max_leverage` — that path is unchanged.
  **Workers must be updated**: read the config from the ACK's blocks instead of
  waiting for three separate messages. See
  [`examples/nats/system.worker_connected_ack.json`](examples/nats/system.worker_connected_ack.json)
  (forex) and
  [`examples/nats/system.worker_connected_ack.crypto.json`](examples/nats/system.worker_connected_ack.crypto.json)
  for the new payload; the `system.strategy_magic_map.json` and
  `system.retry_signals.json` examples are removed.
- **`REJECTED` TRADE now covers the "worker already has an open position"
  case** — When the broker fires a `SIGNAL` but the worker is already holding
  an open position for that symbol/strategy, the worker refuses the new signal
  and emits a `TRADE` (`PositionEvent`) with `status: "REJECTED"`, the same
  status previously documented only for a hit MAX ORDER limit. No new status is
  needed: `TradeStatusPolicy` already maps `REJECTED` →
  `TradeStatusEnum.REJECTED` and `upsert_by_position_event` persists the row as
  a terminal, non-running trade carrying the worker's `reject_reason` (e.g.
  `"Open position already exists for BTCUSDT"`). The domain/schema comments,
  `examples/nats/subjects.md`, and tests are broadened to recognise this second
  reject trigger, and a new
  [`trade.created.rejected.open_position.json`](examples/nats/trade.created.rejected.open_position.json)
  example payload is added.

- **Grouped broker settings into nested `*Settings` sub-models** — The flat
  `Settings` fields are reorganised into focused sub-models
  (`settings.webhook`, `settings.broker_api`, `settings.nats`,
  `settings.postgres`, `settings.logging`, `settings.docs`, `settings.telegram`,
  `settings.notification`, `settings.signal`, `settings.jetstream`), e.g.
  `settings.WEBHOOK_HOST` → `settings.webhook.HOST`. Env var names are unchanged
  (each sub-model carries an `env_prefix`), so `.env` files and deployments need
  no changes; the `settings.broker_url` / `nats_url` / `postgres_dsn`
  convenience properties are preserved too.
- **Renamed admin actions `BLOCK_ENTRIES`/`ALLOW_ENTRIES` →
  `BLOCK_SIGNAL`/`ALLOW_SIGNAL`** — The `AdminActionEnum` members and their
  on-the-wire values (published by the bot's `/prevent` and `/allow` commands)
  are renamed for clarity. Workers matching on the old `BLOCK_ENTRIES` /
  `ALLOW_ENTRIES` strings must be updated to the new values.
- **Account-scoped ADMIN actions now use private per-account subjects** — Any
  admin action carrying an `account_id` (e.g. an account-scoped `/admin/flat`)
  is no longer fanned out on the shared `ADMIN` subject. It is published to the
  private subject `ADMIN.<market>.<gateway>.<account_id>` (e.g.
  `ADMIN.FOREX.MT5.12345678`) that only that account's worker is subscribed to,
  so the `account_id` is never exposed to any other worker — each worker stays
  fully isolated to its own account. Unscoped admin actions (no `account_id`,
  e.g. a strategy/symbol-scoped or flat-everything directive) still broadcast on
  the shared `ADMIN` subject. Workers subscribed to an account must subscribe to
  their own `ADMIN.<market>.<gateway>.<account_id>` subject to keep receiving
  account-scoped directives.

## [1.1.1] - 2026-07-21

### Added

- **Timezone in all log output** — Uvicorn access logs and application logs
  now include the local timezone suffix (e.g. `ICT`, `UTC`, `+0700`) in every
  timestamp, so operators can tell at a glance which clock the log refers to.
  Uvicorn receives a custom `log_config` from `uvicorn_log_config()`; the
  application formatter's `datefmt` is updated to match.
- **422 validation errors are now logged** — A `RequestValidationError`
  exception handler logs every 422 response at `WARNING` level with method,
  path, and Pydantic validation error details. Previously, FastAPI's default
  handler returned the 422 silently — the only trace was uvicorn's one-line
  access log with no payload context.
- **Admin command prefix + menu divider** — Bot admin commands are now prefixed
  `admin_` (`/admin_accounts`, `/admin_newaccount`, `/admin_trades`,
  `/admin_flat`, `/admin_rotate`, `/admin_settings`) so they group as a distinct
  set, separated from the user commands by a divider row (`/admin_help`, which
  also lists them). Telegram command names may only contain `[a-z0-9_]`, so the
  prefix uses an underscore and the divider is a real command rather than a
  literal `-----` token. The legacy un-prefixed names still work (handler
  aliases); only the prefixed form is advertised in the menu.
- **`/admin_linkaccount`** — Admins can bind a Telegram user to an account
  directly, without handing out an invite token. The bot resolves the account
  by its row UUID (`accounts.id`, unambiguous even when a bare `account_id` is
  reused across gateways) and calls the new
  `POST /admin/accounts/{account_uuid}/link-telegram`. Additive and idempotent.
- **`/admin_invite_url` + `/start <code>` deep links** — Admins can hand out a
  one-tap invite URL (`https://t.me/<bot>?start=<code>`) instead of a bare UUID.
  Tapping it opens the bot with the account's link token already in the `/start`
  payload, so the account links on the first tap and the end user never types a
  code. `/admin_invite_url <code>` wraps a code the admin already has; called
  bare it offers the account picker and reads the token from the account picked
  (the button carries the row UUID, so the token never enters `callback_data`).
  The payload is the token in bare hex (32 chars) just to shorten the URL;
  `/start` and the manual prompt both accept dashed or hex and normalise before
  calling the broker. Bot-only — no broker or schema change, and no new secret:
  the URL is exactly as sensitive as the token in it, and `/admin_rotate`
  revokes both together.
- **Account row UUIDs in `/admin_accounts`** — The account list now carries a
  second table with each account's internal row UUID (the id the link-account
  and broker-side calls address). It's a separate table rather than another
  column because a 36-char UUID would blow out the width of the main one.
- **Completed-trade broadcasts (`/subscribe`, `/unsubscribe`)** — Owners can opt
  in to a Telegram DM whenever one of their linked accounts closes a trade. The
  opt-in is a per-user preference stored in the new
  `trade_broadcast_subscriptions` table (migration `a1b2c3d4e5f6`), toggled via
  `POST /v1/telegram/{id}/broadcast/subscribe` · `/unsubscribe` (and read via
  `GET /v1/telegram/{id}/broadcast`). When a worker's `TRADE` event closes a
  trade, the broker DMs every subscribed owner (the intersection of
  `account_bot_links` and the subscription table) via the bot-service bot token
  (`BOT_TELEGRAM_TOKEN`, read from the shared `.env`) — the bot the user
  actually started. Best-effort: a lookup or send failure never blocks `TRADE`
  consumption.

- **Telegram bot service** (`bot/`) — A new, self-contained **aiogram v3**
  service serving two roles from one process: endusers and admins. It is a
  thin HTTP client of the broker (authenticated with `X-API-KEY`) and never
  touches PostgreSQL or NATS directly. Ships its own `pyproject` / `Dockerfile`
  / `uv.lock` and a `bot` service in `docker-compose.yml`. Run it with
  `docker compose up -d bot`; see [`bot/README.md`](bot/README.md).
- **UUID-based account linking** — Every account gets a link token (UUID) in
  `account_link_tokens`. An admin hands it to an end user, who pastes it into
  the bot's `/start` FSM flow; the bot calls `POST /v1/telegram/link`, which
  records the join row.
- **`/v1/telegram/*` endpoints** — `link`, `{id}` (active account), `{id}/accounts`,
  `{id}/active-account`, `{id}/trades`, `{id}/commands/flat`,
  `{id}/commands/prevent`, `{id}/unlink`. All behind `X-API-KEY`: the bot is the
  only caller, and the end-user identity is the `telegram_user_id` taken from a
  verified Telegram update — never from user-typed text.
- **Bot bindings decoupled from `accounts`, many-to-many both ways**
  (migration `f7a8b9c0d1e2`) — `accounts` carries no chat-platform columns at
  all. Three new tables take over, each keyed by `platform`
  (`BotPlatformTypeEnum`, currently only `TELEGRAM`) so a future Discord/Slack
  is a new enum member rather than a migration:
  - `account_bot_links` — the join table. An account may be managed by
    **several** bot users (previously impossible: a second link overwrote the
    first) and a bot user may hold several accounts. No role column yet;
    every linked user has the same rights. `platform_user_id` is `String(64)`
    rather than a bigint because not every platform uses numeric ids.
  - `account_link_tokens` — invite secrets, several per account, individually
    revocable (`revoked_at`) and optionally time-boxed (`expires_at`, NULL =
    never). `/rotate` revokes every valid token and issues a new one; it does
    **not** evict anyone already linked, since a token only grants the
    initial claim.
  - `bot_sessions` — one row per bot user pointing at their **active**
    account; every single-account command (`/status`, `/trades`, `/flat`,
    `/prevent`, `/allow`, `/unlink`) acts on whichever that is. New bot
    commands `/link` (add another account) and `/switch` (pick the active one
    from an inline keyboard labelled `market-gateway-account_id`, active one
    starred). Stored broker-side, so it survives bot restarts; a pointer left
    stale by an unlink falls back to the user's most recently active account
    and self-heals on the next read.
- **Admin role and scoped command menus** — Telegram command **scopes** give
  endusers the default menu while each id in `TELEGRAM_ADMIN_IDS` gets an
  extended one, re-initialised on every startup (and tolerating admins who have
  not messaged the bot yet). Admin commands: `/accounts`, `/newaccount`,
  `/atrades`, `/aflat`, `/rotate`, `/settings`.
- **`POST /admin/accounts`** — Manually register an account ahead of any trade
  or worker handshake, so a link token can be issued immediately. `gateway`
  must be valid for `market` (`FOREX` → `MT5`, `CRYPTO` → `BINANCE`) or
  the request is rejected with `422`; returns `409` if the
  `(market, gateway, account_id)` triple already exists.
- **`POST /admin/accounts/{account_id}/link-token/rotate`** — Issue a fresh
  link token for an account, revoking the old one.
- **`GET /admin/settings`** — Read the runtime toggles (previously POST-only),
  backing the bot's `/settings` screen.
- **`BLOCK_ENTRIES` / `ALLOW_ENTRIES` admin actions** — `AdminActionEnum` grows
  two per-account directives, published on the `ADMIN` subject by the bot's
  `/prevent` and `/allow`. Enforcement is the **worker's** responsibility —
  worker code lives outside this repo, so the broker only publishes them.
- **`trades.market` and `trades.gateway` columns** — Added via migration
  `c9d8e7f6a5b4` and denormalised from the owning `accounts` row at upsert
  time, so a trade can be attributed to the right account now that
  `account_id` alone no longer identifies one.
- **`GET /admin/settings/notification-timezone`** — Read the current
  `notification_timezone` UTC offset (defaults to `7`), backing the bot's own
  timezone conversion below.

### Changed

- **Every table listing paginates** — `/myaccounts`, `/switch` and
  `/admin_accounts` now page through Prev/Next buttons like `/trades` and
  `/admin_trades` already did, and each header states its range
  (`(9–16 / 23)`). Telegram rejects a message over 4096 characters outright,
  so an unpaginated account table didn't degrade as the list grew — it stopped
  sending. The broker returns these lists whole, so the bot slices them
  client-side (`utils.pagination.paginate`) and synthesises the same `page`
  metadata the trade endpoints return; in `/switch` the table and the account
  picker are built from one slice, so each button stays under its row.
- **Page sizes moved from `.env` to code** — `BOT_VIEW_TRADES_PER_PAGE` is
  **removed**; page sizes are now `TRADES_PER_PAGE`, `ACCOUNTS_PER_PAGE` and
  `ADMIN_ACCOUNTS_PER_PAGE` in [`bot/app/constants.py`](bot/app/constants.py).
  The right value follows from how wide each table is, which is a property of
  the code rather than of the deployment, and an over-large value (the shipped
  example was `50`) breaks the send instead of tuning it. No action needed on
  upgrade: a leftover `BOT_VIEW_TRADES_PER_PAGE` in an existing `.env` is
  ignored.
- **An admin FLAT counts as a completed trade for broadcasts** — A `FLATTED`
  event (a `POST /admin/flat`) now DMs subscribed owners just like a normal
  close. The position is over and the owner did not close it themselves, so
  they arguably need the notice more, not less. The gate is still the event's
  own status rather than the persisted row's, so the DM stays keyed to the one
  discrete close event the worker emits and a later touch of an already-closed
  row still fires nothing.
- **Completed-trade DM shows the gateway instead of the strategy** — The
  account line alone doesn't say which gateway the account is on, and
  `account_id` is no longer unique across gateways; the strategy name it
  replaces was of no use to the owner reading a close.
- **`/admin_rotate` now resets access, not just the token** — Rotating an
  account's link token additionally unlinks every Telegram user currently bound
  to the account and clears any active-session pointer at it, so the freshly
  issued token is the only way back in. Previously already-linked users kept
  their access.
- **`accounts` unique constraint: `account_id` → `(market, gateway, account_id)`** —
  Two unrelated real accounts on different gateways can coincidentally share a
  bare id (an MT5 login `100234` and a Binance account `100234`), which the old
  single-column constraint made impossible to register. `trades` gets the
  matching treatment: `(account_id, ref_id)` →
  `(market, gateway, account_id, ref_id)`.
  **Known limitation:** admin-facing lookups that take a bare `account_id` —
  `POST /admin/accounts/{account_id}/link-token/rotate` and
  `GET /v1/{account_id}/trades` — still resolve/match on that id alone and can
  be ambiguous if it is reused across gateways. Avoid deliberately reusing an
  `account_id` across gateways until those callers pass `market` /
  `gateway` too.
- **`GET /v1/accounts` / `POST /admin/accounts` response fields** — The
  Telegram columns are gone from the payload: `telegram_link_token` →
  `link_token` (joined from `account_link_tokens`), and the scalar
  `telegram_user_id` → `linked_user_ids`, a list of platform user id strings
  (an account can have more than one). `POST /admin/accounts/{id}/link-token/rotate`
  likewise returns `link_token` instead of `telegram_link_token`.
  `LinkedAccountResponse` (the `/v1/telegram/*` payload) drops
  `telegram_user_id` entirely — every account in that response is by
  definition linked to the caller, so the field could only ever echo the id
  the bot already sent.
- **`AdminSignal` requires `market` + `gateway` alongside `account_id`** —
  Account-scoped admin signals are now fully disambiguated on the wire, and
  `POST /admin/flat` returns `422` if `account_id` is given without both.
  **Workers must match all three** (`account_id` + `market` + `gateway`)
  against themselves before acting; a worker still matching on `account_id`
  alone can act on a directive meant for a different account sharing that id.
- **Bot copy is English-only, emoji via named constants** — Vietnamese strings
  replaced, and raw glyphs pulled out of source into `app/emojis.py`.
- **Bot formatters reorganised into presenters** — Message-formatting functions
  grouped into `UserMessages` / `AdminMessages` under `app/presenters`, with
  reusable cross-handler logic (`safe_edit_text`, pagination keyboard building)
  extracted to `app/utils`.
- **Account and trade lists render as tables** — `/myaccounts` and `/switch`
  show one padded row per account (active ★ / market / gateway / account)
  instead of a run-together `market-gateway-id` string; `/trades` and
  `/atrades` show one row per trade (symbol / action / status / price / qty /
  balance / time) instead of a three-line block per trade. Both go through a
  reusable `render_table` in `app/utils/table.py` (monospace `<pre>`,
  per-column alignment and width caps, escaping handled for the caller).
  Two consequences of monospace alignment:
  - The active marker is the text star `★` rather than the `:star:` emoji,
    which is double-width and would skew every column after it. The inline
    `/switch` buttons still use the emoji.
  - Trade status shows as a text abbreviation (`OPEN`, `PARTIAL`, `REJECT`)
    in place of the colour-coded circle, which had the same width problem.
  Trade timestamps drop to `MM-DD HH:MM` and the timezone moves from every
  row into the header (`· times in UTC+7`), so it is still always shown.

### Fixed

- **A FLATTED trade was persisted with a close price of `0`** — Workers report
  `closed_price=0` on a FLAT when they have no close price to give, and the
  repository only fell back to the open price when the field was `None`, so the
  `0` was written to the row and surfaced as `Close price: 0` in the owner's
  broadcast DM. No instrument ever closes at 0, so a falsy close price is now
  treated as missing and the open price is kept.
- **Broadcast DMs leaked the column scale of `Numeric` values** — `str()` on a
  `Numeric(20,8)` Decimal renders the stored scale, not the number a human
  writes: a zero came out as `0E-8` and `0.104` as `0.10400000`. Price,
  quantity and balance now normalise to plain digits (trailing zeros dropped,
  the scientific forms Decimal falls back to for zero and for large integers
  expanded back out).
- **`/trades` and `/atrades` showed a bare UTC timestamp** — The bot rendered
  each trade's `updatedAt` as raw UTC digits with no indication of the zone.
  It now reads the broker's `notification_timezone` setting (new
  `GET /admin/settings/notification-timezone`, `app/utils/timezone.py`) and
  converts to that offset, matching the timezone already applied to Telegram
  signal notifications. The bot never reads `broker_settings` directly, so a
  failed call falls back to UTC+7 — the broker's own default. See the table
  entry above for how the converted time and its zone are laid out.

## [1.1.0] - 2026-07-18

### Added

- **Webhook = enqueue-only** — `POST /secret/webhook` now only verifies the
  `token` and pushes the raw envelope onto JetStream. Every other step (block
  gate, DB persist, publish to workers, notification) moved into the
  `SignalWorker` handler. The response is `202 {"status":"queued"}` as soon
  as JetStream acknowledges the write, so TradingView's connection is not
  held open across any of the fan-out work.
- **`signals.attempts` and `signals.last_attempt` columns** — Added via
  Alembic migration `b6f7a8c9d0e1`. `attempts` starts at
  `settings.SIGNAL_MAX_ATTEMPTS` (default `3`, kept in code — not in
  `.env.example` — because it changes retry semantics rather than deployment
  topology) and is decremented on every failed fan-out; `last_attempt`
  timestamps the previous try. Repository grows `record_attempt_failure`,
  `list_retryable`, and `get_by_id`.
- **`FAILED` signal status** — `SignalStatusEnum` grows a terminal `FAILED`
  value. `record_attempt_failure` flips the row to `FAILED` (and zeroes
  `attempts`) once the counter is about to drop below `1`, so the retry job
  stops re-picking it.
- **`SignalRetryJob`** (`broker/services/signal_retry_job.py`) — Background
  task that ticks every `settings.SIGNAL_RETRY_INTERVAL_SECONDS` (default
  `15`), lists rows still `QUEUED` with `attempts > 0` and
  `last_attempt < now - interval`, and hands each to
  `SignalProcessingService.retry_signal`. The same interval is used as the
  minimum gap between attempts on the same row so a tick cannot race an
  in-flight attempt without needing a lock.
- **`Attempt: N` line on retry notifications** — `format_signal_message` and
  `format_flat_message` render an `Attempt: N` prefix only on the 2nd and
  3rd attempt on a signal (i.e. when `attempts <= 2`), so the operator sees
  a visible marker when the broker is retrying rather than firing fresh.
- **`REJECTED` trade status** — Workers now emit a `TRADE` (`PositionEvent`) with
  `status: "REJECTED"` when they refuse to place an order, e.g. when their
  **MAX ORDER** limit is reached. The order is still persisted worker-side, so
  the broker records a terminal, non-running trade instead of dropping the event
  as an unknown status. `TradeStatusPolicy` maps `REJECTED` →
  `TradeStatusEnum.REJECTED` (ranked below every other status, so it never
  overwrites an existing trade for the same `ref_id`), and `is_running` is set
  to `false`.
- **`reject_reason` on the `TRADE` (`PositionEvent`) payload** — Optional field
  carrying why the worker rejected the order (e.g. `"MAX ORDER limit reached"`).
  `upsert_by_position_event` persists it onto the `trades.reject_reason` column
  on both insert and update.

### Changed

- **Live FLAT payload now carries `signal_id`** — `NatsPublisher.publish_flat`
  and the `SignalPublisher` protocol take `signal_id` as a required keyword
  arg, and the published JSON includes a `signal_id` field. LONG/SHORT/TP/…
  already carried it via `TradingSignal`, so live FLAT was the last shape
  without one; adding it lets a worker de-duplicate a signal seen live
  against the same signal replayed inside a `SYSTEM.RETRY_SIGNALS` bundle by
  `signal_id`. Example: `examples/nats/close.flat.json`.
- **`SignalProcessingService` reshaped around three entry points** —
  `enqueue` (webhook fast path), `handle_enqueued` (JetStream first
  attempt, including persist + block gate), and `retry_signal` (retry job,
  rebuilds `WebhookPayload` from `row.raw`). All three delegate to a shared
  `_fanout` that records success (`mark_published`) or attempt failure
  (`record_attempt_failure`). `process` remains as a back-compat alias for
  `enqueue`.
- **JetStream envelope no longer carries `signal_id`** — The webhook has not
  persisted yet, so the envelope is just the raw `WebhookPayload`. The
  handler assigns the id when it writes the row.
- **Block gate moved into the handler** — Blocked signals get their Telegram
  notification and are dropped without persisting, but the HTTP path always
  returns `202` (there is nothing to reject on: the row does not exist yet).

### Fixed

- **TradingView webhook: `server closed the connection unexpectedly`** — The
  `/secret/webhook` response now carries `Connection: close`, forcing
  TradingView to open a fresh TCP connection per alert. Previously, when the
  gap between alerts on a strategy (e.g. 15-minute timeframe) exceeded
  `WEBHOOK_KEEPALIVE_TIMEOUT` (120s default), TradingView reused a socket
  that uvicorn had already closed and the delivery failed. Simply raising the
  keep-alive timeout only postponed the race; signalling close per response
  removes it. Costs one TCP handshake per alert, negligible at TradingView's
  alert cadence.

## [1.0.7] - 2026-07-15

### Added

- **NATS JetStream ingestion for webhook events** — The `POST /secret/webhook`
  handler now only verifies the token, checks the block gate, persists the
  signal row (`status=QUEUED`) and pushes a durable envelope onto the
  JetStream stream `SIGNALS` (subject `SIGNALS.<strategy>`). A new background
  `SignalWorker` (`broker/services/signal_worker.py`) is a durable pull
  consumer (`broker_signal_handler`) that fetches envelopes, runs the
  parse/publish/notify pipeline in its own task, flips the row to `PUBLISHED`,
  and acks — or NAKs on failure so JetStream redelivers. TradingView therefore
  gets its `202` as soon as the message is durably queued, closing the
  `Webhook delivery failed — server closed the connection unexpectedly`
  failure mode caused by holding the HTTP request open across the fan-out.
  Docker-compose now runs `nats-server` with `-js -sd /data/jetstream` and a
  named `nats_data` volume so the stream survives restarts.
- **`signals.status` column** — Added via Alembic migration `a5e6f7b8c9d0`.
  Enum (`QUEUED`, `PUBLISHED`) that records where each webhook signal is in
  the JetStream pipeline. Stuck `QUEUED` rows surface signals JetStream failed
  to deliver so an operator can audit them without re-reading raw broker logs.
- **`WORKER_CONNECTED.strategies` field** — `SystemWorkerConnectedSignal` now
  carries a list of strategy subjects the worker subscribes to. Drives the
  new `SYSTEM.RETRY_SIGNALS` replay so the broker only replays signals the
  worker actually consumes.
- **`SYSTEM.RETRY_SIGNALS` action** — On every `WORKER_CONNECTED` handshake (in
  addition to the existing `CRYPTO_LEVERAGE_INIT` / `WORKER_CONNECTED_ACK`
  reply), the broker sends a `RETRY_SIGNALS` back to the worker: every signal
  persisted in the last `max_retry_timeout` seconds whose strategy the worker
  announced. Payload is a list of the same objects normally published on the
  strategy subject, so the worker can replay them through the same handler.
  Delivered on the request's reply inbox when the handshake used NATS
  request/reply, otherwise broadcast on the shared `SYSTEM` subject. Introduces
  the `SystemRetrySignal` schema and `NatsPublisher.publish_system_retry_signal`
  (plus the matching `SignalPublisher` protocol entry).
- **`max_retry_timeout` broker setting** — Seeded to `"60"` via Alembic
  migration `a5e6f7b8c9d0`. Time window (in seconds) used to select signals
  for the `RETRY_SIGNALS` replay. Missing/invalid values fall back to `60`.
- **`accounts.gateway` column** — Added via Alembic migration `f4d5e6a7b8c9`.
  Stores the exchange an account trades through (e.g. `MT5` for forex, `BINANCE`
  for crypto). Nullable; populated from the `WORKER_CONNECTED` handshake and the
  `TRADE` event, and surfaced on `GET /v1/accounts`. Combined with `market`
  and `account_id` it forms the `<market>-<gateway>-<account_id>` worker id used
  to address `SYSTEM` messages.
- **`gateway` on the `TRADE` (`PositionEvent`) payload** — Workers may report the
  account's exchange; the broker upserts it onto the `accounts` row.
- **`notification_timezone` broker setting** — Seeded to `"7"` via Alembic
  migration `e3c4d5f6a7b8`. UTC offset (in hours) applied to the `Time:` line
  of Telegram notifications; defaults to UTC+7.
- **`POST /admin/settings/notification-timezone`** — Sets `notification_timezone`.
  Requires `X-API-KEY`; `utc_offset_hours` must be between `-12` and `14`.

### Changed

- **Webhook pipeline split into enqueue + JetStream handler** — What used to
  run inline on `POST /secret/webhook` (persist → parse → publish to workers →
  notify) is now two hops. The route only runs the fast half (verify + block
  check + persist `QUEUED` + JetStream publish) and returns `202` with
  `status=queued`. The `SignalWorker` runs the second half from the JetStream
  consumer callback and flips the row to `PUBLISHED`. `SignalProcessingService`
  gains `handle_enqueued` for the consumer path; the existing `process` now
  handles only the enqueue path. `SignalRepository` grows two methods —
  `mark_published` and `list_recent_by_strategies` — used by the worker and
  the `RETRY_SIGNALS` replay respectively.
- **Admin crypto settings now push live to each crypto worker** — `POST
  /admin/settings/crypto-allowed-symbol` and `POST
  /admin/settings/crypto-max-leverage` send a `SYSTEM` `CRYPTO_LEVERAGE_INIT`
  after persisting the change, addressed per crypto account by its
  `<market>-<gateway>-<account_id>` worker id (built from the `accounts` row),
  so the new symbols/leverage apply immediately instead of only on the next
  `WORKER_CONNECTED` handshake. Each message carries both settings read back
  from the DB; delivery is best-effort — an account with no `gateway`, a missing
  or invalid complementary setting, or a failed publish is skipped and logged,
  and the endpoint still returns `200`.
- **Telegram `Time:` line now shows its timezone** — Signal and FLAT
  notifications render as `Time: <time> (UTC+N)` instead of a bare
  timestamp. The signal's timestamp is normalised to UTC first (naive
  TradingView timestamps are treated as UTC; aware timestamps are converted),
  then shifted to the configured `notification_timezone` (default UTC+7)
  before formatting.
- **`WORKER_CONNECTED` now records the worker's market/gateway** — Every valid
  handshake upserts the announced `market`/`gateway` onto the worker's
  `accounts` row (inserting the row if the account is unknown), keyed by the
  bare `account_id` recovered from the `<market>-<gateway>-<account_id>` worker
  id. Best-effort: a DB failure is logged and the worker still gets its reply.

### Fixed

- **Admin crypto push no longer skipped with `gateway not set`** — `gateway` was
  only ever written from a `TRADE` event, so an account that had not traded
  since migration `f4d5e6a7b8c9` kept a NULL `gateway` and was skipped by the
  `CRYPTO_LEVERAGE_INIT` push from `POST /admin/settings/crypto-*`, even though
  its worker announced `gateway` on every `WORKER_CONNECTED`. The handshake now
  persists it, so the column is filled as soon as the worker connects.

## [1.0.6] - 2026-07-05

### Added

- **`position.tp1_percent`** — New optional float field on the webhook
  `position` block, forwarded as-is onto the NATS `SIGNAL` payload. Allows
  the strategy to specify the percentage of the position to close at TP1 at
  signal time.
- **`position.move_sl_to_be`** — New optional boolean field on the webhook
  `position` block, forwarded onto the NATS `SIGNAL` payload. Signals the
  worker to move the stop loss to break-even after TP1 is hit.
- Display on notification these fields.
- **`position.risk_percent`** read from position and show to notifcation.
   Previously, field is read from input object.
- **`SYSTEM` NATS subject** — New subject shared by broker and workers.
  Publishes `CRYPTO_LEVERAGE_INIT` (broker → worker) and consumes
  `WORKER_CONNECTED` announcements (worker → broker). Introduces
  `SystemActionEnum` and `SystemSignal` schemas, plus
  `NatsPublisher.publish_system_signal` and the matching
  `SignalPublisher.publish_system_signal` protocol entry.
- **`SystemEventConsumer`** — Subscribes to `SYSTEM`, reacts to a worker's
  `WORKER_CONNECTED` announcement (identified by `account_id` in
  `<market>-<account_id>` format), loads the two crypto BrokerSetting rows
  below, and publishes back a `CRYPTO_LEVERAGE_INIT` `SystemSignal`. The
  broker's own outgoing `CRYPTO_LEVERAGE_INIT` messages are filtered out by
  action so the loop terminates on the worker.
- **`crypto_allowed_symbol` broker setting** — Seeded to `"BTC,ETH"` via
  Alembic migration `c1a2b3d4e5f6`. Comma-separated list of crypto symbols
  advertised to workers.
- **`crypto_max_leverage` broker setting** — Seeded to `"10"` via Alembic
  migration `d2b3c4e5f6a7`. Default leverage advertised to workers.
- Startup / reconnect Telegram notifications now list every subscribed
  subject (both `TRADE` and `SYSTEM`).
- **Telegram error-log forwarding** — When `TELEGRAM_ENABLED` and
  `TELEGRAM_LOG_ERRORS_ENABLED` are both set, log records at `ERROR` level or
  above are forwarded to a Telegram chat. `TelegramLogHandler` (a
  `logging.Handler`) hands each record to the event loop and a background
  worker — started and stopped in the app lifespan — performs the async send,
  so `emit` never blocks the event loop or raises. Three safeguards keep it
  production-safe: a filter drops records emitted by the send path itself (no
  feedback loop), identical messages are suppressed within
  `TELEGRAM_LOG_DEDUP_WINDOW` seconds (no spam), and the queue is bounded,
  dropping records under an error storm rather than growing unbounded.
- **Dedicated log bot/chat** — `TELEGRAM_LOG_BOT_TOKEN` and
  `TELEGRAM_LOG_CHAT_ID` route forwarded error logs through a bot and private
  chat kept separate from the main signal bot, so an outage or ban on one never
  affects the other. Both fall back to `TELEGRAM_BOT_TOKEN` /
  `TELEGRAM_CHAT_ID` when left empty.
- `ERROR_ALERT` (🚨) emoji constant prefixing each forwarded error log.
- **`SYSTEM` handshake request/reply** — Workers may announce themselves with
  NATS request/reply; the broker now replies directly on the request's inbox
  with the handshake outcome instead of only broadcasting. Adds the
  `WORKER_CONNECTED_ACK` (non-crypto workers) and `WORKER_CONNECTED_ERROR`
  (missing/invalid settings, carrying a `reason`) actions with matching
  `SystemWorkerConnectedAck` / `SystemWorkerConnectedError` schemas, plus
  `NatsPublisher.publish_system_ack` / `publish_system_error` and their
  `SignalPublisher` protocol entries. This lets a worker that connected while
  the broker was down time out and retry (the handshake is idempotent) rather
  than silently missing its configuration, and gives every outcome explicit
  feedback. Example payloads: `examples/nats/system.worker_connected_ack.json`,
  `examples/nats/system.worker_connected_error.json`.

### Changed

- **Service module consolidation** — `nats_consumer.py` and
  `nats_system_consumer.py` are merged into a single `nats_service.py`
  (exporting `TradeEventConsumer` and `SystemEventConsumer`), and the Telegram
  error-log handler moves from `telegram_log_handler.py` into
  `notification_service.py` alongside the other Telegram channels.
- **`WORKER_CONNECTED` now requires `market` and `gateway`** — The inbound
  `SYSTEM` schema is split into `SystemCryptoLeverageInitSignal` (outbound)
  and `SystemWorkerConnectedSignal` (inbound), the latter adding required
  `market` (`MarketEnum`) and `gateway` fields alongside `account_id`.
  Messages missing any of the three are rejected by validation and logged
  instead of raising. The `account_id` format changes from
  `<market>-<account_id>` to `<market>-<gateway>-<account_id>` (e.g.
  `CRYPTO-BINANCE-7654321`) across schemas, examples, and tests.
- **`CRYPTO_LEVERAGE_INIT` gated by market** — `SystemEventConsumer` only
  publishes the leverage-init response when `market == CRYPTO`; other
  markets' `WORKER_CONNECTED` announcements are logged and otherwise
  ignored.
- `SystemEventConsumer` now peeks at the `action` field before validating,
  so its own echoed `CRYPTO_LEVERAGE_INIT` messages no longer log a
  validation error.
- **`CRYPTO_LEVERAGE_INIT` delivered to the requester when possible** —
  `NatsPublisher.publish_system_signal` takes an optional `subject`; when a
  `WORKER_CONNECTED` arrives via request/reply the response is sent to that
  worker's reply inbox instead of fanning out on the shared `SYSTEM` subject.
  Fire-and-forget announcements still broadcast on `SYSTEM` unchanged.
- **Crypto settings read atomically and cached briefly** — nats-py runs one
  task per subscription and awaits each callback to completion before
  pulling the next message, so a reconnect storm serializes
  `WORKER_CONNECTED` handshakes on `SYSTEM` rather than running them in
  parallel. `SettingRepository` gains `get_many(keys)`, implemented as a
  single `WHERE key IN (...)` query; `SystemEventConsumer._get_crypto_settings`
  uses it to fetch `crypto_allowed_symbol` and `crypto_max_leverage` in one
  round trip instead of two, and caches the result (hit or miss) for
  `CRYPTO_SETTINGS_CACHE_TTL_SECONDS` (30s) so a burst of simultaneous
  reconnects reads the DB once instead of once per worker. The single query
  also makes the read atomic — both values reflect the same snapshot even if
  an admin call lands between what used to be two separate reads.
- **Reject non-positive `crypto_max_leverage`** — `SystemEventConsumer` now
  treats a parsed `default_leverage <= 0` the same as a non-integer value:
  it skips the `CRYPTO_LEVERAGE_INIT` publish and, on request/reply, answers
  with `WORKER_CONNECTED_ERROR` instead of pushing a nonsensical leverage to
  a crypto worker.
- **Admin endpoints for the crypto settings** —
  `POST /admin/settings/crypto-allowed-symbol` (body: `{"symbols": [...]}`,
  upper-cased/trimmed/de-duplicated, rejects an empty list) and
  `POST /admin/settings/crypto-max-leverage` (body:
  `{"default_leverage": <int>}`, rejects non-positive values) let these two
  settings be changed without touching the DB directly, matching the
  `block-signal` / `silent-signal` / `include-signal-raw` pattern. Adds
  `CryptoAllowedSymbolRequest`, `CryptoMaxLeverageRequest`, and
  `SettingValueResponse` to `admin_schema.py`.

### Fixed

- **`broker_settings.value` widened to `Text`** — Was `String(255)`, too
  narrow for a growing `crypto_allowed_symbol` list. Edited directly in the
  `54892682ef32` migration that creates the table (not a new migration) since
  the column has never held more than a handful of characters in practice and
  the target database is being wiped and re-migrated from scratch; the ORM
  model is updated to match. A deployment that already ran this migration and
  needs to keep its data would need a real `ALTER COLUMN` migration instead.

## [1.0.5] - 2026-06-25

### Added

- **Position scaling signals** — The webhook `position` block now accepts an `is_scale_position` boolean and a `scaling` object (`tp`, `sl`, `quantity`) to describe a scale-in. These fields are propagated onto the NATS `SIGNAL` payload consumed by workers, but only when `is_scale_position` is `true`; otherwise they are omitted.

## [1.0.4] - 2026-06-19

### Fixed

- **Tolerant `TRADE` ingestion** — `account_leverage` is now nullable on `Trade`. Workers and gateways that omit this field no longer fail to persist a trade. The `0001` migration drops the `NOT NULL` constraint, the ORM model is updated to `nullable=True`, and the `upsert_by_position_event` guard that rejected events without `account_leverage` has been removed.

## [1.0.3] - 2026-06-17

### Changed

- **Centralized emoji constants** — All Telegram notification emoji are now defined as named constants in `broker/helpers/emoji_constants.py` via the `emoji` library, replacing hardcoded Unicode literals scattered across multiple files.

### Added

- `emoji>=2.0.0` production dependency.

## [1.0.2] - 2026-06-16

### Changed

- **`Trade` table realigned to worker PositionEvent v2** — On the `trades` table, `ticket` → `ref_id` (now `VARCHAR(255)`), `magic` → `strategy_code`, and a new `gateway_return_code` column is added. The unique constraint `uq_trades_account_ticket` becomes `uq_trades_account_ref_id`, and the `magic` index becomes a `strategy_code` index. The `0001` migration was updated in place — existing databases must be re-migrated.
- Completed the `ticket → ref_id` / `magic → strategy_code` rename across docs, consumer logs, Bruno collections, and worker examples.
- README updates.

### Added

- **PositionEvent v2 ingestion** — The broker now consumes the worker's v2 `TRADE` event shape. `source_ticket`/`ticket` → `ref_source_id`/`ref_id`, `mt5_retcode` → `gateway_return_code`, `magic` → `strategy_code`; `market` is now a typed `MarketTypeEnum`; `account_name` is optional; and signal-derived fields (`sl`, `tp1`, `tp2`, `risk_percent`, `signal_id`) are promoted to first-class fields.
- **Persist `gateway_return_code`** — The gateway return code carried on each `TRADE` event is now stored on `Trade` and exposed in the `GET /v1/{account_id}/trades` response (`TradeResponse`).

### Fixed

- **Tolerant `TRADE` ingestion** — `account_leverage`, `account_balance_init`, `account_balance`, and `risk_percent` are now nullable on `Trade`. Workers and gateways that omit these fields no longer fail to persist a trade. The `0001` migration drops the `NOT NULL` constraint on `account_leverage` to match.
- **Restored broker logging** — Running Alembic migrations in-process (`init_db` on app startup) no longer silences the broker's already-configured loggers. `fileConfig` is now called with `disable_existing_loggers=False`.
- **Repository cleanup** — Removed the `upsert_by_position_event` guard that rejected `TRADE` events without `account_leverage`, since the column is now nullable.

### Removed

- Obsolete ZMQ key-bootstrap script (`scripts/ensure_keys.py`); accounts/broker-settings migration consolidated.

## [1.0.1] - 2026-06-03

### Security

- **Secret URL prefix** — Added `BROKER_API_PREFIX` environment variable. When set, all routes are mounted under `/<prefix>/v1/...`, `/<prefix>/admin/...`, and `/<prefix>/secret/...`. An attacker who knows the server IP or domain cannot enumerate endpoints without the prefix. Leave blank to keep the default paths.

## [1.0.0] - 2026-06-03

First stable release of **Algo Trading Broker** — a high-performance, decentralized trading signal broker built with FastAPI and NATS.

### Added

- **Webhook Hub** — Receives and validates TradingView JSON alerts via `POST /secret/webhook`. Supports optional HMAC signature verification via `X-Signature` header.
- **Signal Distribution** — Fan-out signals over NATS. Each signal is published to the subject matching its `strategy` field so workers subscribe only to what they need.
- **Trade Feedback** — Workers report executed positions back to the broker via the NATS `TRADE` subject; no REST endpoint required.
- **Account Tracking** — Worker accounts are auto-upserted from every incoming `TRADE` event.
- **Persistence** — Every signal, trade, and account snapshot is logged to PostgreSQL via Alembic-managed migrations.
- API (prefix `/v1`):
  - `GET /v1/health` — Liveness probe, no auth required.
  - `GET /v1/accounts` — List all trading accounts ordered by last activity.
  - `GET /v1/{account_id}/trades` — Paginated trade list with `limit`, `offset`, `order`, and `order_by` query params. Runs list and count concurrently.
- Admin (prefix `/admin`):
  - `POST /admin/settings/block-signal` — Toggle `SIGNAL_BLOCKED`; pauses signal forwarding without restart.
  - `POST /admin/settings/silent-signal` — Toggle `SILENT_SIGNAL`; mutes Telegram notifications without disabling Telegram.
  - `POST /admin/settings/include-signal-raw` — Toggle `NOTIFICATION_INCLUDE_SIGNAL_RAW`; appends indicators/inputs blocks to signal notifications.
  - `POST /admin/flat` — Publish a FLAT directive to workers via NATS `ADMIN` subject; scope by strategy, symbol, and/or account_id.
- Optional Telegram alerts for broker lifecycle events (startup, setting changes) and published signals. Silent mode and raw signal inclusion controllable at runtime via broker settings.
- Docker Compose stack: PostgreSQL + NATS + Broker with hot-reload (`compose watch`).
- Alembic migration environment with Makefile helpers (`db-upgrade`, `db-downgrade`, `db-revision`).
- Ruff for linting and formatting.
- Bruno API client collection pre-configured for all endpoints.
- NATS signal simulator for end-to-end testing (`make simulate-nats`).

### Security

- `X-API-KEY` header authentication for all admin and API endpoints.
- In-payload `token` field for webhook ingestion.
- NATS token-based authentication shared between broker and workers.
- `DOCS_ENABLED` toggle to hide Swagger UI / ReDoc / OpenAPI schema in production (default `false`).

[Unreleased]: https://github.com/rockingrow/algo-trading-broker/compare/v1.4.0...HEAD
[1.4.0]: https://github.com/rockingrow/algo-trading-broker/compare/v1.4.0...v1.3.0
[1.3.0]: https://github.com/rockingrow/algo-trading-broker/compare/v1.3.0...v1.2.1
[1.1.2]: https://github.com/rockingrow/algo-trading-broker/compare/v1.1.1...v1.1.2
[1.1.1]: https://github.com/rockingrow/algo-trading-broker/compare/v1.1.0...v1.1.1
[1.1.0]: https://github.com/rockingrow/algo-trading-broker/compare/v1.0.7...v1.1.0
[1.0.7]: https://github.com/rockingrow/algo-trading-broker/compare/v1.0.6...v1.0.7
[1.0.6]: https://github.com/rockingrow/algo-trading-broker/compare/v1.0.5...v1.0.6
[1.0.5]: https://github.com/rockingrow/algo-trading-broker/compare/v1.0.4...v1.0.5
[1.0.4]: https://github.com/rockingrow/algo-trading-broker/compare/v1.0.3...v1.0.4
[1.0.3]: https://github.com/rockingrow/algo-trading-broker/compare/v1.0.2...v1.0.3
[1.0.2]: https://github.com/rockingrow/algo-trading-broker/compare/v1.0.1...v1.0.2
[1.0.1]: https://github.com/rockingrow/algo-trading-broker/compare/v1.0.0...v1.0.1
[1.0.0]: https://github.com/rockingrow/algo-trading-broker/releases/tag/v1.0.0
