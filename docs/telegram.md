# Telegram

Two things on this page: the interactive bot that owners and admins talk to,
and the broadcast messages the broker posts to chats as a trade cycle moves.

## Interactive bot

An interactive bot lives in [`bot/`](../bot/) (built with **aiogram v3**), serving
**two roles** from one process — endusers and admins. It is a **thin HTTP
client** of the broker — it never touches PostgreSQL or NATS directly, calling
broker endpoints with the broker `X-API-KEY`.

> 📖 **Full documentation — commands, rendering, architecture, configuration and
> local development — lives in [`bot/README.md`](../bot/README.md).** This page
> only covers what the *broker* side needs to know: the data model backing the
> bot and the endpoints it calls.

Command menus are role-aware **and** link-aware (Telegram command **scopes**): a
user with no linked account sees `/start` and nothing else — every other
command, `/help` included, needs an account behind it — and the full menu
appears the moment they link. Each id in `TELEGRAM_ADMIN_IDS` additionally gets
the admin menu (`/admin_accounts`, `/admin_newaccount`, `/admin_trades`,
`/admin_flat`, `/admin_rotate`, `/admin_settings`, `/admin_max_orders`, …),
which is not gated on linking.

### Onboarding / auth flow

1. Every account has at least one link token (UUID) in `account_link_tokens`. An
   admin reads it as `link_token` from `GET /v1/accounts` (or rotates it via
   `POST /admin/accounts/{account_id}/link-token/rotate`) and hands it to the user.
2. The user sends `/start` to the bot and pastes the token. The bot calls
   `POST /v1/telegram/link`, which records an `account_bot_links` row joining
   their Telegram id to the account.
3. Linked users can then query trades (`/trades`) and issue control commands.

### Many-to-many: accounts ↔ bot users

`account_bot_links` is a join table, so both directions are open:

- One user may link **several** accounts — typically one per market/gateway
  pair (e.g. an MT5 forex account and a Binance crypto account).
- One account may be linked by **several** users — e.g. an owner and an
  assistant. There is no role distinction yet: every linked user has the same
  rights over the account.

Linking never removes an existing link in either direction, and `/unlink` only
drops the caller's own.

### Active account

For each user, exactly one of their linked accounts is **active** at a time, and
every single-account command (`/status`, `/trades`, `/flat`, `/prevent`,
`/allow`, `/maxorders`, `/subscribe`, `/unsubscribe`, `/unlink`) acts on whichever
one that is.

- `/link` — add another account (paste a second token). The first account
  linked becomes active automatically; adding more does not change the
  active one.
- `/myaccounts` — list the linked accounts read-only, without the picker.
- `/switch` — the same list, paired with one button per account; tap one to
  activate it.

The selection lives in the broker's `bot_sessions` table, not in bot memory, so
it survives bot restarts. If it ever points at an account the user no longer
holds a link to, the broker falls back to their most recently active account and
repairs the row.

**Control commands** publish `ADMIN`-subject directives via the broker:

| Command | Admin action | Persisted on the account | Notes |
| ------- | ------------ | ------------------------ | ----- |
| `/flat` | `FLAT` | — (an action, not a state) | Close positions for the **active** account. |
| `/prevent` | `BLOCK_SIGNAL` | `settings.signal_blocked = true` | Block new signals (worker must honor it). |
| `/allow` | `ALLOW_SIGNAL` | `settings.signal_blocked = false` | Re-enable new signals. |
| `/maxorders` | — (SYSTEM `WORKER_SETTINGS_UPDATE`, not ADMIN) | `settings.max_open_orders` | Cap on concurrently open positions for the **active** account; `0` = no cap, `-` clears it and inherits the broker-wide default. |

> `BLOCK_SIGNAL` / `ALLOW_SIGNAL` are scoped by `account_id` in the `AdminSignal`
> payload. Enforcement is the **worker's** responsibility — worker code lives
> outside this repo, so the bot/broker only publish the directive.

> A command that changes state writes it to `accounts.settings` **before**
> publishing, and the endpoint answers `500` (publishing nothing) if that write
> fails — a command whose intent was not recorded has not taken effect, since
> the ADMIN publish only reaches a worker that is connected right now. The
> stored blob is replayed to the worker in the `settings` block of every
> `WORKER_CONNECTED_ACK` (see [Account settings](nats.md#account-settings)) and echoed
> back to the bot in the command response's `settings` field.

**Presentation** — list commands reply with monospace tables, and every
timestamp is rendered in the `notification_timezone` broker setting (read over
HTTP from `GET /admin/settings/notification-timezone`, since the bot has no DB
access, falling back to UTC+7). Details in
[`bot/README.md` → Rendering](../bot/README.md#rendering).

`/status` additionally shows an **Open positions** count for the active
account (backed by `GET /v1/telegram/{telegram_user_id}/positions`, which
returns the account's currently running — `is_running` — trades), and when
that count is above zero, the same trade table below it, filtered to just
those open positions.

Run it with the stack: `docker compose up -d bot`. See
[`bot/README.md`](../bot/README.md) for the full command reference, configuration
and local development.

## Broadcast update notices: the reply under an edited message

A trade's broadcast message is **edited in place** as the trade progresses, and
Telegram sends no notification for an edit: a reader who saw the entry would
never find out that it hit TP1 or closed unless they happened to scroll back.
So every new action of a cycle does two things in **both** audiences (private
and public):

1. the cycle's message is rewritten with the full body (levels, timeline,
   worker table);
2. a one-line notice is posted as a **reply** to that same message:

```
🟩✅ LONG XAGUSD · M15 · TP2
```

That is the whole notice — the same [headline](#the-headline-direction-then-outcome)
as the message, as of that point, ending with the action that produced it
(`TP1`, `TP2`, `SL`, `R_SL`, `FLAT`, …). It carries the symbol and the
direction because it is the line a phone shows as the notification. It
notifies, and being a reply it points straight back at the full body, so
nothing is duplicated.

Notes:

- The **first** message of a cycle carries no notice — the message that just
  arrived is the news.
- One notice per *action*, not per delivery: a dispatch that coalesces two
  actions posts one reply each, and the intermediate one keeps the status it
  had at the time (a TP1 announced before the close is not back-dated to a
  close).
- A worker execution updates the body (the execution table) but announces
  nothing — no new action happened.
- `broadcast_message_chats.notified_event_count` records how many actions each
  chat has been told about, so a redelivery, a sweeper pass or a retried edit
  never repeats a notice. A reply refused by a 429 keeps the write-log entry
  pending even when the edit before it landed — at no cost in attempts — and
  marks the chat row (`last_error = notice rate limited`), so the next pass
  gives that chat only the missing reply, not another edit. A reply refused
  for any other reason (a closed topic, a bot without the right to reply) is
  marked `notice refused` and holds nothing: it cannot mark a delivered body
  `FAILED`, and it is retried with the cycle's next event rather than on
  every pass. A notice whose message was meanwhile deleted is sent as a plain
  message (`allow_sending_without_reply`) rather than lost.
- Either audience can turn this reply off on its own — the
  `private_broadcast_reply_notify` / `public_broadcast_reply_notify` broker
  settings, both **enabled by default**. The cycle's message keeps being
  edited in place either way; disabling one only silences the reply notice for
  that audience. Editable via `GET`/`POST /admin/settings/private-reply-notify`
  and `.../public-reply-notify`, or the bot's `/admin_private_reply_notify` and
  `/admin_public_reply_notify [enable|disable]` commands. A notice skipped this
  way still counts as delivered (`notified_event_count` advances), so
  re-enabling later does not replay the trade's backlog into the chat.

## Closed messages collapse to one line

A trade that is over does not keep its body in the channel. When a cycle moves
to `CLOSED` — by any of the three [sources below](#what-closes-a-cycle) — two
things happen:

1. **The message is cut down to three lines**, in PRIVATE and PUBLIC chats alike
   (in the caption for legacy photo messages):

   ```
   🟩✅ LONG XAGUSD · M15 · TP2
   Entry 42.407 | SL 41.488 | TP2 44.233
   Signal: 9F2C4B7E18A3D605
   ```

   The first line is the [headline](#the-headline-direction-then-outcome): it
   names the direction and the last closing action. The levels are the entry's
   own, and only those the producer sent. This body is sent as plain text, not
   inside the `<pre>` box the running message uses — Telegram draws that box
   as a quote with a copy button, which a finished trade has no use for.
2. **It is given a deadline**: `broadcast_messages.expires_at`, the close plus
   the time to live. A job wakes every day at **00:00 in the
   `notification_timezone`** and edits the **public** message of every cycle
   past its deadline down to a single line:

   ```
   [CLOSED]Signal: 4330216F2E02A8B9
   ```

   A message is therefore collapsed at the first midnight *after* its time to
   live has passed.

**Only public messages collapse to one line.** Private copies retain the
closing summary. Both the nightly job and [manual cleanup](#collapsing-signal-messages-on-request)
exclude those copies from their counts. A linked user can read the full
public history with [`/signal`](#getting-a-collapsed-trade-back-signal-and-admin_signal).

| Setting | Default | Admin API | Bot |
| --- | --- | --- | --- |
| On / off | on | `GET`/`POST /admin/settings/closed-message-expiry` | `/admin_closed_expiry [enable\|disable]` |
| Time to live | `259200` s (3 days), from `BROADCAST_CLOSED_MESSAGE_TTL_SECONDS` | `GET`/`POST /admin/settings/closed-message-ttl` | `/admin_closed_ttl [seconds]` |

Notes:

- The default lifetime exceeds Telegram's 48-hour deletion window, so the
  broker edits the original message. If Telegram refuses the edit, the broker
  keeps the id and retries that night and on subsequent nights. Check the
  bot's permissions if the refusal persists. Only a confirmed missing message
  is marked `GONE`. It contributes zero to the number of messages edited.
- Late chart updates and retries leave a collapsed message alone, even after
  expiry is switched off. The nightly query uses `expires_at` and each chat's
  state and message id. Clearing `cleaned_at` does not schedule another pass.
  Use the **Only CLOSED** scope for old public messages without a deadline.
- New broadcasts with a [position chart](nats.md) use
  [Rich Messages](https://core.telegram.org/bots/api#sendrichmessage).
  The chart is a photo block above the trade details. When the text arrives
  first, [editMessageText](https://core.telegram.org/bots/api#editmessagetext)
  adds the blocks to the same message. Each update includes the current
  chart. Collapse replaces all blocks with the single line and preserves
  the message ID and link.
- Older broadcasts sent as Telegram photos keep their picture. Only their
  caption changes. Existing reply notices stay under either type of message.
  The dispatcher identifies legacy photos even if the local chart index is lost.
- The switch and the time to live are read when a trade closes. A trade that
  closed while the feature was off keeps its full message for good, and so does
  every trade that closed before the feature was deployed. Switching the feature
  off later pauses the collapsing of messages already waiting.
- Once the deadline has passed, nothing new is posted for the cycle: no reply
  notice, and no new message in place of one deleted by hand. A message not yet
  collapsed is still edited — down to its one line, so a close that was held
  back (silence, a rate limit) does not leave the trade showing as running. One
  already down to its line is left alone entirely.
- A trade whose entry was never recorded keeps its full message until it is
  collapsed: the three lines would have no price to show.
- When an expired cycle [reopens](#what-closes-a-cycle), the broker restores
  its body in the same message. If it closes again before delivery, the new
  closing summary replaces the old line. An admin clean remains final.
- Only messages the broker knows the id of can be edited. A message whose send
  Telegram never answered stays in the chat as it is.
- `SILENT_SIGNAL` does not stop the collapsing: it silences what is posted.

## Collapsing signal messages on request

An admin can cut the signal messages still in the broadcast chats down to that
one line, without waiting for any deadline: `/admin_clean_signals` in the bot, or
[`POST /admin/broadcast-messages/clean`](api.md#post-adminbroadcast-messagesclean).
The bot shows how many messages each scope would take, asks for confirmation,
and then shows the progress with a **Refresh** button.

| Scope | Trades whose messages are collapsed |
| --- | --- |
| Only CLOSED | Closed, whether or not they have a deadline |
| All | Those, and the ones still running (`RUNNING` or `TP1`) |

There is deliberately no "Only OPENED": a cleaned trade never updates again, so
the live ones are not offered as a group to tidy up on their own. **All** does
reach them, and says so on its confirmation screen.

Each trade's message keeps only `[CLOSED]Signal: <id>`, in the **public** chats
only — the private chats keep the whole trade. What a chat's message is now is
recorded in
[`broadcast_message_chats.telegram_state`](database.md#broadcast_message_chats-table),
and the request itself in
[`broadcast_messages.cleaned_at`](database.md#broadcast_messages-table), stamped
before the first message is edited.

- **It cannot be undone**, and it changes messages only: no position is closed.
- **A cleaned trade stays collapsed.** Nothing more is posted about it, in any
  chat: no new message, no reply notice, not on a TP, on the close or on a
  reopen. Trades that start afterwards are broadcast as usual.
- **A message that could not be edited is cut down by the trade's next event**,
  or by the next clean run, whichever comes first — and nothing is announced
  under it either way.
- **It covers what was counted.** The number on the confirmation screen is a
  snapshot, so the run is bounded to the trades that existed when it was taken;
  trades broadcast while the question sat on screen are left alone. A
  confirmation older than five minutes is not acted on at all — run the command
  again.
- **One run takes 500 trades**, the oldest first. The duration depends on the
  number of public copies. A channel holding more needs several runs. The confirmation says so
  before you tap, and the progress message says the run took only the oldest
  ones. Each run carries on from the oldest trade left.
- The broker edits about one message a second and waits out Telegram's rate
  limits, so a full channel takes a while. Each message is recorded as it goes,
  so a run the limits cut short resumes where it stopped. One run goes at a time.
  A restart ends it; running the clean again collapses the rest. The result is
  also posted to the management chat (`TELEGRAM_BROKER_LOG_CHAT_IDS`).
- As for [expiry](#closed-messages-collapse-to-one-line), the broker needs a
  message ID. Cleanup removes rich chart blocks. Legacy photos and existing
  reply notices remain.

## Getting a collapsed trade back: `/signal` and `/admin_signal`

A collapsed message leaves one thing behind, and it is a handle: the
`signal_uxid`. Two commands turn it back into the trade, and the
[`Signal: <id>`](#closed-messages-collapse-to-one-line) line is read leniently — paste the
whole `[CLOSED]Signal: 4330216F2E02A8B9` line, or just the id, in either case.

| Command | Who | What comes back |
| --- | --- | --- |
| `/signal <id>` | any linked user | The trade re-rendered from its stored events: the position block and the whole action timeline. The **public** body — no strategy, no worker table, no chat ids |
| `/admin_signal <id>` | admins in a private chat with the bot | The **private** body and a paged list of chat copies with their current state and available `t.me` links |

Long histories arrive in several messages. The admin lookup, its
`/find_signal` alias, the id prompt and page controls work only in a private
chat. Turning a page updates the list and its buttons together.

Both answer from the events in
[`broadcast_messages.events`](database.md#broadcast_messages-table), not from
the chat, so a trade whose message is down to one line comes back whole. Both
return text and leave the original broadcast untouched.

Behind them:
[`GET /v1/telegram/{telegram_user_id}/signals/{signal_uxid}`](api.md#get-v1telegramtelegram_user_idsignalssignal_uxid)
and
[`GET /admin/broadcast-messages/{signal_uxid}`](api.md#get-adminbroadcast-messagessignal_uxid).
Sent without an id, either command asks for one and takes the next message
(`/cancel` to stop).

## Asking from inside the channel: `@bot signal` and `@bot signals`

`/signal` works in a private chat with the bot, which is one step away from
where a reader actually is. The same two lookups are available **in the
broadcast chat itself**, by mentioning the bot:

| Mention | What comes back |
| --- | --- |
| `@bot signal <id>` | That trade in full — the chart QTE drew and the public body re-rendered from the stored events, so it comes back whole however long ago it closed and whatever its message in the channel has been cut down to |
| `@bot signals` | The trades this chat was sent, as a table: `#`, signal id, symbol, TF, entry with its `(TP\|TP1\|TP2\|SL)` levels, and the last action |
| `@bot signals XAUUSD` | The same, narrowed to one symbol |

Both answers **delete themselves after 15 minutes**. A lookup answers one
reader; left in place it is clutter for everybody else in the channel.

Every answer is posted as a **reply to the mention that asked for it**. A
broadcast channel is busy and the answer arrives a moment after the question, so
an unthreaded message would land somewhere below it with nothing saying which
reader it is for — and two readers asking at once would get two answers nobody
could pair up. A tap on a `🔍 <n>` button threads under the list instead, and the
list is itself a reply to the mention, so the thread chains back either way.
Deleting the question does not cost the answer: the reply is sent with
`allow_sending_without_reply`, so it degrades to a plain message rather than to
nothing.

### The "view" column is a button, not a link

Telegram renders no anchor inside a monospace block, so a clickable cell in the
table is not available at any price. The `#` column pairs each row with a
`🔍 <n>` button under it — which is better than a link would have been anyway: a
button answers in the channel, where the question was asked, while a `t.me`
deep link would have moved the reader into a private chat with the bot. Turning
a page rewrites the message the buttons are on, so paging through twenty trades
leaves one message in the channel rather than five.

### What it costs the channel in permissions: nothing

- A bot receives a message that mentions its username **even with privacy mode
  on**, so it only has to be a member.
- A bot may delete the messages **it sent itself** with no admin right at all,
  which is what makes the 15-minute cleanup free. Telegram allows that for 48
  hours after the send, far longer than this waits.
- Nothing here ever deletes a reader's message. That is the one thing that would
  need `can_delete_messages`, and it is deliberately not done.

### A channel takes no replies — its discussion group does

Nobody can post in a broadcast *channel*, so a reader's mention lands in the
channel's linked **discussion group**, which has an id of its own. That is why
`broadcast_reply_chat_ids` accepts a mapping: `-1002222222222=-1001111111111`
means "questions arrive in the group on the left, and are answered about the
channel on the right". A bare id is the simpler case — a supergroup the broker
broadcasts into directly.

One more thing to get right: the broadcast is posted by the broker's own
send-only bot (`TELEGRAM_BOT_TOKEN`), while the bot that *answers* is the bot
service (`BOT_TELEGRAM_TOKEN`) — only that one polls for updates. So the
username a reader mentions is the bot service's, and the bot service is the one
that has to be in the group. The answers themselves are posted with the
bot-service token too, which is what lets the buttons work and the bot delete
its own replies later.

### Scoping: a chat is shown what that chat was shown

Every lookup is read through the `broadcast_chat_id` the allow-list maps to, and
the repository has no unscoped form of either query. A cycle appears only when
`broadcast_message_chats` holds a row pairing it with that chat past
`NOT_SENT` — so a trade the operator channel alone received is not a
subscriber's to read back, and a `signal_uxid` copied out of one chat cannot
open a trade that went somewhere else. The body is rendered for the PUBLIC
audience with no worker rows loaded at all: no strategy name, no worker table,
no position detail.

A trade that does not exist and one this chat was never sent get the **same**
answer, deliberately. Which ids exist elsewhere is not something this tells a
reader it will not answer for.

### Anti-spam: two gates, minutes then an hour then a day

A question is cheap but not free, and the bot may only send about twenty
messages a minute into one group, so a burst from one person pushes everybody
else behind them. Two gates stop that, and neither replaces the other:

1. **In the bot, no round trip.** A sliding count per (chat, user) refuses an
   obvious flood before the broker hears about it at all. Silent — a flood is
   exactly where answering "slow down" per message is the wrong move.
2. **In the broker, durable.** Going over the allowance mutes the asker for a
   minute, then an hour, then a day, recorded in
   [`broadcast_reply_mutes`](database.md#broadcast_reply_mutes-table) so the
   last level outlives a redeploy.

The asker is told once per mute, not once per mention: repeating it would hand
whoever is spamming exactly what they want, a bot that keeps posting. Questions
asked *while* muted earn no further strike and do not extend the mute, so
hammering through one achieves nothing.

Strikes decay a day after the **last offence**, not a day after the last
question — the difference matters. Measuring from the last question meant they
never decayed for anybody who actually used the lookups, because every question
bumps that clock, so a slip in January was still worth a day's mute in December.
Waiting out a mute, on the other hand, forgives nothing: the mute lifts and the
strike stays, so the next offence escalates.

**Lifting one by hand.** `/admin_broadcast_reply_mutes` lists who is muted and
clears one with a tap, forgiving the strikes with it — an operator lifting a
mute is saying the person is fine, not that they have served enough of it. A day
is a long time to be wrong about somebody, and a reader who tripped the
allowance by pasting a list of ids cannot undo it from their side.

### Why the work is queued

The mention is not answered on the request that carried it. The bot posts it to
[`POST /v1/telegram/broadcast/queries`](api.md#post-v1telegrambroadcastqueries),
which runs the two gates and publishes on core NATS
`BROADCAST_QUERY.<broadcast_chat_id>`; one consumer drains that subject and
answers in turn.

The broker runs a single uvicorn worker and a pool of fifteen database
connections, shared by the webhook path, the JetStream consumers and the
broadcast dispatcher. Fifty questions answered at once would be fifty connection
checkouts competing with the dispatcher — so they are drained one at a time. The
queue exists to cap concurrency, not to make anything faster.

It is backed by **no stream**, on purpose. A lookup is interactive and its
answer is deleted after fifteen minutes, so a question that could not be served
while it was being asked is dropped rather than stored: a durable backlog would
keep answering a burst long after it ended, each answer landing in front of
somebody who stopped waiting. Every envelope carries its own deadline, and the
consumer sheds anything older than a minute.

Turn the whole feature on with `/admin_broadcast_reply_chats`, or
[`POST /admin/settings/broadcast-reply-chat-ids`](api.md#get--post-adminsettingsbroadcast-reply-chat-ids).
Empty — the default — means no chat may ask.

## The headline: direction, then outcome

A cycle's message opens with one line, and so does every reply notice under it:

```
🟩⏳ LONG XAGUSD · M15
🟥🎯 SHORT BTCUSD · H1 · TP1
🟩✅ LONG XAGUSD · M15 · TP2
🟥❌ SHORT EURUSD · M5 · SL
🟩⚖️ LONG US30 · M15 · TP1 → SL
```

Two glyphs lead it, in a fixed place, so a channel can be read by colour and
shape alone while scrolling. The first is the **direction** — 🟩 `LONG`, 🟥
`SHORT`, or 📡 when the cycle never recorded an entry — and it never changes
over the trade's life. The second is the **outcome**, one of three states
while the trade is live or when it closes:

| Outcome | When | Why not the next one |
| --- | --- | --- |
| `⏳` | the entry (`LONG` / `SHORT`) is live and nothing has come off it | — |
| `🎯 TP1` | `TP1` filled: part of the position is booked, the rest is still open | not a close, because the trade is still in the market |
| a close | a closing action arrived — `TP2`, `TP`, `SL`, `R_SL` or `FLAT` | `TP2` takes the rest of the position off, so it closes the cycle rather than getting a state of its own |

A close is drawn by how it ended: ✅ `TP2` / `TP`, ❌ `SL`, 🛡️ `R_SL`, 🏳️
`FLAT`. The two colours of the direction square are never reused for the
outcome, so a green square always means "long", never "won". A stop that comes
after a `TP1` fill is drawn ⚖️ and reads `TP1 → SL`: part of the trade was
banked, so a bare ❌ would read as a loss, and it is not 🛡️ either, which is
the strategy's own `R_SL`. `FLAT` stays neutral: it says nothing about the price
the trade ended at.

**A closed trade's short bodies are sent as plain text**, not inside the `<pre>`
box a running message uses — the compact body above, the reply notice that
closes the trade, and the collapsed line. Outside a box Telegram's link
detection is on, so a symbol that reads as a domain (`US30.cash`) is wrapped in
`<code>`, which it skips. A closed message that still carries its full history
(expiry switched off, or the `/signal` lookup) keeps the box, as its worker
table needs the monospace. For a message with a chart, each line is sent as its
own paragraph block, so the three lines stay three.

The owner's trade card in the bot keeps its own `[STATUS]` bracket (`[⏳RUNNING]`,
`[🎯TP1]`, `[🏁CLOSED]`) — it is a different message, and its header was not
changed.

The status only ever moves forward. `CLOSED` is terminal, so a replayed or
late `TP1` cannot advertise the position as live again; `TP1` is sticky the
same way, so a scale-in entry arriving after the partial fill does not take
the header back to running. The owner-facing trade card renders the same
three states from the *trade's* own status instead (`PARTIALLY_CLOSED`, or a
`TP1` last action, reads as `[🎯TP1]`).

The body's header is folded from the cycle's stored events as well as read off
`broadcast_messages.status`, the way the reply notices are, so a cycle recorded
before `TP1` was a status still reads `TP1` instead of contradicting the
notice posted under it.

### What closes a cycle

Three sources move a cycle to closed:

1. **A closing signal from the strategy** — TradingView or QTE sending `TP2`,
   `TP`, `SL`, `R_SL` or `FLAT` for the cycle's `signal_uxid`.
2. **An operator FLAT issued through the broker** — `POST /admin/flat`, the
   bot's `/flat` (`POST /v1/telegram/{id}/commands/flat`) or a trade card's
   Exit (`POST /v1/telegram/{id}/trades/{trade_id}/exit`). After the directive
   is published to the workers, the broker appends a `FLAT` event with
   `"source": "ADMIN"` to every cycle still `RUNNING` / `TP1` in the FLAT's
   scope, so the header flips, the Actions box gets a `FLAT` line and the
   usual reply notice goes out — in PRIVATE and PUBLIC chats alike.

| FLAT scope | Cycles closed |
| --- | --- |
| no account (admin, all workers) | every open cycle, narrowed by `strategy` / `symbol` when given |
| one account (admin with `account_id`, `/flat`) | open cycles that account took — a worker row on the same account id, market and gateway that is not `REJECTED` — and that no *other* account still holds (`OPENED` / `PARTIALLY_CLOSED`); narrowed by `strategy` / `symbol` |
| one position (a trade card's Exit) | as for one account, scoped to the trade's strategy and symbol, but only when exactly one cycle matches: a trade row does not name its cycle, so with two concurrent cycles on that scope neither is closed |

The worker rows only *select* the cycles; they never set the status. The two
guards exist because the header is shared — the PUBLIC channel reads it too —
so one subscriber closing their own position must not announce the trade as
over while another account is still in it. Failing to record the operator
FLAT is logged and does not fail the request: the directive already reached
the workers.

3. **The last holding worker leaving the trade.** A strategy does not always
   send its own exit — when MT5 hits the SL, or the broker or terminal closes
   the position first, QTE may never send one — and such a cycle used to read
   `[⏳RUNNING]` until an operator FLAT swept it (a quarter of all cycles in
   production ended that way). So when a worker's TRADE report takes the last
   account out of a cycle still `RUNNING` / `TP1`, the broker appends a
   closing event with `"source": "WORKERS"` under the same row lock, through
   the same append as the other two: header, Actions line and reply notice,
   in PRIVATE and PUBLIC chats alike.

   | Condition | Why |
   | --- | --- |
   | at least one worker *took* the cycle (a row that is not `REJECTED`) | a cycle nobody took is still the strategy's to close |
   | no worker still holds it (`OPENED` / `PARTIALLY_CLOSED`) | the same guard the account-scoped FLAT uses: the header is shared |

   The action is the one every taker left with when they agree on `TP2`,
   `TP`, `SL` or `R_SL`; anything else — `TERMINAL_CLOSED`, `FORCED_CLOSED`,
   `FLATTED`, or accounts that left in different ways — closes as `FLAT`.
   The line carries the `closed_price` of the report that closed the last
   holder. A strategy exit that arrives later still adds its own line; the
   header stays `CLOSED`.

   This close is the one that can be undone. It is decided from the accounts
   that have reported so far, and an account can take the trade after the
   others left it — a worker offline at the signal gets it replayed in its
   `WORKER_CONNECTED_ACK`, or an OPENED report is redelivered late. When a
   report puts an account into a cycle whose *last* event is the workers'
   close, the broker appends a reopen event (`"source": "WORKERS"`,
   `"reopen": true`, the entry's `LONG` / `SHORT` as its action, rendered
   `LONG reopened` so it does not read as a second entry) and the
   header returns to the status it had before that close (`RUNNING` or
   `TP1`), with a reply notice saying so. A strategy exit or an operator FLAT
   is never reopened, and an account that has already closed cannot reopen
   the cycle with a late copy of its own OPENED — that is a downgrade and is
   dropped. Once the late holder leaves, the cycle closes again by the same
   rule.

A cycle with no worker rows at all (Telegram on, nobody executing) keeps the
strategy's view: only sources 1 and 2 can close it.

### Delivery retries

A change is delivered from its `broadcast_message_logs` entry (see
[database](database.md#broadcast_message_logs-table)). Three rules keep a
cycle's *last* event — the one that says the trade is over — from being
dropped while Telegram is busy:

- **A 429 spends no attempt.** `BroadcastNotifier` opens a cooldown for the
  `retry_after` Telegram answers with (5 s when it gives none, never more than
  5 min), **on that chat only** — Telegram's limits are mostly per chat, and
  topics of one group share it. Inside the window every call to that chat
  answers `FAILED` without reaching Telegram, since each request would be
  refused and push the window further out; the other chats carry on. When
  every chat a pass missed was inside its window, the dispatcher hands the
  entries back without counting the attempt; a chat that failed for any
  other reason still spends it, so a broken chat reaches `FAILED` instead of
  being retried for ever. Trade cards use the same per-chat window, so one
  owner's 429 does not hold back another owner's card.
- **Retries back off.** An entry that failed a pass is due again after 30 s,
  then 60 s, 120 s … capped at 30 min, instead of on every notification and
  every 30-second sweep.
- **Ten attempts**, which with the backoff spread over about two and a half
  hours, before an entry is marked `FAILED`.

## The Workers table

The private body ends with one row per worker that acted on the cycle, read
from `broadcast_message_workers` and re-rendered on every update:

```
Workers (3)
Name              Status    Last
MT5 ****5678      OPENED    TP1
MT5 ****4321      CLOSED    TERMINATED
BINANCE ****9087  REJECTED
```

**`Status`** answers one question — is this account still in the trade?

| `Status` | Worker position status behind it |
| --- | --- |
| `OPENED` | `OPENED`, `TP1` — a partial take-profit leaves the rest of the position live |
| `CLOSED` | `TP2`, `TP`, `SL`, `R_SL`, `FLATTED`, `TERMINAL_CLOSED`, `FORCED_CLOSED` |
| `REJECTED` | `REJECTED` — the worker refused the entry (e.g. its MAX ORDER cap), so it never held the position and "closed" would claim a trade it never took |

**`Last`** names the action that put it there, so the five ways of ending a
trade no longer collapse onto the one word `CLOSED`:

| `Last` | Worker position status | Meaning |
| --- | --- | --- |
| `TP1` / `TP2` / `TP` / `SL` / `R_SL` | same | the strategy's own levels |
| `FLAT` | `FLATTED` | an operator FLAT landed back |
| `MANUAL` | `FORCED_CLOSED` | the worker force-closed the position — an opposing or same-direction entry arrived, a protective SL could not be placed, or a crypto liquidation |
| `TERMINATED` | `TERMINAL_CLOSED` | the broker/exchange closed it before any signal arrived — a server-side SL/TP, a stop-out, a close by hand in the terminal, or a position the reconciler found gone |
| *(blank)* | `OPENED`, `REJECTED` | nothing but the entry yet, or no entry at all: the header already carries the `LONG` / `SHORT`, and a refusal is the `Status` column's own word |

Both columns are relabelled at **render** time —
`worker_table_status` / `worker_table_action` in
`broker/domain/trade_status.py` — while `broadcast_message_workers` keeps the
worker's own status raw. So a row written before these labels existed reads
the same way as one written after, and renaming a label is never a migration.
The `trades.last_action` column and the owner's trade card are a separate
vocabulary (`TradeStatusPolicy.to_last_action`) and still spell
`TERMINAL_CLOSED` / `FORCED_CLOSED` in full.
