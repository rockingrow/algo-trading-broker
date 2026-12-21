# Telegram Bot

Telegram bot for **algo-trading-broker**, built with
[aiogram v3](https://docs.aiogram.dev/). One bot process serves **two roles** —
endusers and admins — and is a **thin HTTP client**: it talks only to the
broker's HTTP API and never touches the database or NATS directly.

## Roles

| Role | Who | Auth |
| ---- | --- | ---- |
| **Enduser** | Anyone who links an account | Sends one of the account's link tokens (UUID) via `/start`; the bot records their Telegram id against that account. |
| **Admin** | Telegram IDs in `TELEGRAM_ADMIN_IDS` | Router-level `IsAdmin` filter. Admins don't need a linked account. |

Menus are role-aware **and** link-aware, via Telegram command **scopes**
(`app/services/menu.py`):

| Who | Menu |
| --- | ---- |
| Not linked | `/start` — nothing else |
| Linked | The full enduser menu |
| Admin, not linked | `/start` + the `admin_` commands |
| Admin, linked | Enduser menu + the `admin_` commands |

Every user command needs an account behind it, so until one is linked the menu
is trimmed to the command that gets the user somewhere: `/start`. `/help` is
trimmed with the rest — it is a tour of commands they cannot run — and is
refused alongside them (it sits on a router behind `AuthMiddleware`). Admin
commands never needed a linked account, so an unlinked admin loses only the
user half of their menu.

`CommandMenuMiddleware` re-checks the sender's link status on **every** update,
which is what keeps the menu honest after a change the bot never saw in that
chat — an `/admin_rotate` that unlinked the user, an `/admin_linkaccount` that
linked them. Linking and `/unlink` also re-apply the menu on the spot, so it
changes with the same tap instead of on the next message. Two things keep that
cheap: the menu last applied to each chat is remembered in-process (no Telegram
call when nothing changed), and the account resolved for the menu is passed on
to `AuthMiddleware` (no second broker call). A broker that can't be reached
leaves the menu alone — an outage is not evidence that a user unlinked.

On startup the **default** scope — what every chat the bot has never spoken to
falls back to — is set to the `/start`-only menu, and each admin's own menu is
refreshed.

> An admin must `/start` the bot once before Telegram will accept a chat-scoped
> menu for them ("chat not found" is caught and logged; nothing is cached, so
> the next update after their first message applies it).

### Enduser commands

`/start` (link), `/status`, `/trades`, `/flat`, `/prevent`, `/allow`,
`/maxorders`, `/signal`, `/myaccounts`, `/link`, `/switch`, `/unlink`,
`/subscribe`, `/unsubscribe`, `/subscribeall`, `/unsubscribeall`, `/help` — all
but `/start` require a linked account, and are hidden until there is one.

`FLAT`/`PREVENT`/`ALLOW` each require a confirmation tap. `/maxorders` is a
short prompt-and-reply flow instead — it needs a number, not a yes/no, and it
places no orders of its own.

`/start` also takes the link code as a deep-link payload (`/start <code>`) and
links the account immediately, skipping the "paste your UUID" step. That is what
an `/admin_invite_url` link produces — see [Invite links](#invite-links).

One linked account is **active** at a time; `/status`, `/trades`, `/flat`,
`/prevent`, `/allow`, `/maxorders`, `/subscribe`, `/unsubscribe` and `/unlink`
all act on it. `/myaccounts` lists the linked accounts, `/link` adds one, and
`/switch` lists them with a button per account to change the active one.

`/status` also shows an **Open positions** line — the number of trades
currently running (``is_running``) on the active account — and, whenever
that count is above zero, the same trade table `/trades` renders, filtered
to just those open positions. Backed by `GET
/v1/telegram/{telegram_user_id}/positions`.

#### `/signal` — one trade back, by the id its message carries

Every broadcast carries a `Signal: <id>` line, and a trade whose message has
been cut down to `[CLOSED]Signal: <id>` carries nothing else. `/signal
4330216F2E02A8B9` turns that id back into the trade: the broker re-renders the
body from the events it stored, so the position block and the whole action
timeline come back however old the trade is and whatever its message in the
channel now shows.

The id is read leniently — paste the whole `[CLOSED]Signal: …` line or just the
id, in upper or lower case. Sent bare, the command asks for an id and takes the
next message (`/cancel` to stop); a message that is not an id leaves the prompt
open so it can be corrected.

The answer is text. Looking up a trade leaves the original message alone.
The body is the **public** one — no strategy name, no
worker table, no chat ids — whoever asks. Backed by `GET
/v1/telegram/{telegram_user_id}/signals/{signal_uxid}`; see
[`/admin_signal`](#admin-commands) for the operator's form, which adds the chats
and a link into each.

#### Mentions in a broadcast chat — `@bot signal` / `@bot signals`

`/signal` above works in a private chat with the bot. The same two lookups are
available **inside the broadcast chat**, by mentioning the bot:

| Mention | What comes back |
| ------- | --------------- |
| `@bot signal <id>` | That trade in full — chart and public body, re-rendered from the stored events |
| `@bot signals` | The trades that chat was sent, as a paged table: `#`, signal id, symbol, TF, entry with its `(TP\|TP1\|TP2\|SL)` levels, last action |
| `@bot signals XAUUSD` | The same, narrowed to one symbol |

The `#` column pairs each row with a `🔍 <n>` button that opens that trade —
Telegram renders no link inside a monospace block, and a button answers in the
channel rather than moving the reader to a private chat. Both answers delete
themselves after 15 minutes.

**This router answers nothing itself.** It parses the mention, applies an
in-process burst limit (`app/utils/burst.py` — silent, no round trip) and hands
the question to `POST /v1/telegram/broadcast/queries`. The broker queues it on
core NATS and posts the answer with this bot's own token, which is what lets the
buttons work and lets the broker delete its answer later. So the handlers are
short on purpose: everything expensive happens where a burst cannot reach the
webhook path.

**No `AuthMiddleware`.** The people in a broadcast channel are readers, not
account owners. What takes its place is the operator's per-chat allow-list
(`/admin_broadcast_reply_chats`), checked by the broker, plus an escalating mute
per asker — a minute, then an hour, then a day.

**It needs no rights in the channel.** A bot receives a message mentioning its
username even with privacy mode on, and may delete its own messages without any
admin right. Nothing here deletes a reader's message.

Two things to get right when setting it up: a broadcast **channel** takes no
replies at all, so the chat to allow-list is its linked discussion group mapped
to the channel; and the username readers mention is this bot's
(`BOT_TELEGRAM_TOKEN`), not the broker's send-only notification bot, because
only this one polls for updates. See
[`docs/telegram.md`](../docs/telegram.md#asking-from-inside-the-channel-bot-signal-and-bot-signals).

#### `/maxorders` — the account's open-position cap

Shows how many positions the active account may hold at once, says whether that
number is the user's own or the broker-wide default, and reads a new one:

| Reply | Effect |
| ----- | ------ |
| a number | That becomes the account's own cap |
| `0` | The cap is disabled for that account |
| `-` | The user's own value is cleared — the account goes back to inheriting the broker-wide default |
| `/cancel` | Nothing changes |

The prompt names the account it is about, and that account is pinned in the FSM
data and re-checked before the write: the reply is a bare number, so a `/switch`
in between would otherwise send it to an account whose cap the user never saw.
When they no longer match, nothing is written and the bot says so.

The bot checks the input is a non-negative whole number before calling the
broker, so an obvious typo costs no round trip; the broker's own `ge=0` check
stays the source of truth. Backed by `GET` + `POST
/v1/telegram/{telegram_user_id}/settings/max-open-orders`, which reports the
effective value together with a `source` of `account` or `global` — the same
number means two different things, and only one of them is the user's to clear.
An admin sets the inherited default with `/admin_max_orders`.

Changing it does not wait for the worker to restart: the broker pushes the
account's settings to the running worker and replays them on every reconnect.

### Live trade cards

`/subscribe` opts you in to a message the moment your **active account opens a
trade**; `/unsubscribe` turns it off for that account. The opt-in is **per
account**, not per user: it follows `/switch` like `/flat` does, so with accounts
A and B you can have cards on for A and off for B — `/switch` to the other
account and repeat the command to change it. The reply names the account it
applied to, and says the others are unchanged.

`/subscribeall` and `/unsubscribeall` are the bulk form: one command switches
trade cards on (or off) for **every account you hold right now**, with no
`/switch` round per account. The reply says how many accounts it covered. They
combine with the per-account pair — `/subscribeall`, then `/switch` to one
account and `/unsubscribe`, leaves every other account on. The bulk switch is a
one-off over your current links, not a standing preference: an account linked
afterwards still starts off (run `/subscribeall` again, or `/subscribe` on it).
Both need at least one linked account and are idempotent.

A newly linked account starts **off**, and unlinking an account (`/unlink`, or an
admin `/admin_rotate`) discards its opt-in with the link, so linking it again
later does not resume cards you had stopped caring about.

The message is a **card**, not an alert: it is sent by this same bot into your
existing chat and then **edits itself** as the trade moves — `Opened` →
`Partially closed` (TP1) → `Closed` / `Flatted` / `Rejected` — so you end up with
one message per trade rather than a stream of them. It shows symbol, direction,
status, price, quantity, SL/TP1/TP2, balance and running PnL.

While the trade is still running the card carries two buttons:

| Button | What it does |
| ------- | --------------------------------------- |
| 🔍 **Detail** | Expands the card with strategy, account, market/gateway, leverage, risk, reference id and any worker comment. ⬆️ **Summary** collapses it again. |
| 🛑 **Exit** | Asks to confirm, then closes the trade — a FLAT scoped to that trade's strategy and symbol. The card notes that the exit is in flight and updates itself once the worker reports the close. |

Once the trade reaches a terminal status the card is updated one last time and
the buttons disappear — that final state is your completed-trade notification.
"Terminal" covers a normal TP/SL close, an admin `/admin_flat`, and a worker
rejection. Buttons keep working across an account switch, since they act on the
trade rather than on whichever account is active.

A card that was already posted keeps updating even after you `/unsubscribe`;
the opt-in only decides whether *new* trades get one.

> ⚠️ `PREVENT`/`ALLOW` publish a `BLOCK_SIGNAL`/`ALLOW_SIGNAL` admin command
> over NATS (via the broker). The **worker** must be updated to honor it —
> worker code lives outside this repo.

### Admin commands

Admin commands are prefixed `admin_` so they group under a divider (`/admin_help`,
a header row that also lists them) below the user commands in the menu. Telegram
command names may only contain `[a-z0-9_]`, so the prefix uses an underscore (a
literal `/admin-…` dash or a bare `-----` divider isn't a valid command name).
The handlers also still accept the old un-prefixed names (`/accounts`, `/rotate`,
…) for backward compatibility; only the prefixed form is shown in the menu.

| Command | Action | Broker endpoint |
| ------- | ------ | --------------- |
| `/admin_help` | List the admin commands (also the menu divider) | — |
| `/admin_accounts` | Accounts + linked-user count + link token (spoiler), then a second table of row UUIDs | `GET /v1/accounts` |
| `/admin_newaccount` | Register an account (pick market → gateway → type id) | `POST /admin/accounts` |
| `/admin_trades [account_id]` | Trades of any account (picker if no arg) | `GET /v1/{account_id}/trades` |
| `/admin_flat [account_id]` | Bare: walk strategy → market → gateway pickers (each with **All**) then confirm; with `account_id`: one account (confirm) | `GET /admin/strategies`, `POST /admin/flat` |
| `/admin_rotate [account_id]` | Rotate a link token — revokes old **and unlinks every linked user** (confirm) | `POST /admin/accounts/{id}/link-token/rotate` |
| `/admin_linkaccount` | Bind a Telegram user to an account directly (pick account → type user id) | `POST /admin/accounts/{uuid}/link-telegram` |
| `/admin_invite_url [code]` | One-tap invite link for an account (picker if no arg) | `GET /v1/accounts` (picker only) |
| `/admin_settings` | View + toggle block/silent/include-raw | `GET` + `POST /admin/settings/*` |
| `/admin_max_orders` | View + set the **default** open-position cap every account inherits unless its owner set their own with `/maxorders` (`0` = no cap) | `GET` + `POST /admin/settings/max-open-orders` |
| `/admin_magicmap [json]` | View + replace the strategy → magic-number map (paste JSON, or pass it inline) | `GET` + `POST /admin/settings/strategy-magic-map` |
| `/admin_public_chats` | View + replace the chats the **public** signal broadcast goes to (comma-separated; `-` turns it off) | `GET` + `POST /admin/settings/public-broadcast-chat-ids` |
| `/admin_broadcast_reply_mutes` | List the readers currently barred from the lookups and lift one with a tap. Lifting forgives the strikes behind it, so their next slip starts from a minute again rather than another day | `GET` + `POST /admin/settings/broadcast-reply-mutes` |
| `/admin_broadcast_reply_chats` | View + replace the chats whose members may read the broadcast back by mentioning the bot (comma-separated; `-` turns it off). A bare id means the chat asks about its own broadcast; `<reply_chat>=<broadcast_chat>` maps a channel's discussion group to the channel | `GET` + `POST /admin/settings/broadcast-reply-chat-ids` |
| `/admin_private_reply_notify [enable\|disable]` | View, or set whether the **private** broadcast posts a reply notice on each new action (default enabled) | `GET` + `POST /admin/settings/private-reply-notify` |
| `/admin_public_reply_notify [enable\|disable]` | View, or set whether the **public** broadcast posts a reply notice on each new action (default enabled) | `GET` + `POST /admin/settings/public-reply-notify` |
| `/admin_closed_expiry [enable\|disable]` | View, or set whether the broadcast message of a closed trade is shortened and later cut down to one line (default enabled) | `GET` + `POST /admin/settings/closed-message-expiry` |
| `/admin_closed_ttl [seconds]` | View, or set how many seconds a closed trade's broadcast message keeps its body before the nightly job cuts it down to one line (default `259200`, 3 days) | `GET` + `POST /admin/settings/closed-message-ttl` |
| `/admin_signal [id]` | In a private chat with the bot, show the private trade history and browse its chat copies, states and available `t.me` links. Paste a `[CLOSED]Signal: <id>` line or send the command alone to get a prompt. Long histories arrive in several messages. | `GET /admin/broadcast-messages/{signal_uxid}` |
| `/admin_clean_signals` | Cut the signal messages still in the public broadcast chats down to one line (`[CLOSED]Signal: <id>`): pick **Only CLOSED** or **All** (which reaches the running trades too, and says so), confirm, then follow the run with **Refresh**. One run takes the oldest 500 trades — the confirmation says when there are more, and the progress message asks to run it again. Cannot be undone; nothing more is posted about the cleaned trades. The private chats are left whole — `/signal` and `/admin_signal` bring any of these trades back in full | `GET /admin/broadcast-messages`, `POST /admin/broadcast-messages/clean` |

### Link-token semantics

A link token is a bearer secret: whoever sends it gains access to the account.
Linking is **additive** — several people can hold the same account (each keeps
their own active-account selection), and one person can hold several accounts.
A token stays reusable after a successful link.

`/admin_rotate` issues a fresh token and revokes every token that was still
valid, so the old secret stops working immediately. It is now a **full access
reset**: it also unlinks every Telegram user currently bound to the account and
clears any active-session pointer at it, so the new token is the only way back
in. To remove a specific person without rotating, they `/unlink` (or delete
their `account_bot_links` row).

`/admin_linkaccount` binds a Telegram user to an account **without** a token
(the admin already knows which account row to bind). It addresses the account by
its row UUID (`accounts.id`) so the target is unambiguous even when a bare
`account_id` is reused across gateways. Linking stays additive and idempotent.

### Invite links

`/admin_invite_url` packages a link token as a Telegram deep link:

```text
https://t.me/<bot_username>?start=b5dc037496394861acf42d239aa5c1b4
```

Opening it starts the bot with the token already in the `/start` payload, so the
account is linked on the first tap — the end user never sees or types a UUID.
Called with a code it just wraps that code; called bare it lists the accounts and
takes the token from the one picked (the button carries the account's row UUID,
not the token, so a bearer secret never rides in `callback_data`).

The payload is the token in **bare hex** (32 chars, no dashes) purely to keep the
URL short — Telegram's payload alphabet is `[A-Za-z0-9_-]` up to 64 chars, so the
dashed form would be legal too. `/start` and the manual prompt both accept either
form and normalise before calling the broker.

An invite URL is **exactly as sensitive as the token inside it** — same access,
no expiry, still additive, and revoked by the same `/admin_rotate`. It buys
convenience, not a second security model, so share it as privately as the token.

## Rendering

Every list command replies with a monospace table (a Telegram `<pre>` block)
built by `render_table` in `app/utils/table.py` — `/myaccounts`, `/switch`,
`/trades`, `/atrades`, and `/status` (when there are open positions to show):

```text
📊 Trades (1–3 / 20) · times in UTC+7

SYMBOL   ACTION  STATUS       PRICE    QTY    BALANCE  TIME
──────────────────────────────────────────────────────────────────
XAUUSD   LONG    OPEN      2,345.68   1.00  10,102.50  01-01 07:00
BTCUSDT  SHORT   PARTIAL  65,000.00   0.50  10,250.75  01-02 20:45
EURUSD   LONG    CLOSED        1.09  10.00   9,980.00  01-04 13:30
```

`render_table(headers, rows, aligns, max_widths)` sizes each column to its
widest cell, right-aligns where asked (`"r"` — used for the numeric columns),
truncates over-long values with an ellipsis, and HTML-escapes for the caller.
Padding is computed on the visible text *before* escaping, so entities never
skew a column.

Alignment only holds for single-width characters, which rules emoji out of
table cells — they are double-width and vary by platform. So markers inside a
table are text: the active account is `★` (U+2605), and a trade's status is
abbreviated (`OPEN`, `PARTIAL`, `REJECT`, `CLOSED`, `FLAT`) rather than the
colour-coded circle. Inline keyboard buttons are not monospace and keep the
emoji.

### Pagination

Every list the bot shows, table or column of buttons, goes through one pattern:
`PagedList` in `app/utils/pagination.py`. Each list is declared once in
`app/paged_lists.py`, and nothing else slices a list or builds Prev/Next
buttons.

The page size is computed, not chosen: a `ScreenLayout` says how many text lines
and button rows the message and each item take, and the page holds as many items
as fit on an **iPhone 14 Pro** screen beside the nav row. At the time of writing:

| List | Items per page |
| ---- | -------------- |
| Account pickers, `/admin_flat` account picker | 10 |
| `/admin_flat` strategy, market and gateway pickers (plus **All** on every page) | 9 |
| `/switch`, `/admin_settings` (table row plus button) | 6 |
| `/admin_signal` chat copies and links | 4 |
| `/trades`, `/admin_accounts` | 11 |
| `/admin_trades` | 10 |
| `/status` open positions | 7 |
| `/myaccounts` | 23 |
| Existing ids in `/admin_newaccount` | 21 |

The screen measurements are estimates of Telegram iOS at the default text size.
If a page scrolls on the device, tune the constants at the top of
`app/utils/pagination.py`; every list follows.

**Adding a list:** declare a `PagedList` in `app/paged_lists.py`, render
`paged.page(items, offset)` (or `page_from_payload` for a page the broker cut)
with `paged.keyboard(...)`, and handle its nav callback — a button picker only
needs an entry in `_PICKER_PAGES` in `app/handlers/admin.py`.

**Timezone.** Every displayed timestamp is converted to the broker's
`notification_timezone` setting — the same offset used for broker-sent
notifications — and the zone is always named, once in the table header
(`· times in UTC+7`) rather than on each row. The bot has no DB access, so
`app/utils/timezone.py` takes the offset from
`GET /admin/settings/notification-timezone`; if that call fails it falls back
to UTC+7, the broker's own default.

## Architecture

```
app/
├── __main__.py        # Dispatcher, polling, graceful shutdown
├── commands.py        # START-only/USER/ADMIN command lists + menu_for()
├── config.py          # BotSettings (pydantic-settings; admin_ids)
├── constants.py       # markets + gateways valid per market
├── paged_lists.py     # every list the bot shows + its page layout
├── emojis.py          # named emoji constants (no raw glyphs in source)
├── logger.py          # console + daily rolling file
├── states.py          # FSM: LinkAccount, CreateAccount
├── filters/           # is_admin.py — IsAdmin router gate
├── services/          # broker_client.py — httpx client (enduser + admin calls)
│                      # menu.py — applies the link-aware command menu
├── middlewares/       # deps.py (DI), auth.py (require-linked guard),
│                      # menu.py (re-check link status on every update)
├── handlers/          # start, link, trades, commands, account, signals,
│                      # broadcast_reply (mentions in a broadcast chat), admin
├── keyboards/         # inline keyboards (confirm, pagination, pickers, settings)
├── presenters/        # render API payloads → Telegram HTML
└── utils/             # table (monospace tables), timezone (local time),
                       # telegram (safe_edit_text), pagination,
                       # invite (link code ↔ /start deep-link payload),
                       # signal_id (the id out of a pasted Signal: line),
                       # burst (in-process anti-spam), ephemeral (self-deleting replies)
```

## Configuration (env / `.env`)

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `BOT_TELEGRAM_TOKEN` | — | Bot token for this bot (separate BotFather bot from the broker's notification bot). |
| `TELEGRAM_ADMIN_IDS` | `""` | Comma-separated admin Telegram IDs (e.g. `123,456`). |
| `BROKER_API_KEY` | — | `X-API-KEY` used to call the broker. |
| `BROKER_API_PREFIX` | `""` | Secret URL segment, if the broker uses one. |
| `BOT_BROKER_BASE_URL` | `http://broker:80` | Broker base URL (Docker service name). |
| `BOT_LOG_LEVEL` | `DEBUG` | Log level (`DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`). |
| `BOT_REQUEST_TIMEOUT` | `10.0` | HTTP timeout (seconds). |

Page sizes are not env vars: they follow from the layout of each list, not
from the deployment — see [Pagination](#pagination).

## Run

```bash
# Whole stack (from repo root)
docker compose up -d postgres nats broker bot

# Local dev (bot only; broker must be reachable)
cd bot
uv sync
uv run python -m app

# Tests
uv run pytest
```

Uses **long-polling** (no inbound port). This bot has its own BotFather token
(`BOT_TELEGRAM_TOKEN`), separate from the broker's send-only notifier
(`TELEGRAM_BOT_TOKEN`), so the two never conflict.
