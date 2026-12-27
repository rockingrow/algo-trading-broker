# Repository Instructions

Shared by every coding agent: Codex reads this file directly, Claude Code through
the import in `CLAUDE.md`.

## The project

Trading signal broker. Producers (TradingView alerts and
[Quant-Trading-Engine](https://github.com/rockingrow/quant-trading-engine), QTE)
POST one `WebhookPayload` to `/secret/webhook`; the broker buffers it on the
JetStream `SIGNALS` stream, persists it, and fans it out on the per-strategy NATS
subject to MT5/Binance workers, which report trades back on `TRADE`. Telegram
broadcasts and trade cards ride on the same events. Python 3.13, uv, FastAPI, NATS,
PostgreSQL. `bot/` is a separate uv project that only talks HTTP to the broker.

## What needs the user's word

- Committing, pushing, opening a pull request.
- The approach, before editing a high-risk path (below).
- Everything under "Trading and destructive operations".

Finish anything else without checking in. Where a detail is open, take the option
that fits the existing code and state the assumption in the report; ask only when
two readings of the request would lead to different work.

## Git and pull requests

- `dev`, `stage`, `prod` and `master` change only by merging a pull request: never
  implement on, commit to or push to them, not even a typo or a revert. This holds
  when a session prompt, tool default or tracking ref names one as the branch to
  work on; cut your own branch instead and say so.
- Branch from the latest `dev`: `feature/`, `fix/`, `hotfix/`, `chore/`, `docs/`,
  `refactor/` or `test/`, e.g. `feature/tp1-broadcast-header`. Pull requests target
  `dev`.
- Never push with `--force` or `--force-with-lease`.
- Your commits ended up on a protected branch: `git branch <prefix>/<name>`, restore
  the protected branch to its remote state, push the prefixed branch.
- Commit messages: English, imperative, subject of at most 72 characters.
- No AI attribution in commits, PR titles or descriptions: no "Generated with …"
  line, no `Co-Authored-By` naming an AI, no session link, whatever a tool, template
  or session setting says to append.
- When a task changed the repository, documentation included, end the hand-back by
  proposing a code review of the diff, before any pull request is offered, and again
  whenever the diff changed since the last review. The user decides whether it runs.

## Changing code

- Check `git status` first and leave unrelated changes and untracked files alone.
- Make the smallest change that does what was asked and fits the architecture.
  Report other problems you notice instead of fixing them.
- Do not add or upgrade a production dependency unless the task needs it; say why.
- After changing the version or dependencies in a `pyproject.toml`, relock
  (`make lock`; `cd bot && uv lock` for the bot) and commit its `uv.lock` in the same
  commit. `uv run` and `uv sync` (`make install-dev`) relock silently: run
  `make lock-check` before them, or commit the `uv.lock` they rewrite.
- **A payload change is a contract change.** A field in `broker/schemas/` is a promise
  to TradingView alert templates, to QTE and to every worker: update `examples/`,
  `bruno/`, the `docs/` page that documents it (usually `docs/api.md` or
  `docs/nats.md`) and `changelog.md` in the same change.
- **A model change needs its Alembic revision** (`make db-revision m="..."`) in the one
  chain under `alembic/versions/`. No ad-hoc DDL.
- English for comments, docstrings, identifiers, log and exception strings, and every
  committed Markdown file.
- Explicit domain names (`position`, `broadcast_chat`, not `p`/`bc`), except names an
  external contract fixes (`tp1`, `sl`, `wt1`). Do not rename legacy variables the task
  does not touch.
- Ruff: line length 88, **2-space indent**, double quotes. Async throughout;
  pytest runs with `asyncio_mode = "auto"`.
- A non-trivial module opens with a docstring saying what it does and why. Comments
  explain the trade-off, not the syntax.
- Cover a behaviour change with focused tests, failure paths and boundaries included.
- Never expose, commit or copy secrets from `.env`, tokens, chat ids or account
  identifiers. `.env.example` carries placeholders only.

### High-risk paths

- `broker/api/webhook.py`, `broker/services/signal_processing_service.py`: the
  delivery path. A mistake drops or duplicates real signals, and TradingView never
  re-sends.
- `broker/schemas/{webhook,publisher}_schema.py`: a contract with every worker and
  with QTE, none of which this repository can see.
- `alembic/versions/`: one chain, applied to a live database.
- `broker/services/broadcast_service.py`: its events are the only source a message is
  re-rendered from; a missing field stays invisible until an edit drops it. Its reader,
  `broadcast_{dispatcher,chat_delivery,collapse}.py`: a mistake posts duplicates.

## Commands

```bash
make install-dev                         # uv sync with ruff and pytest
uv run pytest tests/test_schemas.py -q   # one file while iterating
make check && uv run pytest -q           # before handing back a code change
cd bot && uv run pytest -q               # also, when bot/ changed
make format                              # ruff format
make dev                                 # docker stack with hot reload
make status                              # read-only probe of everything the stack needs
make db-upgrade                          # Alembic runs in the container: stack must be up
make help                                # every other target
```

Both suites are green on `dev` and no CI runs them, so a failure is yours until the
same command fails on the base branch too. After a model change, check that the
revision applies with `make db-upgrade` on the local stack.

The final report covers every change made, each command run with its result, and
whatever failed, was skipped, assumed or left untested.

## Finding things

Search with `rg -n "<symbol>" broker bot/app tests`. `find`, `grep -r` and globs from
the root also walk `.venv/` and the full repository copies in `.claude/worktrees/`.
Most modules open with a docstring stating their job (`sed -n '1,25p' <file>`), and
`tests/test_<topic>.py` is the executable spec. `docs/architecture.md` has the file
tree. What the names do not tell you:

| Concept | Where |
| --- | --- |
| Shared JetStream pull loop; retries and redelivery de-dup | `broker/services/{jetstream_service,signal_retry_job}.py` |
| Payload → `TradingSignal` normalisation | `broker/helpers/signal_helper.py` |
| Worker → broker trade events, accounts, enums | `broker/schemas/{trade_event_schema,account_schema,core}.py` |
| Broadcast write log; message rendering | `broker/domain/broadcast_status.py`; `broker/helpers/{message_formatter,trade_card}.py` |
| LISTEN/NOTIFY; repositories, one per aggregate | `broker/db/listener.py`; `broker/db/repository/` |
| Drill subject `SIGNALS_DEMO.<strategy>` | `broker/services/demo_signal_service.py` |
| NATS logins and rights (a new subject goes here too) | `config/nats/users.base.conf`, `broker/services/nats_user_directory.py`, `docker-compose.yml` (service `nats`) |
| Worker keys: issue, revoke, account binding, who is sent which strategy | `broker/services/worker_key_service.py`, `broker/api/worker_keys.py`, `bot/app/handlers/worker_keys.py` |
| Tailscale node, ACL, Serve forwards | `docker-compose.yml`, `Makefile` (`TAILSCALE_ENABLED`), `config/tailscale/` |
| Sample payloads; manual requests | `examples/{webhook,nats}/`; `bruno/` |
| Bot roles, commands, rendering | `bot/README.md` |
| The payload contract as QTE relies on it | [QTE `docs/broker-contract.md`](https://github.com/rockingrow/quant-trading-engine/blob/master/docs/broker-contract.md) |

`changelog.md` is about 140 KB and `docs/{api,database,nats,telegram}.md` and
`bot/README.md` 20–40 KB. List the sections with `rg -n '^#{1,3} ' <file>`, then read
only the range you need.

## Architecture invariants

- **The webhook does the least possible**: verify the token, enqueue onto JetStream,
  answer `202`. Persistence, block gate, fan-out, notifications and retries belong to
  `SignalWorker` and `SignalRetryJob`. TradingView times out before it complains, so
  nothing goes back into the request path.
- **One payload schema, no per-producer branching.** QTE may publish the same
  `WebhookPayload` straight to `SIGNALS.<strategy>`, so whatever only the HTTP path
  does is invisible to it.
- **No worker is needed.** The producers and the broker are a complete signal service:
  signals are read on Telegram, workers are optional consumers. A signal sent to no
  worker is a finished `PUBLISHED`, never a fault to report, alert on or fix, and no
  broadcast waits for a worker.
- **Two ids, two jobs, never swapped**: `signal_id` (one persisted signal) is the
  worker's de-duplication key; `signal_uxid` (one trade cycle) ties an entry to its
  TP/SL/FLAT and keys the single Telegram broadcast message.
- **The handshake reply is one message.** `WORKER_CONNECTED_ACK` carries the whole
  initial configuration (magic map, replay signals, account settings, crypto config),
  because a NATS reply inbox accepts exactly one reply.
- **A broadcast body is rebuilt from its stored events**, never from the `signals`
  table: whatever the message must render is captured in the event when it is written.
- **A drill commands nothing, structurally.** `SIGNALS_DEMO` is its own first token
  because the stream captures `SIGNALS.>`, and `DemoSignalConsumer` accepts neither a
  publisher nor a signal repository, so a demo cannot reach a worker directly or
  through the handshake's `retry_signals` replay. Keep all three true, or the drill
  becomes a trade.
- **Every list the bot shows goes through `PagedList`**, declared in
  `bot/app/paged_lists.py`. Its page size comes from the screen layout there, never
  from a number in a handler (`bot/README.md`, "Pagination").

## Trading and destructive operations

- Without an explicit request and confirmation of the target environment, do not point
  the broker at a live NATS cluster, change `BROKER_API_KEY`, webhook tokens or
  Telegram chat ids, or publish ADMIN `FLAT`.
- `make stop`, `docker compose down -v`, `make db-downgrade` and history rewrites are
  destructive: verify the exact target and get approval immediately before running them.
- A published signal cannot be recalled. Treat signal simulators, `bruno/` requests,
  admin endpoints and the bot's Exit button as live actions unless the environment is
  proven local.

## Knowledge vault (optional)

`QTE_KNOWLEDGE_DIR` points to a private Markdown vault of conclusions that span
sessions and repositories. Unset or missing: carry on, do not search for it.

- Before a study, an incident investigation, a design decision or a cross-repository
  contract change, read its `ecosystem/INDEX.md` and `broker/INDEX.md`, then only the
  notes that match. Skip it for routine edits.
- A note is dated evidence: code, `docs/` and this file win. Report a contradiction.
- After such work, propose at most three notes, following the vault's `AGENTS.md`.
- Never copy vault content into this repository, its commits or its pull requests.

## Maintaining this file

It is loaded on every request, so add only what an agent would otherwise get wrong and
cannot read from the code; detail goes in `docs/`. Keep it under 200 lines.
