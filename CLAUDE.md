@AGENTS.md

<!--
Maintainers (block comments are stripped before Claude sees this file, so they cost no
tokens):
- Only rules specific to Claude Code belong here. What Codex needs too goes in AGENTS.md.
- Keep the import on line 1, outside a code fence. Recent Claude Code versions read
  AGENTS.md on their own only when there is no CLAUDE.md, so removing the import hides
  AGENTS.md. `/context all` must list both files under "Memory files".
-->

# Claude Code

- Use plan mode before editing one of the high-risk paths.
- The review to propose is `/code-review`. Propose `/security-review` as well when the
  change touches the webhook, the API-key guard, `.env` handling, Telegram tokens or
  anything published to NATS.
- Record durable project facts in `AGENTS.md`, not in auto memory: Codex needs them too.
- The session-start hook installs dependencies in remote sessions only. Locally, run
  `make install-dev` when `ruff` or `pytest` is missing.
