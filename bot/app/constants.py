"""
app/constants.py — Bot-side constants.

``GATEWAYS_BY_MARKET`` mirrors ``broker/schemas/account_schema.py``'s
``GATEWAYS_BY_MARKET`` for keyboard display only. The broker is the source of
truth and re-validates the combination server-side (``POST /admin/accounts``
returns 422 for an invalid pair) — this copy only needs to stay roughly in
sync so the picker doesn't offer a gateway the broker would reject.
"""

from __future__ import annotations

MARKETS: list[str] = ["FOREX", "CRYPTO"]

GATEWAYS_BY_MARKET: dict[str, list[str]] = {
  "FOREX": ["MT5"],
  "CRYPTO": ["BINANCE"],
}

# ── Live trade card ─────────────────────────────────────────────────
# The broker posts a card per trade (see ``broker/helpers/trade_card.py``) with
# these callback prefixes baked into its buttons, and this bot receives the
# taps — the card is sent with BOT_TELEGRAM_TOKEN, so its callback queries
# arrive on the same long poll as everything else. The two lists must stay
# byte-identical: a mismatch shows up as a button that silently does nothing.
CB_TRADE_DETAIL: str = "tc:d"
CB_TRADE_SUMMARY: str = "tc:s"
CB_TRADE_EXIT: str = "tc:x"
CB_TRADE_EXIT_CONFIRM: str = "tc:xy"
CB_TRADE_EXIT_CANCEL: str = "tc:xn"

# Statuses where the trade is over and the card drops its buttons. Mirrors
# ``broker.helpers.trade_card.TERMINAL_STATUSES``.
TERMINAL_TRADE_STATUSES: frozenset[str] = frozenset({"CLOSED", "FLAT", "REJECTED"})

# ── Broadcast reply lookups ─────────────────────────────────────────
# Callback prefixes on the signal-list the *broker* posts into a broadcast chat
# (see ``broker/helpers/broadcast_reply_format.py``). Same deal as the trade
# card above: that message is sent with BOT_TELEGRAM_TOKEN, so its taps arrive
# on this bot's long poll, and these strings must stay byte-identical with the
# broker's or the buttons silently do nothing.
CB_BROADCAST_VIEW: str = "bqv"
CB_BROADCAST_PAGE: str = "bqp"

# What a reader may type after mentioning the bot.
BROADCAST_QUERY_WORDS: dict[str, str] = {"signal": "signal", "signals": "signals"}

# First-line anti-spam, in this process. The broker keeps the durable half (the
# escalating mute), but a burst should never reach it at all: this stops the
# obvious flood with no round trip, so a chat full of mentions costs the broker
# nothing. Deliberately looser than the broker's own allowance — this is a
# circuit breaker, not the policy.
BROADCAST_QUERY_BURST: int = 8
BROADCAST_QUERY_BURST_WINDOW_SECONDS: float = 20.0

# Never more than this many questions in flight towards the broker at once,
# across every chat. The broker drains them one at a time anyway; this keeps
# the bot from holding open HTTP calls against a pool the webhook path shares
# while it waits.
BROADCAST_QUERY_CONCURRENCY: int = 2

# How long the bot's own refusal notices stay in the chat. The answers
# themselves are deleted by the broker, which sent them; this is only for what
# the bot says when it refuses, and matches
# ``broker.constants.BROADCAST_REPLY_TTL_SECONDS`` so a reader sees one
# convention rather than two.
BROADCAST_NOTICE_TTL_SECONDS: int = 15 * 60
