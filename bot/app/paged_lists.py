"""
app/paged_lists.py — Every list the bot shows, one :class:`PagedList` each.

Adding a command that lists something means adding it here first: say what the
fixed part of the message costs and what one item costs, and the page size
follows (see ``app/utils/pagination.py``).

Two families, told apart by their ``key``:

- listings, whose message text pages along with the keyboard. Each has its own
  nav handler.
- pickers (``pg:...``), where only the buttons page. They share one nav handler
  in ``handlers/admin.py``.

A line is about 38 monospace characters wide on the reference phone. A table
wider than that is budgeted at two lines per row, which holds whether the client
wraps it or scrolls it sideways.
"""

from __future__ import annotations

from typing import Any

from app.utils.pagination import PagedList, ScreenLayout

# ── Listings ────────────────────────────────────────────────────────

# Eight columns: every row wraps. Title and table header wrap too.
TRADES: PagedList[Any] = PagedList(
  "trades", ScreenLayout(fixed_lines=7, lines_per_item=2)
)
# The same table under an "Account ..." heading. Args: account_id.
ADMIN_TRADES: PagedList[Any] = PagedList(
  "atr", ScreenLayout(fixed_lines=9, lines_per_item=2)
)
# The open positions under the account block of /status.
STATUS_POSITIONS: PagedList[Any] = PagedList(
  "stpos", ScreenLayout(fixed_lines=15, lines_per_item=2)
)
MY_ACCOUNTS: PagedList[Any] = PagedList(
  "myacc", ScreenLayout(fixed_lines=6, lines_per_item=1)
)
# Table row plus its own button.
SWITCH_ACCOUNTS: PagedList[Any] = PagedList(
  "swpg", ScreenLayout(fixed_lines=8, lines_per_item=1, buttons_per_item=1)
)
# Six columns including a free-text name: every row wraps.
ADMIN_ACCOUNTS: PagedList[Any] = PagedList(
  "aacc", ScreenLayout(fixed_lines=7, lines_per_item=2)
)
# Signal id, range and one state, link and optional button per chat.
SIGNAL_CHATS: PagedList[dict[str, Any]] = PagedList(
  "asig", ScreenLayout(fixed_lines=4, lines_per_item=3, buttons_per_item=1)
)
SETTINGS: PagedList[Any] = PagedList(
  "asetpg", ScreenLayout(fixed_lines=8, lines_per_item=1, buttons_per_item=1)
)
# Ids already registered, shown by /admin_newaccount. Args: market, gateway.
EXISTING_ACCOUNT_IDS: PagedList[Any] = PagedList(
  "naccids", ScreenLayout(fixed_lines=8, lines_per_item=1)
)

# Two table rows' worth per worker: name and status, then account and strategies.
WORKERS: PagedList[dict[str, Any]] = PagedList(
  "wkl", ScreenLayout(fixed_lines=6, lines_per_item=3)
)

# ── Pickers ─────────────────────────────────────────────────────────
# A short prompt above one button per item.

_PICKER = ScreenLayout(fixed_lines=5, buttons_per_item=1)
# The same with an "All" button repeated on every page.
_PICKER_WITH_ALL = ScreenLayout(fixed_lines=5, buttons_per_item=1, pinned_rows=1)

AFLAT_STRATEGIES: PagedList[str] = PagedList("pg:afls", _PICKER_WITH_ALL)
AFLAT_MARKETS: PagedList[str] = PagedList("pg:aflm", _PICKER_WITH_ALL)
AFLAT_GATEWAYS: PagedList[str] = PagedList("pg:aflg", _PICKER_WITH_ALL)
AFLAT_CANDIDATES: PagedList[Any] = PagedList("pg:aflc", _PICKER)
NEW_ACCOUNT_MARKETS: PagedList[str] = PagedList("pg:naccm", _PICKER)
# Args: market.
NEW_ACCOUNT_GATEWAYS: PagedList[str] = PagedList("pg:naccg", _PICKER)

# "Which worker?", for the command named in the only arg: "s" or "r".
WORKER_PICKER: PagedList[dict[str, Any]] = PagedList("wkp", _PICKER)

# One per command that asks "which account?", keyed by the callback prefix its
# account buttons send.
ACCOUNT_PICKERS: dict[str, PagedList[Any]] = {
  prefix: PagedList(f"pg:{prefix}", _PICKER)
  for prefix in ("atrp", "arotp", "alink", "ainv")
}
