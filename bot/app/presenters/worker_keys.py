"""
app/presenters/worker_keys.py — Telegram HTML for the /admin_worker_* commands.
"""

from __future__ import annotations

import html
from collections import Counter
from typing import Any, Optional

from app import emojis
from app.utils.pagination import Page
from app.utils.timezone import SHORT_TIME_FMT, format_local_time

_STATUS_MARK = {
  "online": emojis.GREEN_CIRCLE,
  "offline": emojis.RED_CIRCLE,
  "unactivated": emojis.WHITE_CIRCLE,
  "unknown": emojis.YELLOW_CIRCLE,
}

NOT_IN_FORCE = (
  f"{emojis.WARNING} <i>NATS still runs on the shared token, so keys are not asked "
  "for yet. They count once the broker runs with NATS_USER=broker.</i>"
)


# How many strategy names one worker may take up, in a list of workers and on its
# own. Telegram refuses a message over 4096 characters outright, and a name can
# be 100 long.
_NAMES_IN_LIST = 3
_NAMES_ALONE = 25


def strategies_label(strategies: Optional[list[str]], shown: int = _NAMES_ALONE) -> str:
  if strategies is None:
    return "all strategies"
  if not strategies:
    return "no strategy"
  label = html.escape(", ".join(strategies[:shown]))
  hidden = len(strategies) - shown
  return f"{label} and {hidden} more" if hidden > 0 else label


def account_label(worker: dict[str, Any]) -> str:
  if not worker.get("account_id"):
    return "no account yet"
  parts = (worker.get("market"), worker.get("gateway"), worker.get("account_id"))
  return f"<code>{html.escape('-'.join(str(part) for part in parts))}</code>"


def _name(worker: dict[str, Any]) -> str:
  return (
    f"<b>{html.escape(str(worker.get('name')))}</b> "
    f"(…{html.escape(str(worker.get('key_last4')))})"
  )


def format_workers(page: Page[dict[str, Any]], in_force: bool, tz_offset: float) -> str:
  if not page.items:
    return f"{emojis.EMPTY_MAILBOX} No workers yet. Add one with /admin_worker_add."
  lines = [f"<b>{emojis.KEY} Workers</b> ({page.range_label})"]
  if not in_force:
    lines += ["", NOT_IN_FORCE]
  for worker in page.items:
    status = str(worker.get("status"))
    seen = worker.get("last_connected_at")
    if status != "online" and seen:
      status += f", last connected {format_local_time(seen, tz_offset, SHORT_TIME_FMT)}"
    lines += [
      "",
      f"{_STATUS_MARK.get(str(worker.get('status')), '')} {_name(worker)} — {status}",
      f"{account_label(worker)} · "
      f"{strategies_label(worker.get('strategies'), _NAMES_IN_LIST)}",
    ]
    if worker.get("shared_key_suspected"):
      lines.append(
        f"{emojis.WARNING} {worker.get('connections')} connections instead of 2: "
        "this key may be running on two machines."
      )
    unfollowed = worker.get("unfollowed_strategies")
    if unfollowed:
      lines.append(
        f"{emojis.WARNING} Reports {len(unfollowed)} open position(s) on strategies "
        f"it was not given: {strategies_label(unfollowed, _NAMES_IN_LIST)}. It gets "
        "no TP, SL or FLAT for them."
      )
  return "\n".join(lines)


def format_strategies_prompt(name: str, current: Optional[dict[str, Any]]) -> str:
  shown = f"Now: {strategies_label(current.get('strategies'))}\n\n" if current else ""
  return (
    f"Which strategies should <b>{html.escape(name)}</b> be sent?\n\n{shown}"
    "Send the names separated by commas, or tap a button. All strategies means "
    "those of the worker's own market, new ones included. "
    "/cancel to leave it as it is."
  )


def format_issued(issued: dict[str, Any]) -> str:
  url = issued.get("nats_url")
  env = "\n".join(
    (
      f"NATS_URL={url or '<address of this broker>'}",
      f"NATS_USER={issued.get('name')}",
      f"NATS_TOKEN={issued.get('key')}",
    )
  )
  text = (
    f"{emojis.CHECK} <b>Worker {html.escape(str(issued.get('name')))} added</b>\n"
    f"Receives: {strategies_label(issued.get('strategies'))}\n\n"
    "Put these lines in the worker's .env, then start it:\n"
    f"<pre>{html.escape(env)}</pre>\n"
    "This is the only time the key is shown. It ties itself to the first "
    "trading account that uses it. Send it privately, then delete this message."
  )
  if not issued.get("in_force"):
    text += f"\n\n{NOT_IN_FORCE}"
  return text


def _open_lines(worker: dict[str, Any], strategies: Optional[list[str]]) -> list[str]:
  counts = Counter(worker.get("open_strategies") or [])
  # Reported without a claim to the strategy: no exits come for these.
  counts -= Counter(worker.get("unfollowed_strategies") or [])
  return [
    f"• {html.escape(strategy)}: {count} open"
    for strategy, count in sorted(counts.items())
    if strategies is None or strategy not in strategies
  ]


def format_strategies_changed(worker: dict[str, Any]) -> str:
  strategies = worker.get("strategies")
  text = (
    f"{emojis.CHECK} {_name(worker)} is now sent: {strategies_label(strategies)}.\n"
    "In force from the next signal; the worker stays connected."
  )
  # Positions on a strategy that has just been taken away.
  left = _open_lines(worker, strategies) if strategies is not None else []
  if left:
    text += (
      "\n\nStill open on strategies it no longer has:\n"
      + "\n".join(left)
      + "\nNo new entries there, but it keeps getting their TP/SL/FLAT until "
      "they are closed."
    )
  return text


def format_revoke_prompt(workers: list[dict[str, Any]]) -> str:
  shown = workers[:10]
  lines = [
    f"{emojis.WARNING} Revoke <b>{len(workers)}</b> worker(s)?",
    *(
      f"• {_name(worker)} — {account_label(worker)}, "
      f"{len(worker.get('open_strategies') or [])} open position(s)"
      for worker in shown
    ),
  ]
  if len(workers) > len(shown):
    lines.append(f"… and {len(workers) - len(shown)} more")
  lines += ["", "They are disconnected at once and need a new key to come back."]
  if any(worker.get("open_strategies") for worker in workers):
    lines += [
      "",
      "Revoking does <b>not</b> close open positions, and afterwards nothing sent "
      "from here can. To close them, tap <b>FLAT first</b> and revoke once "
      "they are closed.",
    ]
  return "\n".join(lines)


def format_revoked(result: dict[str, Any]) -> str:
  names = html.escape(", ".join(result.get("names") or []))
  if not names:
    return "Nothing to revoke: already done."
  if result.get("disconnected"):
    return f"{emojis.CHECK} Revoked and disconnected: <b>{names}</b>"
  return (
    f"{emojis.WARNING} Revoked: <b>{names}</b>, but <b>not disconnected yet</b>. "
    "The broker retries every minute; check /admin_worker_list.\n"
    f"<i>{html.escape(str(result.get('problem') or ''))}</i>"
  )


def format_refusal(reason: Optional[str], unsure: bool) -> str:
  text = f"{emojis.CROSS} {html.escape(reason or 'Failed')}."
  if unsure:
    text += " It may have been carried out: check /admin_worker_list."
  return text
