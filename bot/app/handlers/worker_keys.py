"""
app/handlers/worker_keys.py — /admin_worker_*: who may connect as a worker.

Private chats only: a new key is shown in the answer, and a revoke may be typed
with one.

Callback data (a worker is named by its row id, never by its key):
- wkl:{offset}              /admin_worker_list pagination
- wkp:{s|r}:{offset}        worker picker pagination
- wks:{id}                  picker → choose strategies
- wkr:{id}                  picker → revoke prompt
- wkv:all|none              strategy prompt buttons (the worker is in FSM data)
- wkx:{id|all-digest}:go|flat|no   revoke prompt buttons; the digest is of the
  workers the prompt named
- wkd                       delete the message carrying a new key
"""

from __future__ import annotations

import hashlib
from typing import Any, Optional

from aiogram import F, Router
from aiogram.enums import ChatType
from aiogram.filters import Command, CommandObject
from aiogram.fsm.context import FSMContext
from aiogram.types import (
  CallbackQuery,
  InlineKeyboardButton,
  InlineKeyboardMarkup,
  Message,
)

from app import emojis, paged_lists
from app.filters.is_admin import IsAdmin
from app.presenters import worker_keys as present
from app.services.broker_client import BrokerClientAdmin, BrokerAnswer
from app.states import AdminWorkerStrategies
from app.utils.telegram import safe_edit_reply_markup, safe_edit_text
from app.utils.timezone import offset_hours_from_payload

router = Router(name="worker_keys")
router.message.filter(IsAdmin(), F.chat.type == ChatType.PRIVATE)
router.callback_query.filter(IsAdmin())

# Which command a picked worker is for → the callback its button sends.
_PICK_ACTIONS = {"s": "wks", "r": "wkr"}


def _button(text: str, data: str) -> InlineKeyboardButton:
  return InlineKeyboardButton(text=text, callback_data=data)


def _refusal(answer: BrokerAnswer) -> str:
  return present.format_refusal(answer.reason, answer.unsure)


def _parse_strategies(raw: str) -> Optional[list[str]]:
  """``all`` → None (every strategy), ``none`` → [], else the names given."""
  word = raw.strip().lower()
  if word == "all":
    return None
  if word == "none":
    return []
  return [name.strip() for name in raw.split(",") if name.strip()]


# ── /admin_worker_list ──────────────────────────────────────────────


async def _workers_view(
  broker_admin: BrokerClientAdmin, offset: int
) -> tuple[str, Optional[InlineKeyboardMarkup]]:
  answer = await broker_admin.list_workers()
  if answer.data is None:
    return _refusal(answer), None
  tz_offset = offset_hours_from_payload(await broker_admin.get_notification_timezone())
  page = paged_lists.WORKERS.page(answer.data["workers"], offset)
  text = present.format_workers(page, answer.data["in_force"], tz_offset)
  return text, paged_lists.WORKERS.keyboard(page)


@router.message(Command("admin_worker_list"))
async def cmd_worker_list(message: Message, broker_admin: BrokerClientAdmin) -> None:
  text, keyboard = await _workers_view(broker_admin, 0)
  await message.answer(text, reply_markup=keyboard)


@router.callback_query(F.data.startswith("wkl:"))
async def cb_worker_list_page(
  call: CallbackQuery, broker_admin: BrokerClientAdmin
) -> None:
  parsed = paged_lists.WORKERS.parse(call.data)
  if parsed is not None:
    text, keyboard = await _workers_view(broker_admin, parsed[1])
    await safe_edit_text(call.message, text, keyboard)
  await call.answer()


# ── picking a worker ────────────────────────────────────────────────


def _picker(
  workers: list[dict[str, Any]], purpose: str, offset: int = 0
) -> Optional[InlineKeyboardMarkup]:
  paged = paged_lists.WORKER_PICKER
  action = _PICK_ACTIONS[purpose]
  return paged.keyboard(
    paged.page(workers, offset),
    args=(purpose,),
    button=lambda worker, _: _button(
      f"{worker['name']} · …{worker['key_last4']} · {worker['status']}",
      f"{action}:{worker['id']}",
    ),
  )


async def _ask_which(
  message: Message, broker_admin: BrokerClientAdmin, purpose: str, question: str
) -> None:
  answer = await broker_admin.list_workers()
  if answer.data is None:
    await message.answer(_refusal(answer))
  elif not answer.data["workers"]:
    await message.answer("No workers yet. Add one with /admin_worker_add.")
  else:
    await message.answer(
      question, reply_markup=_picker(answer.data["workers"], purpose)
    )


@router.callback_query(F.data.startswith("wkp:"))
async def cb_picker_page(call: CallbackQuery, broker_admin: BrokerClientAdmin) -> None:
  parsed = paged_lists.WORKER_PICKER.parse(call.data)
  if parsed is not None and parsed[0] and parsed[0][0] in _PICK_ACTIONS:
    answer = await broker_admin.list_workers()
    if answer.data is not None:
      keyboard = _picker(answer.data["workers"], parsed[0][0], parsed[1])
      await safe_edit_reply_markup(call.message, keyboard)
  await call.answer()


async def _by_id(
  broker_admin: BrokerClientAdmin, worker_id: str
) -> Optional[dict[str, Any]]:
  answer = await broker_admin.list_workers()
  workers = answer.data["workers"] if answer.data else []
  return next((worker for worker in workers if worker["id"] == worker_id), None)


async def _by_name(
  message: Message, broker_admin: BrokerClientAdmin, name: str
) -> Optional[dict[str, Any]]:
  """The one worker *name* points at, or None after telling the admin why."""
  answer = await broker_admin.match_workers(name)
  if answer.data is None:
    await message.answer(_refusal(answer))
    return None
  workers = answer.data["workers"]
  if len(workers) == 1:
    return workers[0]
  await message.answer(
    f"{emojis.WARNING} "
    + ("No such worker." if not workers else "That matches several workers.")
    + " See /admin_worker_list."
  )
  return None


# ── /admin_worker_add and /admin_worker_strategies ──────────────────
# Both end in the same question, so both keep {name, is_new} in FSM data and
# share the answer handlers.

_ADD_USAGE = (
  "Usage: <code>/admin_worker_add name [strategy,strategy]</code>\n"
  "The name is yours to tell workers apart: a-z, 0-9, _ and -.\n"
  "Strategies may also be <code>all</code> or <code>none</code>."
)


async def _ask_strategies(
  message: Message, state: FSMContext, name: str, current: Optional[dict[str, Any]]
) -> None:
  await state.set_state(AdminWorkerStrategies.waiting_for_strategies)
  await state.set_data({"name": name, "is_new": current is None})
  await message.answer(
    present.format_strategies_prompt(name, current),
    reply_markup=InlineKeyboardMarkup(
      inline_keyboard=[
        [_button("All strategies", "wkv:all"), _button("None", "wkv:none")]
      ]
    ),
  )


async def _apply_strategies(
  message: Message,
  broker_admin: BrokerClientAdmin,
  name: str,
  strategies: Optional[list[str]],
  is_new: bool,
) -> bool:
  """Issue the key or change the worker, and answer. False when refused."""
  if is_new:
    answer = await broker_admin.issue_worker_key(name, strategies)
  else:
    answer = await broker_admin.set_worker_strategies(name, strategies)
  if answer.data is None:
    await message.answer(_refusal(answer))
    return False
  if not is_new:
    await message.answer(present.format_strategies_changed(answer.data))
    return True
  await message.answer(
    present.format_issued(answer.data),
    reply_markup=InlineKeyboardMarkup(
      inline_keyboard=[[_button("I have copied it, delete", "wkd")]]
    ),
  )
  return True


@router.message(Command("admin_worker_add"))
async def cmd_worker_add(
  message: Message,
  command: CommandObject,
  state: FSMContext,
  broker_admin: BrokerClientAdmin,
) -> None:
  await state.clear()
  name, _, strategies = (command.args or "").strip().partition(" ")
  if not name:
    await message.answer(_ADD_USAGE)
  elif strategies.strip():
    await _apply_strategies(
      message, broker_admin, name, _parse_strategies(strategies), is_new=True
    )
  else:
    await _ask_strategies(message, state, name, None)


@router.message(Command("admin_worker_strategies"))
async def cmd_worker_strategies(
  message: Message,
  command: CommandObject,
  state: FSMContext,
  broker_admin: BrokerClientAdmin,
) -> None:
  await state.clear()
  name, _, strategies = (command.args or "").strip().partition(" ")
  if not name:
    await _ask_which(message, broker_admin, "s", "Choose strategies for which worker?")
    return
  worker = await _by_name(message, broker_admin, name)
  if worker is None:
    return
  if strategies.strip():
    await _apply_strategies(
      message, broker_admin, worker["name"], _parse_strategies(strategies), is_new=False
    )
  else:
    await _ask_strategies(message, state, worker["name"], worker)


@router.callback_query(F.data.startswith("wks:"))
async def cb_pick_for_strategies(
  call: CallbackQuery, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  worker = await _by_id(broker_admin, call.data.split(":", 1)[1])
  if worker is None:
    await call.answer("Worker not found", show_alert=True)
    return
  await _ask_strategies(call.message, state, worker["name"], worker)
  await call.answer()


@router.callback_query(
  AdminWorkerStrategies.waiting_for_strategies, F.data.in_({"wkv:all", "wkv:none"})
)
async def cb_strategies_button(
  call: CallbackQuery, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  data = await state.get_data()
  # Cleared first: a second tap must not issue a second key.
  await state.clear()
  await safe_edit_reply_markup(call.message, None)
  await _apply_strategies(
    call.message,
    broker_admin,
    data["name"],
    _parse_strategies(call.data.split(":", 1)[1]),
    data["is_new"],
  )
  await call.answer()


@router.callback_query(F.data.startswith("wkv:"))
async def cb_strategies_button_expired(call: CallbackQuery) -> None:
  await call.answer("Expired. Run the command again.", show_alert=True)


@router.message(AdminWorkerStrategies.waiting_for_strategies, Command("cancel"))
async def cancel_strategies(message: Message, state: FSMContext) -> None:
  await state.clear()
  await message.answer("Cancelled.")


@router.message(
  AdminWorkerStrategies.waiting_for_strategies, F.text & ~F.text.startswith("/")
)
async def receive_strategies(
  message: Message, state: FSMContext, broker_admin: BrokerClientAdmin
) -> None:
  data = await state.get_data()
  strategies = _parse_strategies(message.text or "")
  if strategies == [] and (message.text or "").strip().lower() != "none":
    await message.answer(f"{emojis.WARNING} Send at least one strategy name.")
    return
  # On a refusal the question stays open, so a typo can be corrected.
  if await _apply_strategies(
    message, broker_admin, data["name"], strategies, data["is_new"]
  ):
    await state.clear()


@router.callback_query(F.data == "wkd")
async def cb_delete_key_message(call: CallbackQuery) -> None:
  await call.message.delete()
  await call.answer("Deleted")


# ── /admin_worker_revoke ────────────────────────────────────────────


def _all_target(workers: list[dict[str, Any]]) -> str:
  """Names exactly these workers in a button, however many they are."""
  ids = ",".join(sorted(worker["id"] for worker in workers))
  return f"all-{hashlib.sha256(ids.encode()).hexdigest()[:12]}"


def _revoke_prompt(
  workers: list[dict[str, Any]], target: str
) -> tuple[str, InlineKeyboardMarkup]:
  rows = [
    [_button("Revoke now", f"wkx:{target}:go")],
    [_button(f"{emojis.CANCEL} Cancel", f"wkx:{target}:no")],
  ]
  if any(worker.get("open_strategies") for worker in workers):
    rows.insert(1, [_button("FLAT first", f"wkx:{target}:flat")])
  text = present.format_revoke_prompt(workers)
  return text, InlineKeyboardMarkup(inline_keyboard=rows)


async def _ask_revoke(
  message: Message, workers: list[dict[str, Any]], target: str
) -> None:
  text, keyboard = _revoke_prompt(workers, target)
  await message.answer(text, reply_markup=keyboard)


@router.message(Command("admin_worker_revoke"))
async def cmd_worker_revoke(
  message: Message, command: CommandObject, broker_admin: BrokerClientAdmin
) -> None:
  selector = (command.args or "").strip()
  if not selector:
    await _ask_which(message, broker_admin, "r", "Revoke which worker?")
    return
  answer = await broker_admin.match_workers(selector)
  if answer.data is None:
    await message.answer(_refusal(answer))
    return
  workers = answer.data["workers"]
  if not workers:
    await message.answer(
      f"{emojis.WARNING} No active worker matches. See /admin_worker_list."
    )
  elif selector.lower() == "all":
    await _ask_revoke(message, workers, _all_target(workers))
  elif len(workers) > 1:
    await message.answer(
      "Several workers match. Which one?", reply_markup=_picker(workers, "r")
    )
  else:
    await _ask_revoke(message, workers, workers[0]["id"])


@router.callback_query(F.data.startswith("wkr:"))
async def cb_pick_for_revoke(
  call: CallbackQuery, broker_admin: BrokerClientAdmin
) -> None:
  worker = await _by_id(broker_admin, call.data.split(":", 1)[1])
  if worker is None:
    await call.answer("Worker not found", show_alert=True)
    return
  await _ask_revoke(call.message, [worker], worker["id"])
  await call.answer()


async def _flat_workers(
  broker_admin: BrokerClientAdmin, workers: list[dict[str, Any]]
) -> str:
  holders = [worker for worker in workers if worker.get("open_strategies")]
  failed = []
  for worker in holders:
    sent = await broker_admin.admin_flat(
      account_id=worker["account_id"],
      market=worker["market"],
      gateway=worker["gateway"],
    )
    if sent is None:
      failed.append(worker["name"])
  if failed:
    return f"{emojis.CROSS} FLAT could not be sent to: {', '.join(failed)}."
  return (
    f"{emojis.CHECK} FLAT sent to {len(holders)} worker(s). Nothing is revoked yet: "
    "run /admin_worker_revoke again once it shows 0 open positions."
  )


@router.callback_query(F.data.startswith("wkx:"))
async def cb_revoke_decision(
  call: CallbackQuery, broker_admin: BrokerClientAdmin
) -> None:
  parts = call.data.split(":")  # ["wkx", id or "all-digest", decision]
  if len(parts) != 3 or parts[2] not in {"go", "flat", "no"}:
    await call.answer()
    return
  _, target, decision = parts
  if decision == "no":
    await safe_edit_text(call.message, "Cancelled.")
    await call.answer()
    return
  answer = await broker_admin.list_workers()
  if answer.data is None:
    await call.answer("The broker did not answer. Try again.", show_alert=True)
    return
  every_worker = target.startswith("all")
  workers = [
    worker
    for worker in answer.data["workers"]
    if every_worker or worker["id"] == target
  ]
  if every_worker and workers and target != _all_target(workers):
    # Asked about other workers than there are now, perhaps weeks ago.
    text, keyboard = _revoke_prompt(workers, _all_target(workers))
    await safe_edit_text(call.message, text, keyboard)
    await call.answer(
      "The workers have changed since. Check the list again.", show_alert=True
    )
    return
  if decision == "flat":
    text = await _flat_workers(broker_admin, workers)
  elif not workers:
    text = present.format_revoked({"names": []})
  else:
    revoked = await broker_admin.revoke_workers([worker["id"] for worker in workers])
    text = (
      _refusal(revoked)
      if revoked.data is None
      else present.format_revoked(revoked.data)
    )
  await safe_edit_text(call.message, text)
  await call.answer()
