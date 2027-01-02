"""The paging pattern: PagedList itself, the screen budget its page sizes come
from, and the nav handlers of every list the bot shows."""

from __future__ import annotations

from typing import Any

import pytest

from app import paged_lists
from app.handlers.account import cb_status_page
from app.handlers.admin import (
  cb_aflat_pick_strategy,
  cb_newaccount_ids_page,
  cb_picker_page,
  cb_settings_toggle,
)
from app.keyboards import inline
from app.states import CreateAccount
from app.utils.pagination import (
  BUBBLE_PADDING_PT,
  BUTTON_ROW_PT,
  TEXT_LINE_PT,
  VIEWPORT_PT,
  PagedList,
  ScreenLayout,
)

# Ten per page, so the arithmetic below reads at a glance.
TEN: PagedList[Any] = PagedList("x", ScreenLayout(fixed_lines=5, buttons_per_item=1))

ALL_LISTS: list[PagedList] = [
  value for value in vars(paged_lists).values() if isinstance(value, PagedList)
] + list(paged_lists.ACCOUNT_PICKERS.values())


def _callbacks(markup) -> list[str]:
  return [b.callback_data for row in markup.inline_keyboard for b in row]


def _accounts(count: int) -> list[dict[str, Any]]:
  return [
    {
      "id": f"00000000-0000-0000-0000-{i:012d}",
      "account_id": f"acc-{i}",
      "market": "FOREX",
      "gateway": "MT5",
    }
    for i in range(count)
  ]


class FakeMessage:
  def __init__(self):
    self.texts: list[str] = []
    self.keyboards: list[Any] = []

  async def edit_text(self, text, reply_markup=None, **_):
    self.texts.append(text)
    self.keyboards.append(reply_markup)

  async def edit_reply_markup(self, reply_markup=None, **_):
    self.keyboards.append(reply_markup)


class FakeCall:
  def __init__(self, data):
    self.data = data
    self.message = FakeMessage()
    self.alerts: list[str | None] = []
    self.from_user = type("User", (), {"id": 1})()

  async def answer(self, text=None, show_alert=False):
    self.alerts.append(text)


class FakeState:
  def __init__(self, state=None, **data):
    self.state = state
    self.data = data

  async def get_state(self):
    return self.state

  async def get_data(self):
    return dict(self.data)

  async def update_data(self, **kwargs):
    self.data.update(kwargs)


class FakeAdminBroker:
  def __init__(self, accounts=None, settings=None):
    self.accounts = accounts or []
    self.settings = settings or []

  async def admin_list_accounts(self):
    return self.accounts

  async def admin_get_settings(self):
    return self.settings

  async def admin_toggle_setting(self, slug):
    return {}

  async def get_notification_timezone(self):
    return None


# ── slicing ─────────────────────────────────────────────────────────


def test_page_slices_and_describes_itself():
  page = TEN.page(list(range(23)), 10)
  assert page.items == list(range(10, 20))
  assert (page.total, page.limit, page.offset) == (23, 10, 10)
  assert page.range_label == "11–20 / 23"


def test_last_page_is_short():
  page = TEN.page(list(range(23)), 20)
  assert page.items == [20, 21, 22]
  assert page.range_label == "21–23 / 23"


def test_out_of_range_offset_clamps_to_the_first_page():
  # A Next button on a message left open while the list shrank would otherwise
  # land the user on an empty page with no way back.
  page = TEN.page(list(range(5)), 40)
  assert page.items == list(range(5))
  assert page.offset == 0


def test_page_from_payload_keeps_the_brokers_metadata():
  page = TEN.page_from_payload(
    {"data": [1, 2], "page": {"total": 7, "limit": 2, "offset": 4}}
  )
  assert (page.items, page.total, page.limit, page.offset) == ([1, 2], 7, 2, 4)


# ── nav buttons and keyboards ───────────────────────────────────────


@pytest.mark.parametrize(
  ("offset", "expected"),
  [(0, ["x:10"]), (10, ["x:0", "x:20"]), (20, ["x:10"])],
)
def test_nav_offers_only_the_directions_that_exist(offset, expected):
  row = TEN.nav_row(TEN.page(list(range(23)), offset))
  assert [b.callback_data for b in row] == expected


def test_no_keyboard_when_one_page_needs_no_buttons():
  assert TEN.keyboard(TEN.page([1, 2, 3])) is None


def test_parse_reads_back_what_the_nav_row_sends():
  row = TEN.nav_row(TEN.page(list(range(23))), "acc-1")
  assert TEN.parse(row[0].callback_data) == (["acc-1"], 10)
  assert TEN.parse("x:nope") is None
  assert TEN.parse("y:10") is None


# ── the screen budget ───────────────────────────────────────────────


@pytest.mark.parametrize("paged", ALL_LISTS, ids=lambda paged: paged.key)
def test_a_full_page_fits_the_reference_screen_and_no_more_would(paged):
  layout = paged.layout

  def height(items: int) -> int:
    lines = layout.fixed_lines + items * layout.lines_per_item
    button_rows = layout.pinned_rows + items * layout.buttons_per_item + 1  # nav
    return BUBBLE_PADDING_PT + lines * TEXT_LINE_PT + button_rows * BUTTON_ROW_PT

  assert height(paged.page_size) <= VIEWPORT_PT < height(paged.page_size + 1)


def test_list_keys_are_unique():
  keys = [paged.key for paged in ALL_LISTS]
  assert len(keys) == len(set(keys))


# ── pickers ─────────────────────────────────────────────────────────


def test_strategy_picker_keeps_all_on_every_page_and_indexes_the_whole_list():
  strategies = [f"strategy_{i}" for i in range(40)]
  size = paged_lists.AFLAT_STRATEGIES.page_size
  markup = inline.aflat_strategy_picker(strategies, size)
  callbacks = _callbacks(markup)

  assert callbacks[0] == f"afls:{inline.AFLAT_ALL}"
  assert callbacks[1] == f"afls:{size}"
  assert markup.inline_keyboard[1][0].text == f"strategy_{size}"
  assert callbacks[-2:] == ["pg:afls:0", f"pg:afls:{2 * size}"]
  # All + one page + nav.
  assert len(markup.inline_keyboard) == size + 2


async def test_a_strategy_on_a_later_page_is_the_one_selected():
  strategies = [f"strategy_{i}" for i in range(40)]
  state = FakeState(aflat_strategies=strategies, aflat_scope={})
  turn = FakeCall(f"pg:afls:{paged_lists.AFLAT_STRATEGIES.page_size}")
  await cb_picker_page(turn, state, FakeAdminBroker())
  button = turn.message.keyboards[-1].inline_keyboard[1][0]

  await cb_aflat_pick_strategy(FakeCall(button.callback_data), state)

  assert state.data["aflat_scope"]["strategy"] == button.text


async def test_picker_page_after_the_flow_ended_alerts_instead_of_editing():
  call = FakeCall("pg:afls:9")
  await cb_picker_page(call, FakeState(aflat_strategies=None), FakeAdminBroker())
  assert call.message.keyboards == []
  assert "Expired" in call.alerts[-1]


@pytest.mark.parametrize("prefix", ["atrp", "arotp", "alink", "ainv"])
async def test_every_account_picker_turns_its_page(prefix):
  broker = FakeAdminBroker(accounts=_accounts(25))
  paged = paged_lists.ACCOUNT_PICKERS[prefix]
  call = FakeCall(f"{paged.key}:{paged.page_size}")

  await cb_picker_page(call, FakeState(), broker)

  first = _callbacks(call.message.keyboards[-1])[0]
  account = broker.accounts[paged.page_size]
  by_uuid = prefix != "atrp"
  assert first == f"{prefix}:{account['id' if by_uuid else 'account_id']}"


# ── listings ────────────────────────────────────────────────────────


def test_switch_picker_carries_its_nav_below_the_account_buttons():
  paged = paged_lists.SWITCH_ACCOUNTS
  markup = inline.linked_accounts_picker(paged.page(_accounts(23)))
  # One row per account, then the nav row last.
  assert len(markup.inline_keyboard) == paged.page_size + 1
  assert _callbacks(markup)[-1] == f"swpg:{paged.page_size}"
  # Selecting still addresses the account by row UUID, not by page index.
  assert _callbacks(markup)[0] == f"swacc:{_accounts(1)[0]['id']}"


def test_switch_picker_omits_the_nav_row_on_a_single_page():
  markup = inline.linked_accounts_picker(paged_lists.SWITCH_ACCOUNTS.page(_accounts(1)))
  assert len(markup.inline_keyboard) == 1


async def test_status_pages_through_the_open_positions():
  size = paged_lists.STATUS_POSITIONS.page_size
  positions = [{"symbol": f"SYM{i}", "status": "OPENED"} for i in range(size + 3)]

  class Broker:
    async def list_open_positions(self, telegram_user_id):
      return {"count": len(positions), "data": positions}

  call = FakeCall(f"stpos:{size}")
  await cb_status_page(call, {"account_id": "acc-1"}, Broker(), FakeAdminBroker())

  text = call.message.texts[-1]
  assert f"Open positions: <b>{size + 3}</b>" in text
  assert f"{size + 1}–{size + 3} / {size + 3}" in text
  assert f"SYM{size}" in text and "SYM0 " not in text
  assert _callbacks(call.message.keyboards[-1]) == ["stpos:0"]


@pytest.mark.parametrize(
  ("market", "gateways"),
  [("FOREX", ["MT5", "CTRADER"]), ("CRYPTO", ["BINANCE"])],
)
def test_account_and_flat_pickers_offer_only_the_markets_gateways(market, gateways):
  assert _callbacks(inline.gateway_picker(market)) == [
    f"nacc:g:{market}:{gateway}" for gateway in gateways
  ]
  assert set(_callbacks(inline.aflat_gateway_picker(market))) == {
    "aflg:a",
    *(f"aflg:{gateway}" for gateway in gateways),
  }


async def test_new_account_prompt_pages_through_the_existing_ids():
  size = paged_lists.EXISTING_ACCOUNT_IDS.page_size
  state = FakeState(
    state=CreateAccount.waiting_for_account_id.state, market="FOREX", gateway="MT5"
  )
  call = FakeCall(f"naccids:FOREX:MT5:{size}")

  await cb_newaccount_ids_page(
    call, state, FakeAdminBroker(accounts=_accounts(size + 2))
  )

  text = call.message.texts[-1]
  assert f"<code>acc-{size}</code>" in text and "<code>acc-0</code>" not in text
  assert _callbacks(call.message.keyboards[-1]) == ["naccids:FOREX:MT5:0"]


async def test_existing_ids_nav_is_dead_once_the_bot_stopped_waiting():
  call = FakeCall("naccids:FOREX:MT5:0")
  await cb_newaccount_ids_page(call, FakeState(), FakeAdminBroker())
  assert call.message.texts == []
  assert "Expired" in call.alerts[-1]


async def test_toggling_a_setting_stays_on_its_page():
  size = paged_lists.SETTINGS.page_size
  settings = [{"setting": f"s{i}", "state": "ENABLED"} for i in range(size + 2)]
  call = FakeCall(f"aset:s{size + 1}")

  await cb_settings_toggle(call, FakeAdminBroker(settings=settings))

  assert f"{size + 1}–{size + 2} / {size + 2}" in call.message.texts[-1]


async def test_status_page_turn_keeps_the_message_when_the_fetch_fails():
  class Broker:
    async def list_open_positions(self, telegram_user_id):
      return None

  call = FakeCall("stpos:0")
  await cb_status_page(call, {"account_id": "acc-1"}, Broker(), FakeAdminBroker())

  assert call.message.texts == []
  assert call.alerts == ["Failed to load data"]
