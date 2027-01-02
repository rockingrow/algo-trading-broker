"""Worker keys: who may connect, whose account they speak for, what they are sent.

The rules under test are the ones a stranger's machine leans on: a key is shown
once, works for one account, and is dead the moment it is revoked. And the ones
a position leans on: whatever the operator does to a worker's strategies, an
open position keeps getting its exits.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from broker.nats import is_reserved_subject
from broker.schemas.account_schema import AccountSettings
from broker.schemas.core import SignalActionEnum
from broker.schemas.publisher_schema import AdminActionEnum, SystemActionEnum
from broker.services.nats_service import (
  NatsPublisher,
  SystemEventConsumer,
  TradeOutcome,
  WorkerTradeEventConsumer,
)
from broker.services.nats_user_directory import (
  WORKERS_MARKER,
  NatsDirectoryError,
  NatsUserDirectory,
)
from broker.services.worker_key_service import (
  AuthorizationEnum,
  WorkerKeyConflict,
  WorkerKeyError,
  WorkerKeyService,
  WorkerStatusEnum,
)
from tests.test_nats_consumer import FakeTradeRepo, _valid_event_dict
from tests.test_nats_publisher import FakeConn, _signal
from tests.test_nats_system_consumer import (
  FakeAccountRepo,
  FakePublisher,
  FakeSettingRepo,
  FakeSignalRepo,
  _worker_connected_payload,
)
from tests.worker_key_fakes import World

LONG, TP1, FLAT = (
  SignalActionEnum.LONG,
  SignalActionEnum.TP1,
  SignalActionEnum.FLAT,
)


# ── issuing ─────────────────────────────────────────────────────────


async def test_a_key_is_returned_once_and_stored_only_as_a_hash():
  world = World()
  issued = await world.service.issue("tung", ["gold"])

  (row,) = world.repo.rows
  assert issued.key[-4:] == row.key_last4
  stored = json.dumps([str(getattr(row, c.key)) for c in row.__table__.columns])
  assert issued.key not in stored
  assert world.directory.loaded == ["tung"]


@pytest.mark.parametrize(
  "name", ["", "a", "Tung", "tung.1", "tung>", "a b", "x" * 33, "_x", 'a"b', "tung\n"]
)
async def test_a_name_that_could_not_be_a_login_is_refused(name):
  world = World()
  if name == "tung\n":
    # Typed whitespace around a good name is not an error.
    assert (await world.service.issue(name, None)).row.name == "tung"
    return
  with pytest.raises(WorkerKeyError):
    await world.service.issue(name, None)
  assert world.repo.rows == []


@pytest.mark.parametrize("name", ["broker", "engine", "sys"])
async def test_the_brokers_own_logins_cannot_be_handed_out(name):
  with pytest.raises(WorkerKeyError):
    await World().service.issue(name, None)


@pytest.mark.parametrize("strategy", ["ADMIN", "WORKER.tung.SIGNAL", "*", "gold.>"])
async def test_a_strategy_list_takes_strategies_only(strategy):
  with pytest.raises(WorkerKeyError):
    await World().service.issue("tung", ["gold", strategy])


async def test_a_name_in_use_is_a_conflict_until_it_is_revoked():
  world = World()
  await world.add("tung")
  with pytest.raises(WorkerKeyConflict):
    await world.service.issue("tung", None)

  await world.service.revoke([world.repo.rows[0].id])
  await world.service.issue("tung", None)
  assert world.directory.loaded == ["tung"]


async def test_a_key_the_server_did_not_take_is_not_issued():
  world = World()
  await world.add("bob", account="1")
  world.directory.fail = True
  with pytest.raises(NatsDirectoryError):
    await world.service.issue("tung", None)

  assert [row.name for row in world.repo.rows] == ["bob"]
  assert world.directory.logins == ["bob"]
  assert await _sent_to(world, "gold", LONG) == ["bob"]


async def test_keys_can_be_prepared_while_the_token_is_still_shared():
  world = World(enabled=False)
  await world.add("tung")

  assert [row.name for row in world.repo.rows] == ["tung"]
  assert world.directory.logins == [] and world.directory.loaded == []


# ── revoking ────────────────────────────────────────────────────────


async def test_find_takes_a_name_a_key_its_tail_or_all():
  world = World()
  key = await world.add("tung")
  await world.add("bob")

  async def names(selector):
    return [row.name for row in await world.service.find(selector)]

  assert await names("tung") == ["tung"]
  assert await names(key) == ["tung"]
  assert await names(key.upper()) == ["tung"]
  assert await names(key[-4:]) == ["tung"]
  assert sorted(await names("all")) == ["bob", "tung"]
  assert await names("nobody") == []
  # The right tail on the wrong key is not a match.
  assert await names("00000000-0000-4000-8000-00000000" + key[-4:]) == []


async def test_a_revoked_worker_is_cut_off_and_sent_nothing():
  world = World()
  await world.add("tung", account="1")
  await world.add("bob", account="2")
  result = await world.service.revoke([world.repo.rows[0].id])

  assert (result.names, result.disconnected) == (("tung",), True)
  assert world.directory.loaded == ["bob"]
  assert await _sent_to(world, "gold", FLAT) == ["bob"]
  assert world.service.login_of("FOREX-MT5-1") is None


async def test_a_revoke_the_server_missed_is_said_so_and_tried_again():
  world = World()
  await world.add("tung", account="1")
  world.directory.fail = True
  result = await world.service.revoke([world.repo.rows[0].id])

  assert result.disconnected is False and result.problem
  # Dead for the broker already, whatever the server still thinks.
  assert await _sent_to(world, "gold", LONG) == []
  assert (
    await world.service.authorize("tung", market="FOREX", gateway="MT5", account_id="1")
    is AuthorizationEnum.UNKNOWN_KEY
  )

  world.directory.fail = False
  async with world.service._lock:
    await world.service._sync_server()
  assert world.directory.loaded == []


# ── one key, one account ────────────────────────────────────────────


async def _authorize(world, name, account, **kwargs):
  return await world.service.authorize(
    name, market="FOREX", gateway="MT5", account_id=account, **kwargs
  )


async def test_the_first_account_to_use_a_key_keeps_it():
  world = World()
  await world.add("tung")

  assert await _authorize(world, "tung", "1") is AuthorizationEnum.OK
  assert await _authorize(world, "tung", "1") is AuthorizationEnum.OK
  assert await _authorize(world, "tung", "2") is AuthorizationEnum.OTHER_ACCOUNT
  assert await _authorize(world, "tung", "2") is AuthorizationEnum.OTHER_ACCOUNT
  # One notice that the key came alive, one that it was refused, no repeats.
  assert len(world.notifier.messages) == 2
  assert "FOREX-MT5-1" in world.notifier.messages[0]
  assert "FOREX-MT5-2" in world.notifier.messages[1]


async def test_an_account_has_one_active_key():
  world = World()
  await world.add("tung", account="1")
  await world.add("bob")

  assert await _authorize(world, "bob", "1") is AuthorizationEnum.ACCOUNT_TAKEN
  # The key is not spent on the refusal.
  assert await _authorize(world, "bob", "2") is AuthorizationEnum.OK


@pytest.mark.parametrize(
  ("gateway", "account"),
  [
    # Joined, this reads CRYPTO-BINANCE-me@my-mail.com: another worker's account.
    ("BINANCE-me@my", "mail.com"),
    ("MT5", "1"),  # a FOREX gateway
    ("CTRADER", "1"),
    ("", "1"),
    ("BINANCE", ""),
    ("BINANCE", "x" * 51),
  ],
)
async def test_a_key_cannot_be_tied_to_an_account_that_cannot_exist(gateway, account):
  world = World()
  await world.add("victim")
  await world.service.authorize(
    "victim", market="CRYPTO", gateway="BINANCE", account_id="me@my-mail.com"
  )
  await world.add("tung")

  verdict = await world.service.authorize(
    "tung", market="CRYPTO", gateway=gateway, account_id=account
  )
  assert verdict is AuthorizationEnum.OTHER_ACCOUNT
  assert world.repo.rows[1].account_id is None
  assert world.service.login_of("CRYPTO-BINANCE-me@my-mail.com") == "victim"


async def test_a_refused_worker_cannot_flood_or_format_the_operators_chat():
  world = World()
  await world.add("tung", account="1")
  before = len(world.notifier.messages)
  for number in range(20):
    await _authorize(world, "tung", f"<b>{number}</b>")

  (notice,) = world.notifier.messages[before:]
  assert "&lt;b&gt;0" in notice and "<b>0" not in notice


async def test_a_report_sent_before_the_revoke_still_counts():
  world = World()
  await world.add("tung", account="1")
  await world.service.revoke([world.repo.rows[0].id])
  revoked_at = world.repo.rows[0].revoked_at
  before, after = revoked_at - timedelta(minutes=1), revoked_at + timedelta(minutes=1)

  assert await _authorize(world, "tung", "1", sent_at=before) is AuthorizationEnum.OK
  for account, sent_at in (("1", after), ("1", None), ("2", before)):
    verdict = await _authorize(world, "tung", account, sent_at=sent_at)
    assert verdict is AuthorizationEnum.UNKNOWN_KEY


async def _ignore(*_):
  pass


async def _sent_to(world, strategy, action, symbol="XAUUSD"):
  return await world.service.signal_recipients(strategy, action, symbol)


# ── strategies ──────────────────────────────────────────────────────


async def test_an_entry_goes_to_the_workers_of_its_strategy():
  world = World()
  await world.add("everything", None, account="1")
  await world.add("gold_only", ["gold"], account="2")
  await world.add("nothing", [], account="3")

  assert await _sent_to(world, "gold", LONG) == [
    "everything",
    "gold_only",
  ]
  assert await _sent_to(world, "btc", LONG) == ["everything"]


async def test_a_key_no_account_was_accepted_for_is_sent_nothing():
  """Somebody is connected with it, but was refused or has not said who."""
  world = World()
  await world.add("tung", None)
  await world.add("bob", ["gold"])
  world.trades.fail = True

  assert await _sent_to(world, "gold", LONG) == []
  assert await _sent_to(world, "gold", FLAT) == []


@pytest.mark.parametrize(
  ("symbol", "receiver"),
  [
    ("XAUUSD", "mt5"),
    ("OANDA:EURUSD", "mt5"),
    ("BTCUSDT", "binance"),
    ("BINANCE:SOLUSDT.P", "binance"),
    # Listed by the operator, or it would be anybody's guess.
    ("ETHUSD", "binance"),
    ("BTCUSD", "mt5"),
  ],
)
async def test_every_strategy_stops_at_the_workers_market(symbol, receiver):
  """A crypto worker turns XAUUSD into XAUUSDT and trades it."""
  world = World()
  # XAUUSDT is a real contract; listing it must not claim MT5's gold.
  world.settings.crypto_symbols = "BTCUSDT, XAUUSDT, ethusd"
  await world.add("mt5", None, account="1")
  await world.add("binance", None, account="2", market="CRYPTO")

  other = ({"mt5", "binance"} - {receiver}).pop()

  # A FLAT for XAUUSD closes whatever XAUUSDT position a crypto worker has.
  for action in (LONG, TP1, FLAT):
    assert await _sent_to(world, "any", action, symbol) == [receiver]

  # Unless it holds that very strategy, say from before the operator listed it.
  account = {"mt5": "FOREX-MT5-1", "binance": "CRYPTO-BINANCE-2"}[other]
  world.trades.held = {account: ["any"]}
  assert await _sent_to(world, "any", LONG, symbol) == [receiver]
  assert set(await _sent_to(world, "any", FLAT, symbol)) == {"mt5", "binance"}


async def test_a_strategy_named_by_the_operator_is_sent_whatever_its_symbol():
  world = World()
  await world.add("binance", ["gold"], account="1", market="CRYPTO")

  assert await _sent_to(world, "gold", LONG, "XAUUSD") == ["binance"]


async def test_the_last_list_of_crypto_symbols_survives_a_failed_read():
  world = World()
  world.settings.crypto_symbols = "BTCUSD"
  await world.add("binance", None, account="1", market="CRYPTO")
  world.settings.fail = True
  key_id = (await world.service.find("binance"))[0].id
  await world.add("bob", None, account="2")

  assert await _sent_to(world, "any", LONG, "BTCUSD") == ["binance"]
  assert (await world.service.revoke([key_id])).names == ("binance",)


async def test_changed_strategies_count_from_the_next_signal():
  world = World()
  await world.add("tung", ["gold"], account="1")
  loaded = world.directory.loaded

  async def receives(strategy):
    return await _sent_to(world, strategy, LONG) == ["tung"]

  await world.service.set_strategies("tung", ["gold", "btc"])
  assert await receives("gold") and await receives("btc")
  await world.service.set_strategies("tung", ["btc"])
  assert not await receives("gold") and await receives("btc")
  await world.service.set_strategies("tung", [])
  assert not await receives("gold") and not await receives("btc")
  await world.service.set_strategies("tung", None)
  assert await receives("gold") and await receives("eth")
  # The login never changed, so the server was never asked to do anything.
  assert world.directory.loaded is loaded


async def test_a_position_on_a_lost_strategy_still_gets_its_exits():
  world = World()
  await world.add("tung", ["gold"], account="1")
  await world.add("bob", ["btc"], account="2")
  world.trades.held = {"FOREX-MT5-1": ["gold", "gold"]}
  await world.service.set_strategies("tung", [])

  assert await _sent_to(world, "gold", LONG) == []
  for action in (TP1, FLAT):
    assert await _sent_to(world, "gold", action) == ["tung"]

  world.trades.held = {}
  assert await _sent_to(world, "gold", FLAT) == []


async def test_an_exit_goes_to_the_last_known_holders_when_none_can_be_read():
  """Not to everybody: a FLAT closes other strategies' positions on an exchange."""
  world = World()
  await world.add("tung", ["gold"], account="1")
  await world.add("bob", ["gold"], account="2")
  await world.add("eve", ["silver"], account="3")
  world.trades.held = {"FOREX-MT5-1": ["gold"]}
  await world.service.set_strategies("tung", [], announce=_ignore)
  world.trades.fail = True

  assert await _sent_to(world, "gold", LONG) == ["bob"]
  assert set(await _sent_to(world, "gold", FLAT)) == {"tung", "bob"}


async def test_the_worker_is_told_before_the_change_takes_effect():
  world = World()
  await world.add("tung", ["gold"], account="1")
  world.trades.held = {"FOREX-MT5-1": ["gold"]}
  told = []

  async def announce(row, strategies, followed):
    already = await _sent_to(world, "btc", LONG)
    told.append((row.name, strategies, followed, already))

  await world.service.set_strategies("tung", ["btc"], announce=announce)

  # gold is still followed, because a position is open on it.
  assert told == [("tung", ["btc"], ["btc", "gold"], [])]
  assert await _sent_to(world, "btc", LONG) == ["tung"]


async def test_a_worker_that_cannot_be_told_is_changed_all_the_same():
  world = World()
  await world.add("tung", ["gold"], account="1")

  async def announce(*_):
    raise ConnectionError("NATS is reconnecting")

  await world.service.set_strategies("tung", ["btc"], announce=announce)
  assert await _sent_to(world, "btc", LONG) == ["tung"]


async def test_changing_a_worker_that_is_gone_is_an_error():
  with pytest.raises(WorkerKeyError):
    await World().service.set_strategies("tung", None)


# ── listing ─────────────────────────────────────────────────────────


async def test_the_list_tells_online_offline_and_never_used_apart():
  world = World()
  await world.add("a_online", account="1")
  await world.add("b_offline", account="2")
  await world.add("c_new")
  world.directory.counts.update({"a_online": 3, "broker": 1})
  world.trades.held = {"FOREX-MT5-2": ["gold"]}

  views = {view.row.name: view for view in await world.service.list_views()}
  assert views["a_online"].status is WorkerStatusEnum.ONLINE
  # Two connections are normal; a third means a second machine.
  assert views["a_online"].shared_key_suspected
  assert views["b_offline"].status is WorkerStatusEnum.OFFLINE
  assert views["b_offline"].open_strategies == ("gold",)
  assert views["c_new"].status is WorkerStatusEnum.UNACTIVATED

  world.directory.fail = True
  views = {view.row.name: view for view in await world.service.list_views()}
  assert views["a_online"].status is WorkerStatusEnum.UNKNOWN


# ── what goes out on NATS ───────────────────────────────────────────


async def test_messages_for_one_worker_use_its_own_subjects():
  world = World()
  await world.add("tung", ["gold"], account="1")
  await world.add("bob", ["btc"], account="2")
  conn = FakeConn()
  publisher = NatsPublisher(connection=conn, workers=world.service)
  now = datetime.now(timezone.utc)

  await publisher.publish(_signal(strategy="gold"))
  await publisher.publish_flat(
    signal_id="s", symbol="XAUUSD", timestamp=now, strategy="btc"
  )
  await publisher.publish_admin_signal(
    action=AdminActionEnum.FLAT,
    timestamp=now,
    account_id="1",
    market="FOREX",
    gateway="MT5",
  )
  await publisher.publish_admin_signal(action=AdminActionEnum.FLAT, timestamp=now)
  await publisher.publish_system_signal(
    action=SystemActionEnum.CRYPTO_LEVERAGE_INIT,
    account_id="FOREX-MT5-2",
    symbols=["BTC"],
    default_leverage=3,
  )

  assert [subject for subject, _ in conn.nc.published] == [
    "WORKER.tung.SIGNAL",
    "WORKER.bob.SIGNAL",
    "WORKER.tung.ADMIN",
    "ADMIN",
    "WORKER.bob.SYSTEM",
  ]


@pytest.mark.parametrize("name", ["WORKER", "WORKER.tung.SIGNAL", "WORKER_CONNECTED"])
def test_no_strategy_may_be_named_after_the_workers_subjects(name):
  assert is_reserved_subject(name)


# ── what comes in on NATS ───────────────────────────────────────────


def _msg(subject, data, reply=""):
  return SimpleNamespace(subject=subject, data=data, reply=reply)


def _system_consumer(world, envelopes=()):
  publisher = FakePublisher()
  signals = FakeSignalRepo(list(envelopes))
  magic = json.dumps({"gold": 1, "btc": 2, "eth": 3})
  consumer = SystemEventConsumer(
    setting_repository=FakeSettingRepo({"strategy_magic_map": magic}),
    account_repository=FakeAccountRepo(),
    publisher=publisher,
    signal_repository=signals,
    workers=world.service,
  )
  return consumer, publisher, signals


def _handshake(login, account="1", reply=None, strategies=None, gateway="MT5"):
  payload = _worker_connected_payload(
    account_id=f"FOREX-{gateway}-{account}",
    market="FOREX",
    gateway=gateway,
    strategies=strategies,
  )
  return _msg(f"WORKER_CONNECTED.{login}", payload, reply or f"_INBOX_{login}.a.1")


async def test_ctrader_handshake_and_reports_are_separate_from_the_same_mt5_id():
  world = World()
  await world.add("mt5", ["gold"], account="1")
  await world.add("ctrader", ["gold"])
  consumer, publisher, _ = _system_consumer(world)

  await consumer.handle_worker_connected(_handshake("ctrader", gateway="CTRADER"))

  assert publisher.order == ["WORKER_CONNECTED_ACK"]
  (ack,) = publisher.acks
  assert ack["account_id"] == "FOREX-CTRADER-1"
  assert ack["strategy_magic_map"] == {"gold": 1}
  assert ack["crypto_leverage_init"] is None
  assert world.service.login_of("FOREX-CTRADER-1") == "ctrader"
  assert world.service.login_of("FOREX-MT5-1") == "mt5"
  assert set(await _sent_to(world, "gold", LONG, "XAUUSD")) == {"mt5", "ctrader"}

  repo = FakeTradeRepo()
  reports = WorkerTradeEventConsumer(trade_repository=repo, workers=world.service)
  event = {**_valid_event_dict(), "account_id": "1", "gateway": "CTRADER"}
  payload = json.dumps(event).encode()
  accepted = await reports.handle_subject_trade(_msg("TRADE.ctrader", payload))
  refused = await reports.handle_subject_trade(_msg("TRADE.mt5", payload))
  assert accepted is TradeOutcome.PERSISTED
  assert refused is TradeOutcome.UNREADABLE
  assert [event.gateway for event in repo.events] == ["CTRADER"]


async def test_the_handshake_answers_with_the_strategies_of_the_key():
  world = World()
  await world.add("tung", ["gold"])
  consumer, publisher, signals = _system_consumer(world)

  # What the worker claims it trades is not what decides.
  await consumer.handle_worker_connected(_handshake("tung", strategies=["btc"]))

  (ack,) = publisher.acks
  assert ack["subject"] == "_INBOX_tung.a.1"
  assert ack["strategies"] == ["gold"]
  assert ack["strategy_magic_map"] == {"gold": 1}
  assert signals.calls[0][0] == ["gold"]
  assert world.repo.rows[0].last_connected_at is not None


@pytest.mark.parametrize(
  ("strategies", "held", "magics", "replayed_from"),
  [
    (None, [], {"gold": 1, "btc": 2, "eth": 3}, None),
    ([], [], {}, "nothing"),
    (["btc"], ["gold"], {"gold": 1, "btc": 2}, ["btc", "gold"]),
  ],
)
async def test_the_handshake_covers_all_none_and_a_lost_strategy(
  strategies, held, magics, replayed_from
):
  world = World()
  await world.add("tung", strategies)
  world.trades.held = {"FOREX-MT5-1": held}
  consumer, publisher, signals = _system_consumer(world)

  await consumer.handle_worker_connected(_handshake("tung"))

  assert publisher.acks[0]["strategy_magic_map"] == magics
  asked = signals.calls[0][0] if signals.calls else "nothing"
  assert asked == replayed_from


async def test_the_replay_holds_no_entry_of_a_lost_strategy():
  world = World()
  await world.add("tung", ["btc"])
  world.trades.held = {"FOREX-MT5-1": ["gold"]}

  def stored(strategy, action):
    position = {"action": action, "quantity": 1.0, "price": 100.0}
    return {
      "signal_id": f"{strategy}-{action}",
      "payload": {
        "token": "",
        "strategy": strategy,
        "timeframe": "5",
        "symbol": "XAUUSD",
        "timestamp": "2026-12-24T00:00:00+00:00",
        "position": position,
      },
    }

  consumer, publisher, _ = _system_consumer(
    world, [stored("gold", "LONG"), stored("gold", "TP1"), stored("btc", "LONG")]
  )
  await consumer.handle_worker_connected(_handshake("tung"))

  replayed = [signal.signal_id for signal in publisher.acks[0]["retry_signals"]]
  assert replayed == ["gold-TP1", "btc-LONG"]


async def test_the_replay_of_every_strategy_stops_at_the_workers_market():
  world = World()
  await world.add("tung", None)

  def stored(symbol, action):
    return {
      "signal_id": f"{symbol}-{action}",
      "payload": {
        "strategy": "any",
        "timeframe": "5",
        "symbol": symbol,
        "timestamp": "2026-12-24T00:00:00+00:00",
        "position": {"action": action, "quantity": 1.0, "price": 100.0},
      },
    }

  consumer, publisher, _ = _system_consumer(
    world,
    [
      stored("BTCUSDT", "LONG"),
      stored("BTCUSDT", "FLAT"),
      stored("XAUUSD", "LONG"),
    ],
  )
  await consumer.handle_worker_connected(_handshake("tung"))

  replayed = [signal.signal_id for signal in publisher.acks[0]["retry_signals"]]
  assert replayed == ["XAUUSD-LONG"]


async def test_a_change_during_a_handshake_waits_for_the_answer():
  """Pushed before the answer, it would be undone by the older answer."""
  world = World()
  await world.add("tung", ["gold"], account="1")
  consumer, publisher, _ = _system_consumer(world)
  order, reading, go_on = [], asyncio.Event(), asyncio.Event()

  async def slow_settings(event):
    reading.set()
    await go_on.wait()
    return AccountSettings()

  async def announce(row, strategies, followed):
    order.append(("pushed", strategies, len(publisher.acks)))

  consumer._build_account_settings = slow_settings
  handshake = asyncio.create_task(consumer.handle_worker_connected(_handshake("tung")))
  await reading.wait()
  change = asyncio.create_task(
    world.service.set_strategies("tung", ["btc"], announce=announce)
  )
  await asyncio.sleep(0)
  go_on.set()
  await asyncio.gather(handshake, change)

  assert publisher.acks[0]["strategies"] == ["gold"]
  assert order == [("pushed", ["btc"], 1)]


@pytest.mark.parametrize("reply", ["_INBOX_bob.a.1", "_INBOX.a.1", "WORKER.bob.SIGNAL"])
async def test_a_handshake_is_answered_on_the_senders_inbox_only(reply):
  world = World()
  await world.add("tung")
  consumer, publisher, _ = _system_consumer(world)

  await consumer.handle_worker_connected(_handshake("tung", reply=reply))

  assert publisher.order == []
  assert world.repo.rows[0].account_id is None


async def test_a_key_used_for_a_second_account_gets_an_error():
  world = World()
  await world.add("tung", account="1")
  consumer, publisher, _ = _system_consumer(world)

  await consumer.handle_worker_connected(_handshake("tung", account="2"))

  assert publisher.acks == []
  assert publisher.errors[0]["reason"] == "this key belongs to another trading account"


async def test_a_handshake_is_left_to_retry_when_the_database_is_down():
  world = World()
  await world.add("tung", ["gold"], account="1")
  world.trades.fail = True
  consumer, publisher, _ = _system_consumer(world)

  await consumer.handle_worker_connected(_handshake("tung"))

  assert publisher.order == []


async def test_a_worker_may_only_report_for_its_own_account():
  world = World()
  await world.add("tung", account="1")
  await world.add("bob", account="2")
  repo = FakeTradeRepo()
  consumer = WorkerTradeEventConsumer(trade_repository=repo, workers=world.service)

  async def report(login, account, **changes):
    event = {**_valid_event_dict(), "account_id": account, "gateway": "MT5", **changes}
    return await consumer.handle_subject_trade(
      _msg(f"TRADE.{login}", json.dumps(event).encode())
    )

  assert await report("tung", "1") is TradeOutcome.PERSISTED
  assert await report("tung", "2") is TradeOutcome.UNREADABLE
  assert await report("tung", "1", gateway=None) is TradeOutcome.UNREADABLE
  assert await report("nobody", "1") is TradeOutcome.UNREADABLE
  assert [event.account_id for event in repo.events] == ["1"]


async def test_a_report_waits_while_its_key_cannot_be_checked(monkeypatch):
  world = World()

  async def down(name):
    raise ConnectionError("database unavailable")

  monkeypatch.setattr(world.repo, "list_by_name", down)
  repo = FakeTradeRepo()
  consumer = WorkerTradeEventConsumer(trade_repository=repo, workers=world.service)
  event = json.dumps({**_valid_event_dict(), "gateway": "MT5"}).encode()

  assert (
    await consumer.handle_subject_trade(_msg("TRADE.tung", event)) is TradeOutcome.RETRY
  )
  assert repo.events == []


# ── whose exits a reported position brings ───────────────────────────


async def _may_follow(world, strategy, symbol="XAUUSD", login="tung", **kwargs):
  return await world.service.may_follow(
    login, strategy=strategy, symbol=symbol, **kwargs
  )


async def test_a_position_counts_only_on_a_strategy_the_key_allows():
  """The worker writes the strategy into its report. Taken at its word, it could
  have the exits of any strategy sent to it."""
  world = World()
  await world.add("tung", ["gold"], account="1")
  await world.add("bob", None, account="2")
  await world.add("eve", [], account="3")

  assert await _may_follow(world, "gold") is True
  assert await _may_follow(world, "btc") is False
  assert await _may_follow(world, "btc", login="eve") is False
  assert await _may_follow(world, "btc", login="bob") is True
  assert await _may_follow(world, "btc", "BTCUSDT", login="bob") is False
  assert await _may_follow(world, "gold", login="nobody") is False


@pytest.mark.parametrize("before", [["gold", "fx"], None])
async def test_a_fill_that_crossed_the_change_still_counts(before):
  world = World()
  await world.add("tung", before, account="1")
  await world.service.set_strategies("tung", ["fx"])
  # Another change must not make the broker forget the one before.
  await world.service.set_strategies("tung", ["fx", "btc"])
  now = datetime.now(timezone.utc)

  assert await _may_follow(world, "gold", sent_at=now + timedelta(minutes=5)) is True
  assert await _may_follow(world, "gold", sent_at=now + timedelta(hours=2)) is False
  assert await _may_follow(world, "silver") is (before is None)


async def test_a_report_from_before_the_revoke_goes_by_the_key_of_then():
  world = World()
  await world.add("tung", ["gold"], account="1")
  await world.service.revoke([world.repo.rows[0].id])
  revoked_at = world.repo.rows[0].revoked_at
  await world.add("tung", ["fx"], account="1")

  for minutes, strategy in ((-1, "gold"), (1, "fx")):
    sent_at = revoked_at + timedelta(minutes=minutes)
    allowed = [
      name for name in ("gold", "fx") if await _may_follow(world, name, sent_at=sent_at)
    ]
    assert allowed == [strategy]


async def test_what_it_was_allowed_it_keeps_following_after_the_change():
  world = World()
  await world.add("tung", ["gold", "fx"], account="1")
  await world.add("bob", None, account="2")
  await world.add("eve", [], account="3")
  for name in ("tung", "bob", "eve"):
    await world.service.set_strategies(name, ["btc"])

  assert world.trades.kept == [("FOREX-MT5-1", ["gold", "fx"]), ("FOREX-MT5-2", None)]


async def test_a_claimed_position_is_shown_but_brings_no_exits():
  world = World()
  await world.add("tung", ["gold"], account="1")
  world.trades.held = {"FOREX-MT5-1": ["gold"]}
  world.trades.unfollowed = {"FOREX-MT5-1": ["btc", "MANUAL"]}

  assert await _sent_to(world, "btc", FLAT) == []
  assert await world.service.followed_strategies("tung") == ["gold"]
  (view,) = await world.service.list_views()
  assert sorted(view.open_strategies) == ["MANUAL", "btc", "gold"]
  # One opened by hand has no exits to miss.
  assert view.unfollowed_strategies == ("btc",)


@pytest.mark.parametrize("strategy", ["gold", "btc", "MANUAL"])
async def test_the_report_of_a_position_is_stored_with_its_claim(strategy):
  world = World()
  await world.add("tung", ["gold"], account="1")
  told = len(world.notifier.messages)

  class Trades(FakeTradeRepo):
    async def upsert_by_position_event(self, event, *, follow_exits=True):
      await super().upsert_by_position_event(event, follow_exits=follow_exits)
      return SimpleNamespace(is_running=True, follow_exits=follow_exits)

  repo = Trades()
  consumer = WorkerTradeEventConsumer(trade_repository=repo, workers=world.service)
  body = {**_valid_event_dict(), "gateway": "MT5", "account_id": "1"}
  event = json.dumps({**body, "strategy": strategy}).encode()
  for _ in range(2):
    outcome = await consumer.handle_subject_trade(_msg("TRADE.tung", event))
    assert outcome is TradeOutcome.PERSISTED

  assert repo.followed is (strategy == "gold") and len(repo.events) == 2
  # Said once: a real position now needs a hand, a made-up one a talk.
  notices = world.notifier.messages[told:]
  assert len(notices) == (1 if strategy == "btc" else 0)
  assert all("without exits" in notice for notice in notices)


# ── the login file ──────────────────────────────────────────────────


def _login(name):
  return SimpleNamespace(name=name, key_hash="$2b$04$hash")


def test_the_file_is_the_base_plus_the_workers(tmp_path):
  base, users = tmp_path / "base.conf", tmp_path / "out" / "users.conf"
  base.write_text(f'users = [\n  {{ user: "broker" }}\n  {WORKERS_MARKER}\n]\n')
  directory = NatsUserDirectory(base, users)

  assert directory.write([_login("tung"), _login("bob")]) is True
  text = users.read_text()
  assert text.index("broker") < text.index("tung") < text.index("bob")
  assert WORKERS_MARKER not in text
  assert directory.write([_login("tung"), _login("bob")]) is False
  assert directory.write([]) is True
  assert "tung" not in users.read_text()
  assert [path.name for path in users.parent.iterdir()] == ["users.conf"]


async def test_logins_written_by_an_older_broker_are_replaced_at_start(tmp_path):
  """What a worker may do is part of its entry, so a broker that knows one more
  right has to hand it to the workers that are already out there."""
  base, users = tmp_path / "base.conf", tmp_path / "users.conf"
  base.write_text(f"users = [\n  {WORKERS_MARKER}\n]\n")
  world = World()
  await world.add("tung", account="1")

  class Directory(NatsUserDirectory):
    reloads = 0

    async def reload(self):
      self.reloads += 1

  Directory(base, users).write(world.repo.rows)
  current = users.read_text()
  users.write_text(current.replace(", allow_responses: true", ""))
  assert users.read_text() != current

  directory = Directory(base, users)
  service = WorkerKeyService(
    repository=world.repo,
    trade_repository=world.trades,
    setting_repository=world.settings,
    notifier=world.notifier,
    directory=directory,
    enabled=True,
  )
  await service.start()
  await service.stop()
  assert users.read_text() == current
  assert directory.reloads == 1


def test_a_base_file_without_the_marker_locks_nobody_out(tmp_path):
  base, users = tmp_path / "base.conf", tmp_path / "users.conf"
  base.write_text("users = []\n")
  users.write_text("as it was")

  with pytest.raises(NatsDirectoryError):
    NatsUserDirectory(base, users).write([_login("tung")])
  assert users.read_text() == "as it was"
