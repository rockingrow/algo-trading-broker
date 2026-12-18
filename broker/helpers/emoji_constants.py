"""
broker/helpers/emoji_constants.py — Centralized emoji constants via the `emoji` library.

All Telegram notification emoji are defined here so they are named, testable,
and easy to swap out without hunting through multiple files.
"""

import emoji

# ── Trading signal actions ────────────────────────────────────────────────────
# An entry is drawn as a square, and only an entry is. A circle is also a
# position flag, a broker/NATS status and a stop, so a green dot in a chat
# never told a reader they were looking at a trade.
LONG: str = emoji.emojize(":green_square:")  # 🟩
SHORT: str = emoji.emojize(":red_square:")  # 🟥
TP1: str = emoji.emojize(":bullseye:")  # 🎯
TP2: str = emoji.emojize(":check_mark_button:")  # ✅
# A single-target trade's one target: the same full exit as TP2, the same glyph.
TP: str = emoji.emojize(":check_mark_button:")  # ✅
R_SL: str = emoji.emojize(":shield:")  # 🛡️
# A stop-out that followed a TP1 fill: part of the trade was banked, so it is
# neither a clean win nor the bare cross of a trade that gave nothing back.
PARTIAL_STOP: str = emoji.emojize(":balance_scale:")  # ⚖️
SL: str = emoji.emojize(":cross_mark:")  # ❌
FLAT: str = emoji.emojize(":white_flag:")  # 🏳️
DEFAULT_SIGNAL: str = emoji.emojize(":satellite_antenna:")  # 📡
BAR_CHART: str = emoji.emojize(":bar_chart:")  # 📊

# ── Trade card status dots ────────────────────────────────────────────────────
# One per TradeStatusEnum value, so the live card's headline reads at a glance.
TRADE_OPENED: str = emoji.emojize(":blue_circle:")  # 🔵
TRADE_PARTIALLY_CLOSED: str = emoji.emojize(":bullseye:")  # 🎯
TRADE_CLOSED: str = emoji.emojize(":chequered_flag:")  # 🏁
TRADE_FLAT: str = emoji.emojize(":white_flag:")  # 🏳️
TRADE_REJECTED: str = emoji.emojize(":prohibited:")  # 🚫

# ── Trade card buttons / footers ──────────────────────────────────────────────
DETAIL: str = emoji.emojize(":magnifying_glass_tilted_left:")  # 🔍
COLLAPSE: str = emoji.emojize(":up_arrow:")  # ⬆️
CONFIRM: str = emoji.emojize(":check_mark_button:")  # ✅
CANCEL: str = emoji.emojize(":multiply:")  # ✖️
PENDING: str = emoji.emojize(":hourglass_not_done:")  # ⏳

# ── Broker lifecycle ──────────────────────────────────────────────────────────
BROKER_STARTED: str = emoji.emojize(":green_circle:")  # 🟢
BROKER_STOPPED: str = emoji.emojize(":stop_sign:")  # 🛑
ENDPOINT: str = emoji.emojize(":globe_with_meridians:")  # 🌐
PLUG: str = emoji.emojize(":electric_plug:")  # 🔌

# ── NATS connection ───────────────────────────────────────────────────────────
NATS_DISCONNECTED: str = emoji.emojize(":red_circle:")  # 🔴
NATS_RECONNECTED: str = emoji.emojize(":electric_plug:")  # 🔌
PUBLISH: str = emoji.emojize(":outbox_tray:")  # 📤
LISTEN: str = emoji.emojize(":inbox_tray:")  # 📥

# ── Error / log alerts ────────────────────────────────────────────────────────
ERROR_ALERT: str = emoji.emojize(":police_car_light:")  # 🚨

# ── Admin / settings ─────────────────────────────────────────────────────────
GEAR: str = emoji.emojize(":gear:")  # ⚙️
ADMIN_FLAT: str = emoji.emojize(":shield:")  # 🛡️
BLOCKED: str = emoji.emojize(":prohibited:")  # 🚫

# ── Demo / drill ──────────────────────────────────────────────────────────────
# The end-to-end drill QTE fires at SIGNALS_DEMO.<strategy>: a real payload
# rendered as a real card, which never reaches a worker.
DEMO_SIGNAL: str = emoji.emojize(":test_tube:")  # 🧪

# ── Broadcast cycle status ────────────────────────────────────────────────────
# One Telegram message per signal cycle: the header carries a status icon that
# changes in place as the cycle progresses.
CYCLE_RUNNING: str = emoji.emojize(":hourglass_not_done:")  # ⏳
CYCLE_CLOSED: str = emoji.emojize(":chequered_flag:")  # 🏁
CYCLE_RETRY: str = emoji.emojize(":counterclockwise_arrows_button:")  # 🔄

# ── Position flags ────────────────────────────────────────────────────────────
FLAG_ON: str = emoji.emojize(":green_circle:")  # 🟢
FLAG_OFF: str = emoji.emojize(":red_circle:")  # 🔴
