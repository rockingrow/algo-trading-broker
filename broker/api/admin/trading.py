"""The admin FLAT, and the strategy names its picker offers."""

from datetime import datetime, timezone

from fastapi import APIRouter, Depends

from broker.helpers import emoji_constants as em
from broker.interfaces import (
  Notifier,
  SignalBroadcaster,
  SignalPublisher,
  TradeRepository,
)
from broker.logger import get_logger
from broker.openapi import AUTH_RESPONSES
from broker.providers import (
  get_admin_notifier,
  get_publisher,
  get_signal_broadcaster,
  get_trade_repository,
)
from broker.schemas.admin_schema import FlatRequest, FlatResponse
from broker.schemas.publisher_schema import AdminActionEnum

log = get_logger(__name__)

router = APIRouter()


@router.get(
  "/strategies",
  tags=["trading"],
  summary="List known strategy names",
  description=(
    "Return the distinct ``strategy`` values the broker has ever recorded on "
    "a trade, alphabetically. Backs the Telegram admin FLAT strategy picker — "
    "an empty list simply means no trades have been observed yet."
  ),
  response_model=list[str],
  responses=AUTH_RESPONSES,
)
async def list_strategies(
  trade_repo: TradeRepository = Depends(get_trade_repository),
) -> list[str]:
  return await trade_repo.list_distinct_strategies()


@router.post(
  "/flat",
  tags=["trading"],
  summary="Flat positions",
  description=(
    "Publish a FLAT directive. Pass strategy and/or symbol to narrow scope. To scope to one "
    "account, account_id, market, and gateway are all REQUIRED together (422 if only "
    "account_id is given) — account_id alone no longer identifies a single account. Omit "
    "all three (strategy/symbol still allowed) to flat everything.\n\n"
    "When scoped to an account, the FLAT is delivered on the private subject "
    "ADMIN.<market>.<gateway>.<account_id> that only that account's worker is subscribed "
    "to — no other worker sees the account_id, keeping each worker isolated to its own "
    "account. Unscoped FLATs are broadcast on the shared ADMIN subject to every worker, "
    "which filters for itself client-side (worker code, outside this repo).\n\n"
    "A market or gateway filter leaves signals that no worker took open on Telegram; "
    "signals_left_open counts them."
  ),
  responses={
    **AUTH_RESPONSES,
    422: {"description": "account_id given without market and gateway."},
  },
)
async def flat_positions(
  body: FlatRequest,
  publisher: SignalPublisher = Depends(get_publisher),
  notifier: Notifier = Depends(get_admin_notifier),
  broadcaster: SignalBroadcaster = Depends(get_signal_broadcaster),
) -> FlatResponse:
  flatted_at = datetime.now(timezone.utc)
  await publisher.publish_admin_signal(
    action=AdminActionEnum.FLAT,
    timestamp=flatted_at,
    strategy=body.strategy,
    symbol=body.symbol,
    account_id=body.account_id,
    market=body.market,
    gateway=body.gateway,
  )
  await broadcaster.record_admin_flat(
    timestamp=flatted_at,
    strategy=body.strategy,
    symbol=body.symbol,
    account_id=body.account_id,
    market=body.market,
    gateway=body.gateway,
  )

  scope_parts = [
    f"strategy={body.strategy}" if body.strategy else None,
    f"symbol={body.symbol}" if body.symbol else None,
    f"account={body.account_id}" if body.account_id else None,
    f"market={body.market.value}" if body.market else None,
    f"gateway={body.gateway}" if body.gateway else None,
  ]
  scope = ", ".join(p for p in scope_parts if p) or "ALL"
  log.info("FLAT published scope=%s", scope)

  signals_left_open = None
  if body.account_id is None and (body.market or body.gateway):
    signals_left_open = await broadcaster.count_signals_without_workers(
      strategy=body.strategy, symbol=body.symbol
    )

  text = f"{em.ADMIN_FLAT} <b>[ADMIN]FLAT</b>\nScope: <code>{scope}</code>\n"
  if signals_left_open:
    text += f"Signals no worker took, left open: <b>{signals_left_open}</b>\n"
  await notifier.send_message(text)

  return FlatResponse(action="FLAT", scope=scope, signals_left_open=signals_left_open)
