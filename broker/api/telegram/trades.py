"""Trades of the caller's account, and the buttons of a live trade card."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status

from broker.api.telegram.dependencies import (
  NO_SUCH_TRADE_RESPONSE,
  NOT_LINKED_RESPONSE,
  command_scope,
  get_linked_account,
  get_own_trade,
)
from broker.db.models import Account, Trade
from broker.helpers.trade_card import is_terminal
from broker.helpers.trade_csv import export_filename, render_trades_csv
from broker.interfaces import SignalBroadcaster, SignalPublisher, TradeRepository
from broker.logger import get_logger
from broker.openapi import AUTH_RESPONSES
from broker.providers import get_publisher, get_signal_broadcaster, get_trade_repository
from broker.schemas.publisher_schema import AdminActionEnum
from broker.schemas.telegram_schema import CommandResultResponse, OpenPositionsResponse
from broker.schemas.trade_schema import PageMeta, TradeListResponse, TradeResponse

log = get_logger(__name__)

router = APIRouter()


@router.get(
  "/{telegram_user_id}/trades",
  summary="List trades for the caller's linked account",
  response_model=TradeListResponse,
  responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
)
async def list_trades(
  telegram_user_id: int,
  limit: int = Query(20, ge=1, le=100),
  offset: int = Query(0, ge=0),
  order: Literal["asc", "desc"] = Query("desc"),
  order_by: Literal["updatedAt", "createdAt", "status", "symbol"] = Query("updatedAt"),
  account: Account = Depends(get_linked_account),
  trades_repo: TradeRepository = Depends(get_trade_repository),
) -> TradeListResponse:
  trades, total = await asyncio.gather(
    trades_repo.list_by_account(
      account.account_id,
      limit=limit,
      offset=offset,
      order=order,
      order_by=order_by,
      market=account.market,
      gateway=account.gateway,
      telegram_user_id=telegram_user_id,
    ),
    trades_repo.count_by_account(
      account.account_id,
      market=account.market,
      gateway=account.gateway,
      telegram_user_id=telegram_user_id,
    ),
  )
  return TradeListResponse(
    data=[TradeResponse.model_validate(t) for t in trades],
    page=PageMeta(
      total=total, limit=limit, offset=offset, order=order, order_by=order_by
    ),
  )


# Declared before ``/trades/{trade_id}``: routes are tried in order, and that one
# would take "export" for a malformed trade id.
@router.get(
  "/{telegram_user_id}/trades/export",
  summary="Download every trade of the caller's linked account as CSV",
  response_class=Response,
  responses={
    200: {
      "content": {"text/csv": {}},
      "description": "The file. `X-Trade-Count` says how many trades it holds.",
    },
    **AUTH_RESPONSES,
    **NOT_LINKED_RESPONSE,
    503: {"description": "The trades could not be read."},
  },
)
async def export_trades(
  telegram_user_id: int,
  account: Account = Depends(get_linked_account),
  trades_repo: TradeRepository = Depends(get_trade_repository),
) -> Response:
  """The whole history behind ``GET …/trades``, in one UTF-8 file.

  An account without trades gets a file with the header row only and a count of
  0. A database error is a 503, never an empty file.
  """
  try:
    trades = await trades_repo.list_all_by_account(
      account.account_id,
      market=account.market,
      gateway=account.gateway,
      telegram_user_id=telegram_user_id,
    )
  except Exception as exc:
    log.exception("Trade export failed account_id=%s: %s", account.account_id, exc)
    raise HTTPException(
      status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
      detail="The trades could not be read",
    ) from exc

  # Years of trades take a moment to write out, and signals share this event loop.
  content = await asyncio.to_thread(render_trades_csv, trades)
  log.info("Trades exported account_id=%s count=%d", account.account_id, len(trades))
  return Response(
    content=content,
    media_type="text/csv; charset=utf-8",
    headers={
      "Content-Disposition": f'attachment; filename="{export_filename(account)}"',
      "X-Trade-Count": str(len(trades)),
    },
  )


@router.get(
  "/{telegram_user_id}/positions",
  summary="List currently open positions for the caller's linked account",
  response_model=OpenPositionsResponse,
  responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
)
async def list_open_positions(
  telegram_user_id: int,
  account: Account = Depends(get_linked_account),
  trades_repo: TradeRepository = Depends(get_trade_repository),
) -> OpenPositionsResponse:
  trades = await trades_repo.list_open_by_account(
    account.account_id,
    market=account.market,
    gateway=account.gateway,
    telegram_user_id=telegram_user_id,
  )
  return OpenPositionsResponse(
    count=len(trades), data=[TradeResponse.model_validate(t) for t in trades]
  )


# ── Single-trade endpoints (the live trade card's buttons) ───────
# Keyed by the trade's own id and authorised against every account the
# caller is linked to, so a card stays actionable regardless of which
# account happens to be active when its buttons are tapped.


@router.get(
  "/{telegram_user_id}/trades/{trade_id}",
  summary="Get one trade the caller owns",
  response_model=TradeResponse,
  responses={**AUTH_RESPONSES, **NO_SUCH_TRADE_RESPONSE},
)
async def get_trade(trade: Trade = Depends(get_own_trade)) -> TradeResponse:
  return TradeResponse.model_validate(trade)


@router.post(
  "/{telegram_user_id}/trades/{trade_id}/exit",
  summary="Close one specific trade from its card",
  response_model=CommandResultResponse,
  responses={
    **AUTH_RESPONSES,
    **NO_SUCH_TRADE_RESPONSE,
    409: {"description": "The trade is already closed."},
  },
)
async def exit_trade(
  trade: Trade = Depends(get_own_trade),
  publisher: SignalPublisher = Depends(get_publisher),
  broadcaster: SignalBroadcaster = Depends(get_signal_broadcaster),
) -> CommandResultResponse:
  """Publish a FLAT scoped to this trade's strategy and symbol.

  FLAT is the only close directive the workers understand, and it takes a
  scope rather than a position id — so the narrowest close available is
  "this account, this strategy, this symbol", which is the trade itself
  unless the same strategy holds two positions on one symbol. This trade's
  own ``ref_id`` — the worker's own unique column, so it stays correct even
  for a position the worker opened by hand — rides along too, letting a
  worker that understands it narrow the close to this exact position
  instead of matching every open position on that scope. Closing an
  already-terminal trade is refused rather than published: the FLAT would
  be a no-op at best, and could close a *newer* position on the same symbol
  at worst.
  """
  if is_terminal(trade):
    raise HTTPException(
      status_code=status.HTTP_409_CONFLICT,
      detail="Trade is already closed",
    )

  flatted_at = datetime.now(timezone.utc)
  await publisher.publish_admin_signal(
    action=AdminActionEnum.FLAT,
    timestamp=flatted_at,
    strategy=trade.strategy,
    symbol=trade.symbol,
    account_id=trade.account_id,
    market=trade.market,
    gateway=trade.gateway,
    ref_id=trade.ref_id,
  )
  await broadcaster.record_admin_flat(
    timestamp=flatted_at,
    strategy=trade.strategy,
    symbol=trade.symbol,
    account_id=trade.account_id,
    market=trade.market,
    gateway=trade.gateway,
    # Exit closes one position: never a sibling cycle on the same scope.
    single_cycle=True,
  )
  scope = command_scope(trade.account_id, strategy=trade.strategy, symbol=trade.symbol)
  log.info(
    "Telegram trade exit published trade_id=%s scope=%s ref_id=%s",
    trade.id,
    scope,
    trade.ref_id,
  )
  return CommandResultResponse(action=AdminActionEnum.FLAT.value, scope=scope)
