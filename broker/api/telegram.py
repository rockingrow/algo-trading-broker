"""
broker/api/telegram.py
──────────────────────
HTTP surface consumed by the Telegram bot service (``/v1/telegram/*``).

These endpoints are the first slice of the future "User APIs". They are all
guarded by ``ensure_api_key`` because the only caller is the trusted bot
service: the end-user's identity is the ``telegram_user_id`` taken from a
verified Telegram update and passed through by the bot — it is never derived
from user-typed text.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timezone
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status

from broker.constants import (
  ACCOUNT_SETTING_MAX_OPEN_ORDERS,
  BROADCAST_QUERY_PAGE_SIZE,
  ACCOUNT_SETTING_SIGNAL_BLOCKED,
  MAX_OPEN_ORDERS_KEY,
)
from broker.db.models import Account, Trade
from broker.helpers.trade_card import is_terminal
from broker.interfaces import (
  AccountRepository,
  BroadcastReplyRepository,
  SettingRepository,
  SignalBroadcaster,
  SignalPublisher,
  TradeBroadcastRepository,
  TradeRepository,
)
from broker.logger import get_logger
from broker.openapi import AUTH_RESPONSES
from broker.providers import (
  get_account_repository,
  get_broadcast_reply_policy,
  get_broadcast_reply_repository,
  get_publisher,
  get_setting_repository,
  get_signal_broadcaster,
  get_signal_lookup,
  get_trade_broadcast_repository,
  get_trade_repository,
)
from broker.schemas.core import BroadcastAudienceEnum
from broker.schemas.publisher_schema import AdminActionEnum
from broker.schemas.broadcast_query_schema import BroadcastQuery
from broker.services.broadcast_reply_policy import BroadcastReplyPolicy
from broker.services.signal_lookup_service import SignalLookupService
from broker.services.account_settings_service import (
  parse_account_settings,
  parse_global_max_open_orders,
  push_worker_settings_update,
  resolve_account_settings,
)
from broker.schemas.telegram_schema import (
  BroadcastBulkSubscriptionResponse,
  BroadcastQueryRequest,
  BroadcastQueryResponse,
  BroadcastSubscriptionResponse,
  CommandResultResponse,
  FlatCommandRequest,
  LinkedAccountResponse,
  LinkRequest,
  MaxOpenOrdersRequest,
  MaxOpenOrdersResponse,
  OpenPositionsResponse,
  PreventCommandRequest,
  SignalResponse,
  SwitchAccountRequest,
)
from broker.schemas.trade_schema import PageMeta, TradeListResponse, TradeResponse
from broker.security.ensure_api_key import ensure_api_key

log = get_logger(__name__)

NOT_LINKED_RESPONSE = {404: {"description": "No account linked to this Telegram user."}}
NO_SUCH_TRADE_RESPONSE = {
  404: {
    "description": "No such trade, or it belongs to an account you aren't linked to."
  }
}


async def get_linked_account(
  telegram_user_id: int,
  account_repo: AccountRepository = Depends(get_account_repository),
) -> Account:
  """Resolve the *active* account for ``telegram_user_id`` or raise 404.

  A Telegram user may have several linked accounts; single-account endpoints
  (trades, flat, prevent, unlink, status) all act on whichever one is
  currently active — see ``AccountRepository.get_active_account``.
  """
  account = await account_repo.get_active_account(telegram_user_id)
  if account is None:
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND,
      detail="No account linked to this Telegram user",
    )
  return account


async def get_own_trade(
  telegram_user_id: int,
  trade_id: uuid.UUID,
  trades_repo: TradeRepository = Depends(get_trade_repository),
) -> Trade:
  """Resolve a trade the caller is entitled to act on, or raise 404.

  Unlike :func:`get_linked_account`, this checks the trade against *every*
  account the user is linked to rather than the active one: a trade card sits
  in the chat long after its owner has switched accounts, and its buttons must
  keep working.
  """
  trade = await trades_repo.get_for_telegram_user(trade_id, telegram_user_id)
  if trade is None:
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND,
      detail="Trade not found",
    )
  return trade


def _scope(account_id: str, *, strategy: str | None, symbol: str | None) -> str:
  parts = [
    f"strategy={strategy}" if strategy else None,
    f"symbol={symbol}" if symbol else None,
    f"account={account_id}",
  ]
  return ", ".join(p for p in parts if p)


def get_telegram_router() -> APIRouter:
  router = APIRouter(
    dependencies=[Depends(ensure_api_key)],
    tags=["telegram"],
  )

  @router.post(
    "/link",
    summary="Link a Telegram user to an account via its link token",
    response_model=LinkedAccountResponse,
    responses={**AUTH_RESPONSES, 404: {"description": "Invalid link token."}},
  )
  async def link_account(
    body: LinkRequest,
    account_repo: AccountRepository = Depends(get_account_repository),
  ) -> LinkedAccountResponse:
    account = await account_repo.link_telegram(body.token, body.telegram_user_id)
    if account is None:
      raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail="Invalid link token",
      )
    active = await account_repo.get_active_account(body.telegram_user_id)
    resp = LinkedAccountResponse.model_validate(account)
    resp.is_active = active is not None and active.id == account.id
    return resp

  @router.get(
    "/{telegram_user_id}",
    summary="Get the account currently active for a Telegram user",
    response_model=LinkedAccountResponse,
    responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
  )
  async def get_account(
    account: Account = Depends(get_linked_account),
  ) -> LinkedAccountResponse:
    resp = LinkedAccountResponse.model_validate(account)
    resp.is_active = True
    return resp

  @router.get(
    "/{telegram_user_id}/accounts",
    summary="List every account linked to a Telegram user",
    response_model=list[LinkedAccountResponse],
    responses=AUTH_RESPONSES,
  )
  async def list_accounts(
    telegram_user_id: int,
    account_repo: AccountRepository = Depends(get_account_repository),
  ) -> list[LinkedAccountResponse]:
    accounts, active = await asyncio.gather(
      account_repo.list_by_telegram_user_id(telegram_user_id),
      account_repo.get_active_account(telegram_user_id),
    )
    result: list[LinkedAccountResponse] = []
    for a in accounts:
      resp = LinkedAccountResponse.model_validate(a)
      resp.is_active = active is not None and active.id == a.id
      result.append(resp)
    return result

  @router.post(
    "/{telegram_user_id}/active-account",
    summary="Switch which of a Telegram user's linked accounts is active",
    response_model=LinkedAccountResponse,
    responses={
      **AUTH_RESPONSES,
      404: {"description": "Account not found or not linked to this Telegram user."},
    },
  )
  async def set_active_account(
    telegram_user_id: int,
    body: SwitchAccountRequest,
    account_repo: AccountRepository = Depends(get_account_repository),
  ) -> LinkedAccountResponse:
    account = await account_repo.set_active_account(telegram_user_id, body.account_id)
    if account is None:
      raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail="Account not found or not linked to this Telegram user",
      )
    resp = LinkedAccountResponse.model_validate(account)
    resp.is_active = True
    return resp

  @router.post(
    "/{telegram_user_id}/unlink",
    summary="Unlink a Telegram user from their account",
    responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
  )
  async def unlink_account(
    telegram_user_id: int,
    account_repo: AccountRepository = Depends(get_account_repository),
  ) -> dict[str, str]:
    ok = await account_repo.unlink_telegram(telegram_user_id)
    if not ok:
      raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail="No account linked to this Telegram user",
      )
    return {"status": "unlinked"}

  @router.get(
    "/{telegram_user_id}/signals/{signal_uxid}",
    summary="Show one trade back, by the signal id its message carries",
    description=(
      "The trade behind a `signal_uxid` — the id every broadcast carries, and "
      "all that is left of a message collapsed to `[CLOSED]Signal: <uxid>`.\n\n"
      "Answers the **public** body, re-rendered from the trade's stored events "
      "however it ended: the position block and the whole action timeline, the "
      "same content the broadcast channel was given. Nothing is posted and "
      "nothing is changed.\n\n"
      "The caller must be a linked Telegram user; the trade itself is not "
      "scoped to their account, because a broadcast is not either — it goes to "
      "the channel, and the id was read off a message anyone there can see. A "
      "trade that was never broadcast to a public chat answers 404 all the "
      "same: with no public channel configured a trade is the operator's "
      "alone, and knowing its id is not a reason to be given it.\n\n"
      "The id is matched case-insensitively."
    ),
    response_model=SignalResponse,
    responses={
      **AUTH_RESPONSES,
      **NOT_LINKED_RESPONSE,
      404: {
        "description": "No trade carries that signal id, or the user is not linked."
      },
      503: {"description": "The trade could not be looked up."},
    },
  )
  async def get_signal(
    signal_uxid: str,
    account: Account = Depends(get_linked_account),
    lookup: SignalLookupService = Depends(get_signal_lookup),
  ) -> SignalResponse:
    try:
      found = await lookup.find(signal_uxid)
    except Exception as exc:
      log.exception("Failed to look up signal_uxid=%s: %s", signal_uxid, exc)
      raise HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Failed to look up the signal",
      ) from exc
    if found is None or not found.reached_a_public_chat():
      # The same answer either way, deliberately: which ids exist is not
      # something this endpoint tells a caller it will not answer for.
      raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=f"No broadcast found for signal {signal_uxid}",
      )
    cycle = found.cycle
    return SignalResponse(
      signal_uxid=cycle.signal_uxid,
      symbol=cycle.symbol,
      timeframe=cycle.timeframe,
      status=str(getattr(cycle.status, "value", cycle.status)),
      latest_action=str(getattr(cycle.latest_action, "value", cycle.latest_action)),
      body=found.body(BroadcastAudienceEnum.PUBLIC),
    )

  @router.post(
    "/broadcast/queries",
    summary="Queue a reader's question asked by mentioning the bot",
    description=(
      "A reader who mentions the bot under a broadcast (`@bot signal <id>`, "
      "`@bot signals [SYMBOL]`) has their question **queued**, not answered on "
      "this request. The broker verifies it, publishes it on core NATS "
      "`BROADCAST_QUERY.<broadcast_chat_id>` and answers `200` with "
      "`queued=true`; one consumer "
      "drains the subject and posts the answer into the chat itself, using the "
      "bot-service token.\n\n"
      "Nothing here touches the database beyond the allow-list and the "
      "anti-spam row, which is the point: a burst of mentions must not compete "
      "for the connection pool the webhook path and the broadcast dispatcher "
      "share.\n\n"
      "**Two gates, in order.** The chat the mention arrived in must be in "
      "`broadcast_reply_chat_ids`, which also decides *which* broadcast it may "
      "be asked about — a reader cannot influence that. Then the asker must be "
      "inside their allowance; over it they are muted for minutes, then hours, "
      "then a day.\n\n"
      "A refused question answers `200` with `allowed=false` rather than `429`, "
      "so the bot can tell a muted reader apart from a broker that is itself "
      "rate-limiting it, and `notify` says whether to tell them."
    ),
    response_model=BroadcastQueryResponse,
    responses={
      **AUTH_RESPONSES,
      403: {"description": "This chat may not query the broadcast."},
      503: {"description": "The question could not be queued."},
    },
  )
  async def queue_broadcast_query(
    body: BroadcastQueryRequest,
    request: Request,
    policy: BroadcastReplyPolicy = Depends(get_broadcast_reply_policy),
    reply_repo: BroadcastReplyRepository = Depends(get_broadcast_reply_repository),
  ) -> BroadcastQueryResponse:
    try:
      scope = await policy.resolve(body.reply_chat_id)
    except Exception as exc:
      log.exception(
        "Failed to read the broadcast-reply allow-list for chat_id=%s: %s",
        body.reply_chat_id,
        exc,
      )
      raise HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Could not check whether this chat may query the broadcast",
      ) from exc
    if scope is None:
      raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail="This chat may not query the broadcast",
      )

    try:
      quota = await reply_repo.consume(
        broadcast_chat_id=scope.broadcast_chat_id,
        telegram_user_id=body.telegram_user_id,
      )
    except Exception as exc:
      # A gate that opens when it cannot be read is not a gate.
      log.exception(
        "Failed to apply the broadcast-reply allowance for telegram_user_id=%s: %s",
        body.telegram_user_id,
        exc,
      )
      raise HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Could not check the reply allowance",
      ) from exc

    if not quota.allowed:
      log.info(
        "broadcast query refused chat_id=%s telegram_user_id=%s level=%d",
        scope.broadcast_chat_id,
        body.telegram_user_id,
        quota.level,
      )
      return BroadcastQueryResponse(
        queued=False,
        allowed=False,
        level=quota.level,
        muted_until=quota.muted_until,
        notify=quota.notify,
      )

    query = BroadcastQuery(
      kind=body.kind,
      broadcast_chat_id=scope.broadcast_chat_id,
      reply_chat_id=body.reply_chat_id,
      reply_thread_id=body.reply_thread_id,
      reply_to_message_id=body.reply_to_message_id,
      telegram_user_id=body.telegram_user_id,
      signal_uxid=body.signal_uxid,
      symbol=body.symbol,
      offset=body.offset,
      limit=BROADCAST_QUERY_PAGE_SIZE,
      asked_at=datetime.now(timezone.utc),
      edit_message_id=body.edit_message_id,
    )
    publisher = getattr(request.app.state, "broadcast_query_publisher", None)
    if publisher is None or not await publisher.publish(query):
      raise HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Could not queue the question",
      )
    return BroadcastQueryResponse(queued=True, allowed=True)

  @router.get(
    "/{telegram_user_id}/trades",
    summary="List trades for the caller's linked account",
    response_model=TradeListResponse,
    responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
  )
  async def list_trades(
    limit: int = Query(20, ge=1, le=100),
    offset: int = Query(0, ge=0),
    order: Literal["asc", "desc"] = Query("desc"),
    order_by: Literal["updatedAt", "createdAt", "status", "symbol"] = Query(
      "updatedAt"
    ),
    account: Account = Depends(get_linked_account),
    trades_repo: TradeRepository = Depends(get_trade_repository),
  ) -> TradeListResponse:
    trades, total = await asyncio.gather(
      trades_repo.list_by_account(
        account.account_id, limit=limit, offset=offset, order=order, order_by=order_by
      ),
      trades_repo.count_by_account(account.account_id),
    )
    return TradeListResponse(
      data=[TradeResponse.model_validate(t) for t in trades],
      page=PageMeta(
        total=total, limit=limit, offset=offset, order=order, order_by=order_by
      ),
    )

  @router.get(
    "/{telegram_user_id}/positions",
    summary="List currently open positions for the caller's linked account",
    response_model=OpenPositionsResponse,
    responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
  )
  async def list_open_positions(
    account: Account = Depends(get_linked_account),
    trades_repo: TradeRepository = Depends(get_trade_repository),
  ) -> OpenPositionsResponse:
    trades = await trades_repo.list_open_by_account(account.account_id)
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
    scope = _scope(trade.account_id, strategy=trade.strategy, symbol=trade.symbol)
    log.info(
      "Telegram trade exit published trade_id=%s scope=%s ref_id=%s",
      trade.id,
      scope,
      trade.ref_id,
    )
    return CommandResultResponse(action=AdminActionEnum.FLAT.value, scope=scope)

  @router.post(
    "/{telegram_user_id}/commands/flat",
    summary="Flat (close) positions for the caller's account",
    response_model=CommandResultResponse,
    responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
  )
  async def flat(
    body: FlatCommandRequest,
    account: Account = Depends(get_linked_account),
    publisher: SignalPublisher = Depends(get_publisher),
    broadcaster: SignalBroadcaster = Depends(get_signal_broadcaster),
  ) -> CommandResultResponse:
    flatted_at = datetime.now(timezone.utc)
    await publisher.publish_admin_signal(
      action=AdminActionEnum.FLAT,
      timestamp=flatted_at,
      strategy=body.strategy,
      symbol=body.symbol,
      account_id=account.account_id,
      market=account.market,
      gateway=account.gateway,
    )
    await broadcaster.record_admin_flat(
      timestamp=flatted_at,
      strategy=body.strategy,
      symbol=body.symbol,
      account_id=account.account_id,
      market=account.market,
      gateway=account.gateway,
    )
    scope = _scope(account.account_id, strategy=body.strategy, symbol=body.symbol)
    log.info("Telegram FLAT published scope=%s", scope)
    return CommandResultResponse(action=AdminActionEnum.FLAT.value, scope=scope)

  @router.post(
    "/{telegram_user_id}/commands/prevent",
    summary="Block or allow new entries for the caller's account",
    response_model=CommandResultResponse,
    responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
  )
  async def prevent(
    body: PreventCommandRequest,
    account: Account = Depends(get_linked_account),
    publisher: SignalPublisher = Depends(get_publisher),
    account_repo: AccountRepository = Depends(get_account_repository),
  ) -> CommandResultResponse:
    action = (
      AdminActionEnum.BLOCK_SIGNAL if body.enabled else AdminActionEnum.ALLOW_SIGNAL
    )
    # Persist before publishing, not after. The ADMIN signal only reaches a
    # worker that is connected *right now*; ``accounts.settings`` is what the
    # WORKER_CONNECTED_ACK replays on every (re)connect, so it — not the
    # publish — is what makes the command stick. Doing it in this order means a
    # DB failure fails the command outright (nothing published, nothing half
    # applied), while a NATS failure still leaves the intent recorded for the
    # worker to pick up when it comes back.
    settings = await account_repo.update_settings(
      account.id, {ACCOUNT_SETTING_SIGNAL_BLOCKED: body.enabled}
    )
    if settings is None:
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to persist account settings",
      )

    await publisher.publish_admin_signal(
      action=action,
      timestamp=datetime.now(timezone.utc),
      account_id=account.account_id,
      market=account.market,
      gateway=account.gateway,
    )
    scope = _scope(account.account_id, strategy=None, symbol=None)
    log.info(
      "Telegram %s published scope=%s settings=%s", action.value, scope, settings
    )
    return CommandResultResponse(action=action.value, scope=scope, settings=settings)

  # ── Per-account settings ─────────────────────────────────────────
  # The owner's own copy of a setting the broker otherwise defaults globally.
  # Unlike /prevent — a directive that happens to be remembered — these are
  # plain stored values, so they live under /settings rather than /commands.

  @router.get(
    "/{telegram_user_id}/settings/max-open-orders",
    summary="Read the open-position cap for the caller's account",
    response_model=MaxOpenOrdersResponse,
    responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
  )
  async def get_max_open_orders(
    account: Account = Depends(get_linked_account),
    setting_repo: SettingRepository = Depends(get_setting_repository),
  ) -> MaxOpenOrdersResponse:
    """Return the cap this account's worker runs on, and where it came from.

    Reads the account row rather than the resolved block so it can tell the two
    apart: the bot needs to show whether the number is the owner's own or
    inherited, and whether there is an override to clear.
    """
    global_value = parse_global_max_open_orders(
      await setting_repo.get(MAX_OPEN_ORDERS_KEY)
    )
    own = parse_account_settings(account.settings, account.account_id).max_open_orders
    return MaxOpenOrdersResponse(
      max_open_orders=global_value if own is None else own,
      source="global" if own is None else "account",
      global_max_open_orders=global_value,
    )

  @router.post(
    "/{telegram_user_id}/settings/max-open-orders",
    summary="Set the open-position cap for the caller's account",
    response_model=MaxOpenOrdersResponse,
    responses={
      **AUTH_RESPONSES,
      **NOT_LINKED_RESPONSE,
      500: {"description": "Failed to persist account settings."},
    },
  )
  async def set_max_open_orders(
    body: MaxOpenOrdersRequest,
    account: Account = Depends(get_linked_account),
    account_repo: AccountRepository = Depends(get_account_repository),
    setting_repo: SettingRepository = Depends(get_setting_repository),
    publisher: SignalPublisher = Depends(get_publisher),
  ) -> MaxOpenOrdersResponse:
    """Store the owner's cap for this account and push it to their worker.

    Persist before publishing, for the same reason ``/prevent`` does: the stored
    value is what the WORKER_CONNECTED_ACK replays on every (re)connect, so it —
    not the push — is what makes the setting stick. A DB failure therefore fails
    the command outright, while a failed push leaves the value recorded for the
    worker's next handshake.

    ``max_open_orders: null`` writes the key back as null, which reads as "this
    account has no override" and hands it back to the global default. The blob
    is a JSONB merge, so the key stays present with a null value rather than
    being removed — both spell the same thing to
    :func:`resolve_account_settings`.
    """
    stored = await account_repo.update_settings(
      account.id, {ACCOUNT_SETTING_MAX_OPEN_ORDERS: body.max_open_orders}
    )
    if stored is None:
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to persist account settings",
      )

    global_value = parse_global_max_open_orders(
      await setting_repo.get(MAX_OPEN_ORDERS_KEY)
    )
    resolved = resolve_account_settings(
      parse_account_settings(stored, account.account_id),
      global_max_open_orders=global_value,
    )
    # The whole resolved block goes out, not just the field that changed: the
    # worker applies it through the same code path as the handshake, and that
    # path reads every setting it knows.
    await push_worker_settings_update(
      publisher,
      account_id=account.account_id,
      market=account.market,
      gateway=account.gateway,
      settings=resolved,
    )

    log.info(
      "Telegram max_open_orders account_id=%s -> %s (global=%s)",
      account.account_id,
      body.max_open_orders,
      global_value,
    )
    return MaxOpenOrdersResponse(
      max_open_orders=resolved.max_open_orders,
      source="global" if body.max_open_orders is None else "account",
      global_max_open_orders=global_value,
    )

  # ── Trade-card opt-in ────────────────────────────────────────────
  # A per-account preference: it follows the caller's *active* account (the one
  # ``/switch`` selects) exactly as ``/flat`` or ``/maxorders`` do, so a user
  # with accounts A and B can have cards on for A and off for B. That makes
  # these account-scoped like the rest — 404 when nothing is linked.
  #
  # ``…/subscribe-all`` and ``…/unsubscribe-all`` are the bulk form: one switch
  # over every account the caller holds, for a user who wants all of them on (or
  # off) without a ``/switch`` round per account. They need no active account,
  # only at least one link.

  def _subscription_response(
    account: Account, subscribed: bool
  ) -> BroadcastSubscriptionResponse:
    return BroadcastSubscriptionResponse(
      subscribed=subscribed,
      account_id=account.account_id,
      market=account.market,
      gateway=account.gateway,
    )

  @router.get(
    "/{telegram_user_id}/broadcast",
    summary="Whether live trade-card DMs are on for the caller's active account",
    response_model=BroadcastSubscriptionResponse,
    responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
  )
  async def get_broadcast_subscription(
    telegram_user_id: int,
    account: Account = Depends(get_linked_account),
    broadcast_repo: TradeBroadcastRepository = Depends(get_trade_broadcast_repository),
  ) -> BroadcastSubscriptionResponse:
    subscribed = await broadcast_repo.is_subscribed(telegram_user_id, account.id)
    return _subscription_response(account, subscribed)

  @router.post(
    "/{telegram_user_id}/broadcast/subscribe",
    summary="Opt in to live trade-card DMs for the caller's active account",
    response_model=BroadcastSubscriptionResponse,
    responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
  )
  async def subscribe_broadcast(
    telegram_user_id: int,
    account: Account = Depends(get_linked_account),
    broadcast_repo: TradeBroadcastRepository = Depends(get_trade_broadcast_repository),
  ) -> BroadcastSubscriptionResponse:
    ok = await broadcast_repo.subscribe(telegram_user_id, account.id)
    if not ok:
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to update broadcast subscription",
      )
    return _subscription_response(account, True)

  @router.post(
    "/{telegram_user_id}/broadcast/unsubscribe",
    summary="Opt out of live trade-card DMs for the caller's active account",
    response_model=BroadcastSubscriptionResponse,
    responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
  )
  async def unsubscribe_broadcast(
    telegram_user_id: int,
    account: Account = Depends(get_linked_account),
    broadcast_repo: TradeBroadcastRepository = Depends(get_trade_broadcast_repository),
  ) -> BroadcastSubscriptionResponse:
    ok = await broadcast_repo.unsubscribe(telegram_user_id, account.id)
    if not ok:
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to update broadcast subscription",
      )
    return _subscription_response(account, False)

  def _bulk_subscription_response(
    links: int | None, subscribed: bool
  ) -> BroadcastBulkSubscriptionResponse:
    """Map the repository's count to a response: ``None`` is a failed write
    (500), ``0`` means the caller holds no link at all (404)."""
    if links is None:
      raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to update broadcast subscription",
      )
    if links == 0:
      raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail="No account linked to this Telegram user",
      )
    return BroadcastBulkSubscriptionResponse(subscribed=subscribed, accounts=links)

  @router.post(
    "/{telegram_user_id}/broadcast/subscribe-all",
    summary="Opt in to live trade-card DMs for every account the caller holds",
    response_model=BroadcastBulkSubscriptionResponse,
    responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
  )
  async def subscribe_all_broadcast(
    telegram_user_id: int,
    broadcast_repo: TradeBroadcastRepository = Depends(get_trade_broadcast_repository),
  ) -> BroadcastBulkSubscriptionResponse:
    links = await broadcast_repo.subscribe_all(telegram_user_id)
    return _bulk_subscription_response(links, True)

  @router.post(
    "/{telegram_user_id}/broadcast/unsubscribe-all",
    summary="Opt out of live trade-card DMs for every account the caller holds",
    response_model=BroadcastBulkSubscriptionResponse,
    responses={**AUTH_RESPONSES, **NOT_LINKED_RESPONSE},
  )
  async def unsubscribe_all_broadcast(
    telegram_user_id: int,
    broadcast_repo: TradeBroadcastRepository = Depends(get_trade_broadcast_repository),
  ) -> BroadcastBulkSubscriptionResponse:
    links = await broadcast_repo.unsubscribe_all(telegram_user_id)
    return _bulk_subscription_response(links, False)

  return router
