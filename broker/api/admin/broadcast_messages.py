"""Signal messages in the broadcast chats: count, collapse and look one up."""

from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, status

from broker.logger import get_logger
from broker.openapi import AUTH_RESPONSES
from broker.providers import get_broadcast_cleaner, get_signal_lookup
from broker.schemas.admin_schema import (
  BroadcastCleanRequest,
  BroadcastCleanRunResponse,
  BroadcastMessagesResponse,
  BroadcastSignalChatResponse,
  BroadcastSignalResponse,
  TelegramMessageCountResponse,
)
from broker.schemas.core import BroadcastAudienceEnum
from broker.services.broadcast_clean_service import (
  BroadcastCleanService,
  CleanInProgressError,
  CleanUnavailableError,
)
from broker.services.signal_lookup_service import SignalLookupService

log = get_logger(__name__)

router = APIRouter()


@router.get(
  "/broadcast-messages",
  tags=["broadcast"],
  summary="Signal messages still showing in full on Telegram",
  description=(
    "How many signal messages still show a whole trade in the public broadcast "
    "chats, per clean scope, and how the latest clean run is doing. The private "
    "chats are never collapsed, so they are not counted."
  ),
  response_model=BroadcastMessagesResponse,
  responses={
    **AUTH_RESPONSES,
    503: {"description": "The messages could not be counted."},
  },
)
async def get_broadcast_messages(
  cleaner: BroadcastCleanService = Depends(get_broadcast_cleaner),
) -> BroadcastMessagesResponse:
  # Taken before the counting, not after: a cycle broadcast while the query
  # runs is newer than the stamp, and a clean bounded by it leaves that cycle
  # alone rather than collapsing a message nobody was shown.
  counted_at = datetime.now(timezone.utc)
  try:
    counts = await cleaner.counts()
  except Exception as exc:
    log.exception("Failed to count the broadcast messages on Telegram: %s", exc)
    raise HTTPException(
      status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
      detail="Failed to count the broadcast messages",
    ) from exc
  run = cleaner.latest_run
  return BroadcastMessagesResponse(
    counted_at=counted_at,
    trades_per_run=cleaner.trades_per_run,
    scopes={
      scope: TelegramMessageCountResponse.model_validate(count)
      for scope, count in counts.items()
    },
    run=BroadcastCleanRunResponse.model_validate(run) if run else None,
  )


@router.post(
  "/broadcast-messages/clean",
  tags=["broadcast"],
  summary="Cut signal messages down to one line",
  description=(
    "Start cutting the signal messages still in the **public** broadcast chats "
    "down to the single line `[CLOSED]Signal: <uxid>`, for closed trades "
    "(CLOSED) or for every trade (ALL, which reaches the running ones too). The "
    "private chats are never touched — they keep the whole trade. The messages "
    "are edited, not deleted — Telegram refuses a bot's delete 48 hours after a "
    "message was posted, which is most of what a clean covers. "
    "**The body cannot be restored** in the chat, and nothing more is posted "
    "about a trade a clean has covered. The edit removes charts from Rich "
    "Messages. Legacy photos keep their pictures with a one-line caption. "
    "The public reply notices of the cleaned trades are deleted when the run "
    "ends, unless they are over 48 hours old or `public-reply-ttl` is 0.\n\n"
    "One run takes at most `trades_per_run` trades, the oldest first, and "
    "answers `capped` when it left some out.\n\n"
    "Answers as soon as the run has started; follow it with "
    "`GET /admin/broadcast-messages`. Pass that endpoint's `counted_at` as "
    "`created_before` to cover exactly what was counted there."
  ),
  status_code=status.HTTP_202_ACCEPTED,
  response_model=BroadcastCleanRunResponse,
  responses={
    **AUTH_RESPONSES,
    409: {"description": "A run is already in progress, or Telegram is switched off."},
    503: {"description": "The messages to collapse could not be listed."},
  },
)
async def clean_broadcast_messages(
  body: BroadcastCleanRequest,
  cleaner: BroadcastCleanService = Depends(get_broadcast_cleaner),
) -> BroadcastCleanRunResponse:
  try:
    run = await cleaner.start_clean(
      body.scope, created_before=body.created_before, limit=body.limit
    )
  except CleanInProgressError as exc:
    raise HTTPException(
      status_code=status.HTTP_409_CONFLICT,
      detail="A clean run is already in progress",
    ) from exc
  except CleanUnavailableError as exc:
    raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
  except Exception as exc:
    log.exception("Failed to start a broadcast clean run: %s", exc)
    raise HTTPException(
      status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
      detail="Failed to list the broadcast messages",
    ) from exc
  return BroadcastCleanRunResponse.model_validate(run)


@router.get(
  "/broadcast-messages/{signal_uxid}",
  tags=["broadcast"],
  summary="One trade, by the signal id its message carries",
  description=(
    "The trade behind a `signal_uxid` — the id every broadcast carries, and "
    "all that is left of a message collapsed to `[CLOSED]Signal: <uxid>`.\n\n"
    "Answers the private body, re-rendered whole from the trade's stored "
    "events however it ended and whatever its messages were cut down to, and "
    "one entry per chat it was broadcast to with a `t.me` link straight to "
    "that chat's copy. Nothing is posted and nothing is changed.\n\n"
    "The id is matched case-insensitively. Requires the `X-API-KEY` header."
  ),
  response_model=BroadcastSignalResponse,
  responses={
    **AUTH_RESPONSES,
    404: {"description": "No trade carries that signal id."},
    503: {"description": "The trade could not be looked up."},
  },
)
async def get_broadcast_signal(
  signal_uxid: str,
  lookup: SignalLookupService = Depends(get_signal_lookup),
) -> BroadcastSignalResponse:
  try:
    found = await lookup.find(signal_uxid)
  except Exception as exc:
    log.exception("Failed to look up signal_uxid=%s: %s", signal_uxid, exc)
    raise HTTPException(
      status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
      detail="Failed to look up the signal",
    ) from exc
  if found is None:
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND,
      detail=f"No broadcast found for signal {signal_uxid}",
    )
  cycle = found.cycle
  return BroadcastSignalResponse(
    signal_uxid=cycle.signal_uxid,
    symbol=cycle.symbol,
    strategy=cycle.strategy,
    timeframe=cycle.timeframe,
    status=cycle.status,
    latest_action=cycle.latest_action,
    created_at=getattr(cycle, "createdAt", None),
    expires_at=cycle.expires_at,
    cleaned_at=cycle.cleaned_at,
    expiry_enabled=found.expiry_enabled,
    body=found.body(BroadcastAudienceEnum.PRIVATE),
    chats=[BroadcastSignalChatResponse.model_validate(chat) for chat in found.chats],
  )
