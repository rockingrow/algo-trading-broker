"""Look one trade up by the signal id its broadcast carries."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, status

from broker.api.telegram.dependencies import NOT_LINKED_RESPONSE, get_linked_account
from broker.db.models import Account
from broker.logger import get_logger
from broker.openapi import AUTH_RESPONSES
from broker.providers import get_signal_lookup
from broker.schemas.core import BroadcastAudienceEnum
from broker.schemas.telegram_schema import SignalResponse
from broker.services.signal_lookup_service import SignalLookupService

log = get_logger(__name__)

router = APIRouter()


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
    404: {"description": "No trade carries that signal id, or the user is not linked."},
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
