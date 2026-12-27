from typing import Annotated

from fastapi import APIRouter, Depends, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_db
from app.errors import AppError
from app.models import UserRole
from app.schemas import (
    AcceptOfferResponse,
    RiderLocationRequest,
    RiderLocationResponse,
    RiderOffersResponse,
)
from app.security import AuthPrincipal, CurrentUserDep
from app.services.dispatch import accept_dispatch_offer, list_active_rider_offers
from app.services.locations import record_rider_location

router = APIRouter(prefix="/api/riders", tags=["riders"])
DbDep = Annotated[AsyncSession, Depends(get_db)]


def _authorize_rider(rider_id: str, user: AuthPrincipal) -> None:
    if user.role == UserRole.ADMIN:
        return
    if user.role == UserRole.RIDER and user.rider_id == rider_id:
        return
    raise AppError(
        code="FORBIDDEN",
        message="You are not authorized to act as this rider",
        status_code=status.HTTP_403_FORBIDDEN,
    )


@router.post("/{rider_id}/location", response_model=RiderLocationResponse)
async def update_rider_location(
    rider_id: str,
    payload: RiderLocationRequest,
    user: CurrentUserDep,
) -> RiderLocationResponse:
    """Ingest a 5-second rider GPS ping straight into Redis GEO (zero DB write)."""
    _authorize_rider(rider_id, user)
    notified = await record_rider_location(
        rider_id=rider_id,
        lat=payload.lat,
        lng=payload.lng,
        heading=payload.heading,
        speed_kmph=payload.speed_kmph,
    )
    return RiderLocationResponse(
        rider_id=rider_id,
        lat=payload.lat,
        lng=payload.lng,
        online=True,
        active_orders_notified=notified,
    )


@router.get("/{rider_id}/offers", response_model=RiderOffersResponse)
async def get_rider_offers(
    rider_id: str,
    user: CurrentUserDep,
    db: DbDep,
) -> RiderOffersResponse:
    """List currently active, unexpired dispatch offers for this rider."""
    _authorize_rider(rider_id, user)
    offers = await list_active_rider_offers(db, rider_id)
    return RiderOffersResponse(offers=offers)


@router.post("/{rider_id}/offers/{offer_id}/accept", response_model=AcceptOfferResponse)
async def accept_offer(
    rider_id: str,
    offer_id: str,
    user: CurrentUserDep,
    db: DbDep,
) -> AcceptOfferResponse:
    """Atomically accept a pending dispatch offer within the 30-second window."""
    _authorize_rider(rider_id, user)
    return await accept_dispatch_offer(db, rider_id=rider_id, offer_id=offer_id)
