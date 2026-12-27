import logging
from datetime import UTC, datetime, timedelta

from fastapi import status
from sqlalchemy import func, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.errors import AppError
from app.models import (
    DispatchJob,
    DispatchJobStatus,
    DispatchOffer,
    OfferStatus,
    Order,
    OrderStatus,
    OrderStatusEvent,
    Rider,
)
from app.schemas import AcceptOfferResponse, OfferSummary
from app.services.events import notify_dispatch_worker, publish_order_event
from app.services.geo import estimate_eta_minutes
from app.services.locations import (
    find_nearby_online_riders,
    get_rider_live_location,
    register_order_for_tracking,
)

logger = logging.getLogger(__name__)


def utcnow() -> datetime:
    return datetime.now(UTC)


async def _ensure_pending_dispatch_job(db: AsyncSession, order_id: str, now: datetime) -> bool:
    """Enqueue a PENDING dispatch job if the order doesn't already have an active one."""
    existing = await db.execute(
        select(DispatchJob.id).where(
            DispatchJob.order_id == order_id,
            DispatchJob.status.in_(
                [DispatchJobStatus.PENDING.value, DispatchJobStatus.PROCESSING.value]
            ),
        )
    )
    if existing.scalar_one_or_none() is not None:
        return False

    try:
        async with db.begin_nested():
            db.add(
                DispatchJob(
                    order_id=order_id,
                    status=DispatchJobStatus.PENDING.value,
                    attempts=0,
                    run_at=now,
                    created_at=now,
                    updated_at=now,
                )
            )
            await db.flush()
        return True
    except IntegrityError:
        return False


async def claim_dispatch_jobs(
    db: AsyncSession, batch_size: int | None = None
) -> list[tuple[str, str, int]]:
    """Atomically claim pending dispatch jobs using FOR UPDATE SKIP LOCKED."""
    settings = get_settings()
    limit = batch_size or settings.dispatch_batch_size
    now = utcnow()

    stmt = text(
        """
        UPDATE dispatch_jobs
        SET status = :processing,
            attempts = attempts + 1,
            updated_at = :now
        WHERE id IN (
            SELECT id
            FROM dispatch_jobs
            WHERE status = :pending
              AND run_at <= :now
            ORDER BY run_at ASC
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
        )
        RETURNING id, order_id, attempts
        """
    )
    result = await db.execute(
        stmt,
        {
            "processing": DispatchJobStatus.PROCESSING.value,
            "pending": DispatchJobStatus.PENDING.value,
            "now": now,
            "limit": limit,
        },
    )
    rows = [(str(r.id), str(r.order_id), int(r.attempts)) for r in result.fetchall()]
    await db.commit()
    return rows


async def process_dispatch_job(
    db: AsyncSession, *, job_id: str, order_id: str, attempts: int
) -> str:
    """Offer a READY unassigned order to the nearest eligible online rider.

    Returns a short outcome string: 'offered', 'requeued', or 'completed'.
    """
    settings = get_settings()
    now = utcnow()

    order_res = await db.execute(select(Order).where(Order.id == order_id))
    order = order_res.scalar_one_or_none()
    if order is None or order.status != OrderStatus.READY.value or order.rider_id is not None:
        await db.execute(
            update(DispatchJob)
            .where(DispatchJob.id == job_id)
            .values(status=DispatchJobStatus.COMPLETED.value, updated_at=now)
        )
        await db.commit()
        return "completed"

    # If a valid non-expired PENDING offer already exists, wait for accept or timeout.
    active_offer_res = await db.execute(
        select(DispatchOffer.id).where(
            DispatchOffer.order_id == order_id,
            DispatchOffer.status == OfferStatus.PENDING.value,
            DispatchOffer.expires_at > now,
        )
    )
    if active_offer_res.scalar_one_or_none() is not None:
        await db.execute(
            update(DispatchJob)
            .where(DispatchJob.id == job_id)
            .values(status=DispatchJobStatus.COMPLETED.value, updated_at=now)
        )
        await db.commit()
        return "completed"

    # Exclude riders who already declined or timed out on this order (reset periodically
    # so orders aren't permanently stranded if all nearby riders previously missed).
    excluded_ids: set[str] = set()
    if attempts % 4 != 0:
        prev_res = await db.execute(
            select(DispatchOffer.rider_id).where(
                DispatchOffer.order_id == order_id,
                DispatchOffer.status.in_([OfferStatus.EXPIRED.value, OfferStatus.REJECTED.value]),
            )
        )
        excluded_ids = {str(rid) for rid in prev_res.scalars().all()}

    nearby = await find_nearby_online_riders(
        lat=order.pickup_lat,
        lng=order.pickup_lng,
        radius_km=settings.dispatch_radius_km,
        count=40,
        exclude_ids=excluded_ids,
    )

    chosen_rider_id: str | None = None
    chosen_dist_km: float = 0.0

    if nearby:
        candidate_ids = [r.rider_id for r in nearby]
        # Filter to riders authoritatively below capacity, accounting for active
        # unexpired PENDING offers so a burst of 300 orders spreads across free
        # riders instead of piling onto the single closest rider.
        pending_sub = (
            select(
                DispatchOffer.rider_id.label("rider_id"),
                func.count(DispatchOffer.id).label("pending_cnt"),
            )
            .where(
                DispatchOffer.status == OfferStatus.PENDING.value,
                DispatchOffer.expires_at > now,
                DispatchOffer.rider_id.in_(candidate_ids),
            )
            .group_by(DispatchOffer.rider_id)
            .subquery()
        )
        elig_res = await db.execute(
            select(Rider.id)
            .outerjoin(pending_sub, Rider.id == pending_sub.c.rider_id)
            .where(
                Rider.id.in_(candidate_ids),
                Rider.active_orders < Rider.capacity,
                (Rider.active_orders + func.coalesce(pending_sub.c.pending_cnt, 0))
                < Rider.capacity,
            )
        )
        eligible_set = {str(rid) for rid in elig_res.scalars().all()}
        for candidate in nearby:
            if candidate.rider_id in eligible_set:
                chosen_rider_id = candidate.rider_id
                chosen_dist_km = candidate.distance_km
                break

    if chosen_rider_id is None:
        backoff = min(1.0 + (attempts * 0.5), 5.0)
        await db.execute(
            update(DispatchJob)
            .where(DispatchJob.id == job_id)
            .values(
                status=DispatchJobStatus.PENDING.value,
                run_at=now + timedelta(seconds=backoff),
                last_error="No eligible online rider within radius",
                updated_at=now,
            )
        )
        await db.commit()
        return "requeued"

    expires_at = now + timedelta(seconds=settings.offer_timeout_seconds)
    offer = DispatchOffer(
        order_id=order.id,
        rider_id=chosen_rider_id,
        status=OfferStatus.PENDING.value,
        distance_km=chosen_dist_km,
        offered_at=now,
        expires_at=expires_at,
    )
    db.add(offer)
    await db.execute(
        update(DispatchJob)
        .where(DispatchJob.id == job_id)
        .values(status=DispatchJobStatus.COMPLETED.value, last_error=None, updated_at=now)
    )
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        return "completed"

    await publish_order_event(
        order_id=order.id,
        event_type="offer_created",
        payload={
            "order_id": order.id,
            "rider_id": chosen_rider_id,
            "offer_id": offer.id,
            "distance_km": chosen_dist_km,
            "expires_at": expires_at.isoformat(),
            "ts": now.timestamp(),
        },
    )
    return "offered"


async def list_active_rider_offers(db: AsyncSession, rider_id: str) -> list[OfferSummary]:
    """Return all currently active, unexpired PENDING offers for a rider."""
    now = utcnow()
    result = await db.execute(
        select(DispatchOffer)
        .where(
            DispatchOffer.rider_id == rider_id,
            DispatchOffer.status == OfferStatus.PENDING.value,
            DispatchOffer.expires_at > now,
        )
        .order_by(DispatchOffer.offered_at.asc())
    )
    offers = result.scalars().all()
    return [
        OfferSummary(
            offer_id=offer.id,
            order_id=offer.order_id,
            distance_km=offer.distance_km,
            expires_at=offer.expires_at,
        )
        for offer in offers
    ]


async def accept_dispatch_offer(
    db: AsyncSession, *, rider_id: str, offer_id: str
) -> AcceptOfferResponse:
    """Atomically accept an offer with strict deadlock-free row locking.

    Lock order: Order -> Rider -> DispatchOffer.
    Guards against:
      1. Parallel double-assignment (order.rider_id IS NULL + partial unique index)
      2. Rider over-capacity (active_orders < capacity + CHECK constraint)
      3. Late accept after 30s timeout (expires_at > now check, re-queues order)
    """
    now = utcnow()

    # Unlocked lookup to resolve order_id before acquiring locks in fixed order.
    lookup_res = await db.execute(
        select(DispatchOffer.id, DispatchOffer.order_id, DispatchOffer.rider_id).where(
            DispatchOffer.id == offer_id
        )
    )
    lookup = lookup_res.one_or_none()
    if lookup is None:
        raise AppError(
            code="OFFER_NOT_FOUND",
            message=f"Offer '{offer_id}' not found",
            status_code=status.HTTP_404_NOT_FOUND,
        )
    if str(lookup.rider_id) != rider_id:
        raise AppError(
            code="FORBIDDEN",
            message="This offer does not belong to the specified rider",
            status_code=status.HTTP_403_FORBIDDEN,
        )

    order_id = str(lookup.order_id)

    # Fixed lock order prevents deadlocks under high contention.
    order_res = await db.execute(select(Order).where(Order.id == order_id).with_for_update())
    order = order_res.scalar_one_or_none()
    if order is None:
        raise AppError(
            code="ORDER_NOT_FOUND",
            message="Order for this offer no longer exists",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    rider_res = await db.execute(select(Rider).where(Rider.id == rider_id).with_for_update())
    rider = rider_res.scalar_one_or_none()
    if rider is None:
        raise AppError(
            code="RIDER_NOT_FOUND",
            message=f"Rider '{rider_id}' not found",
            status_code=status.HTTP_404_NOT_FOUND,
        )

    offer_res = await db.execute(
        select(DispatchOffer).where(DispatchOffer.id == offer_id).with_for_update()
    )
    offer = offer_res.scalar_one()

    # Idempotent retry: same rider re-submitting an already-accepted offer.
    if offer.status == OfferStatus.ACCEPTED.value and order.rider_id == rider_id:
        return AcceptOfferResponse(
            offer_id=offer.id,
            order_id=order.id,
            rider_id=rider.id,
            status=OfferStatus.ACCEPTED.value,
            active_orders=rider.active_orders,
            capacity=rider.capacity,
        )

    if offer.status != OfferStatus.PENDING.value:
        code = "OFFER_EXPIRED" if offer.status == OfferStatus.EXPIRED.value else "OFFER_NOT_ACTIVE"
        raise AppError(
            code=code,
            message=f"Offer is no longer pending (current status: {offer.status})",
            status_code=status.HTTP_409_CONFLICT,
            details={"offer_status": offer.status},
        )

    # Late-accept check: even if the reaper hasn't swept yet, reject immediately.
    if offer.expires_at <= now:
        offer.status = OfferStatus.EXPIRED.value
        offer.responded_at = now
        requeued = False
        if order.status == OrderStatus.READY.value and order.rider_id is None:
            requeued = await _ensure_pending_dispatch_job(db, order.id, now)
        await db.commit()
        if requeued:
            await notify_dispatch_worker()
        raise AppError(
            code="OFFER_EXPIRED",
            message="Offer expired after the 30-second acceptance window",
            status_code=status.HTTP_409_CONFLICT,
        )

    # Order already assigned or no longer READY.
    if order.status != OrderStatus.READY.value or order.rider_id is not None:
        offer.status = OfferStatus.SUPERSEDED.value
        offer.responded_at = now
        await db.commit()
        raise AppError(
            code="ORDER_ALREADY_ASSIGNED",
            message="Order has already been assigned to another rider or changed state",
            status_code=status.HTTP_409_CONFLICT,
        )

    # Authoritative capacity enforcement.
    if rider.active_orders >= rider.capacity:
        offer.status = OfferStatus.REJECTED.value
        offer.responded_at = now
        requeued = await _ensure_pending_dispatch_job(db, order.id, now)
        await db.commit()
        if requeued:
            await notify_dispatch_worker()
        raise AppError(
            code="RIDER_AT_CAPACITY",
            message=f"Rider is already at max capacity ({rider.active_orders}/{rider.capacity})",
            status_code=status.HTTP_409_CONFLICT,
            details={"active_orders": rider.active_orders, "capacity": rider.capacity},
        )

    # Atomic assignment commit.
    offer.status = OfferStatus.ACCEPTED.value
    offer.responded_at = now
    order.rider_id = rider.id
    order.updated_at = now
    rider.active_orders += 1

    await db.execute(
        update(DispatchOffer)
        .where(
            DispatchOffer.order_id == order.id,
            DispatchOffer.id != offer.id,
            DispatchOffer.status == OfferStatus.PENDING.value,
        )
        .values(status=OfferStatus.SUPERSEDED.value, responded_at=now)
    )
    await db.execute(
        update(DispatchJob)
        .where(
            DispatchJob.order_id == order.id,
            DispatchJob.status.in_(
                [DispatchJobStatus.PENDING.value, DispatchJobStatus.PROCESSING.value]
            ),
        )
        .values(status=DispatchJobStatus.COMPLETED.value, last_error=None, updated_at=now)
    )
    db.add(
        OrderStatusEvent(
            order_id=order.id,
            from_status=order.status,
            to_status=order.status,
            actor_id=rider.id,
            actor_role="rider",
            note=f"Offer {offer.id} accepted; rider {rider.id} assigned",
            created_at=now,
        )
    )

    try:
        await db.commit()
    except IntegrityError as exc:
        await db.rollback()
        raise AppError(
            code="ORDER_ALREADY_ASSIGNED",
            message="Order assignment conflicted with a concurrent transaction",
            status_code=status.HTTP_409_CONFLICT,
        ) from exc

    # Post-commit: enable zero-DB location fan-out and push live SSE update.
    await register_order_for_tracking(
        order_id=order.id,
        status=order.status,
        pickup_lat=order.pickup_lat,
        pickup_lng=order.pickup_lng,
        dropoff_lat=order.dropoff_lat,
        dropoff_lng=order.dropoff_lng,
        rider_id=rider.id,
    )
    live = await get_rider_live_location(rider.id)
    eta = estimate_eta_minutes(
        order_status=order.status,
        pickup_lat=order.pickup_lat,
        pickup_lng=order.pickup_lng,
        dropoff_lat=order.dropoff_lat,
        dropoff_lng=order.dropoff_lng,
        rider_lat=live["lat"] if live else None,
        rider_lng=live["lng"] if live else None,
        speed_kmph=live["speed_kmph"] if live else None,
    )
    await publish_order_event(
        order_id=order.id,
        event_type="assigned",
        payload={
            "order_id": order.id,
            "rider_id": rider.id,
            "status": order.status,
            "eta_minutes": eta,
            "lat": live["lat"] if live else None,
            "lng": live["lng"] if live else None,
            "ts": now.timestamp(),
        },
    )

    return AcceptOfferResponse(
        offer_id=offer.id,
        order_id=order.id,
        rider_id=rider.id,
        status=OfferStatus.ACCEPTED.value,
        active_orders=rider.active_orders,
        capacity=rider.capacity,
    )


async def expire_stale_offers(db: AsyncSession) -> int:
    """Expire PENDING offers older than 30s and re-queue their orders for dispatch."""
    now = utcnow()
    stmt = text(
        """
        UPDATE dispatch_offers
        SET status = :expired,
            responded_at = :now
        WHERE id IN (
            SELECT id
            FROM dispatch_offers
            WHERE status = :pending
              AND expires_at <= :now
            ORDER BY expires_at ASC
            LIMIT 100
            FOR UPDATE SKIP LOCKED
        )
        RETURNING id, order_id, rider_id
        """
    )
    result = await db.execute(
        stmt,
        {
            "expired": OfferStatus.EXPIRED.value,
            "pending": OfferStatus.PENDING.value,
            "now": now,
        },
    )
    expired_rows = result.fetchall()
    if not expired_rows:
        await db.commit()
        return 0

    requeued_count = 0
    order_ids = {str(r.order_id) for r in expired_rows}
    orders_res = await db.execute(
        select(Order.id).where(
            Order.id.in_(order_ids),
            Order.status == OrderStatus.READY.value,
            Order.rider_id.is_(None),
        )
    )
    ready_unassigned = {str(oid) for oid in orders_res.scalars().all()}
    for oid in ready_unassigned:
        if await _ensure_pending_dispatch_job(db, oid, now):
            requeued_count += 1

    await db.commit()

    if requeued_count > 0:
        await notify_dispatch_worker()

    return len(expired_rows)
