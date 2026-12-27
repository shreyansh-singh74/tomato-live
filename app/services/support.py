import logging
import re
from datetime import UTC, datetime
from typing import Any

from google import genai
from google.genai import types
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.models import (
    DispatchOffer,
    OfferStatus,
    Order,
    OrderStatus,
    OrderStatusEvent,
    PaymentStatus,
    UserRole,
)
from app.schemas import OpsDelaySummaryResponse, SupportAskResponse, ToolCallTrace
from app.security import AuthPrincipal
from app.services.geo import estimate_eta_minutes
from app.services.locations import get_rider_live_location

logger = logging.getLogger(__name__)

_UUID_PATTERN = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)

_SYSTEM_PROMPT = (
    "You are Tomato Live's order support assistant. "
    "Answer questions ONLY using the facts returned by your tool calls. "
    "NEVER invent, guess, or assume an order status, ETA, rider assignment, or delay reason. "
    "If the order is not found or not accessible, clearly state that. "
    "Keep answers concise, clear, and helpful."
)


def _extract_order_id(question: str, explicit_order_id: str | None) -> str | None:
    if explicit_order_id and explicit_order_id.strip():
        return explicit_order_id.strip()
    match = _UUID_PATTERN.search(question)
    return match.group(0) if match else None


def _can_access_order(order: Order, user: AuthPrincipal) -> bool:
    if user.role == UserRole.ADMIN:
        return True
    if user.role == UserRole.CUSTOMER and order.customer_id == user.user_id:
        return True
    if user.role == UserRole.RESTAURANT and user.restaurant_id == order.restaurant_id:
        return True
    return bool(user.role == UserRole.RIDER and order.rider_id == user.rider_id)


def _minutes_since(dt: datetime | None, now: datetime) -> float | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return round(max(0.0, (now - dt).total_seconds() / 60.0), 1)


async def _tool_get_order_status(
    db: AsyncSession, user: AuthPrincipal, order_id: str
) -> dict[str, Any]:
    res = await db.execute(select(Order).where(Order.id == order_id))
    order = res.scalar_one_or_none()
    if order is None:
        return {"found": False, "error": "Order not found"}
    if not _can_access_order(order, user):
        return {"found": False, "error": "Access denied for this order"}
    return {
        "found": True,
        "order_id": order.id,
        "status": order.status,
        "payment_status": order.payment_status,
        "total": float(order.total),
        "rider_assigned": order.rider_id is not None,
        "rider_id": order.rider_id,
        "created_at": order.created_at.isoformat(),
        "accepted_at": order.accepted_at.isoformat() if order.accepted_at else None,
        "ready_at": order.ready_at.isoformat() if order.ready_at else None,
        "picked_up_at": order.picked_up_at.isoformat() if order.picked_up_at else None,
        "delivered_at": order.delivered_at.isoformat() if order.delivered_at else None,
        "cancelled_at": order.cancelled_at.isoformat() if order.cancelled_at else None,
        "delay_reason": order.delay_reason,
    }


async def _tool_get_order_timeline(
    db: AsyncSession, user: AuthPrincipal, order_id: str
) -> dict[str, Any]:
    res = await db.execute(select(Order).where(Order.id == order_id))
    order = res.scalar_one_or_none()
    if order is None or not _can_access_order(order, user):
        return {"found": False, "events": []}
    events_res = await db.execute(
        select(OrderStatusEvent)
        .where(OrderStatusEvent.order_id == order_id)
        .order_by(OrderStatusEvent.created_at.asc())
    )
    events = [
        {
            "from": ev.from_status,
            "to": ev.to_status,
            "actor_role": ev.actor_role,
            "note": ev.note,
            "at": ev.created_at.isoformat(),
        }
        for ev in events_res.scalars().all()
    ]
    return {"found": True, "order_id": order_id, "events": events}


async def _tool_get_rider_eta(
    db: AsyncSession, user: AuthPrincipal, order_id: str
) -> dict[str, Any]:
    res = await db.execute(select(Order).where(Order.id == order_id))
    order = res.scalar_one_or_none()
    if order is None or not _can_access_order(order, user):
        return {"found": False, "eta_minutes": None}

    live = await get_rider_live_location(order.rider_id) if order.rider_id else None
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
    return {
        "found": True,
        "order_id": order.id,
        "status": order.status,
        "rider_id": order.rider_id,
        "rider_online": live is not None if order.rider_id else False,
        "rider_location": {"lat": live["lat"], "lng": live["lng"]} if live else None,
        "eta_minutes": eta,
    }


async def _tool_classify_delay_reason(
    db: AsyncSession, user: AuthPrincipal, order_id: str
) -> dict[str, Any]:
    """Deterministically classify why an order is delayed and persist it for ops."""
    res = await db.execute(select(Order).where(Order.id == order_id))
    order = res.scalar_one_or_none()
    if order is None or not _can_access_order(order, user):
        return {"found": False, "delay_reason": None}

    now = datetime.now(UTC)
    expired_res = await db.execute(
        select(func.count(DispatchOffer.id)).where(
            DispatchOffer.order_id == order_id,
            DispatchOffer.status.in_([OfferStatus.EXPIRED.value, OfferStatus.REJECTED.value]),
        )
    )
    missed_offers = int(expired_res.scalar_one() or 0)

    reason = "ON_TRACK"
    explanation = "Order is progressing normally."

    if order.status == OrderStatus.CANCELLED.value:
        reason = "CANCELLED"
        explanation = f"Order was cancelled by {order.cancelled_by or 'system'}."
    elif order.status == OrderStatus.DELIVERED.value:
        reason = "DELIVERED"
        explanation = "Order has already been delivered."
    elif order.payment_status != PaymentStatus.PAID.value:
        reason = "PAYMENT_PENDING"
        explanation = "Order is waiting for payment confirmation before acceptance."
    elif order.status == OrderStatus.PLACED.value:
        wait_min = _minutes_since(order.created_at, now) or 0.0
        reason = "AWAITING_ACCEPTANCE" if wait_min > 3.0 else "ON_TRACK"
        explanation = f"Order has been waiting {wait_min} min for restaurant acceptance."
    elif order.status == OrderStatus.ACCEPTED.value:
        prep_min = _minutes_since(order.accepted_at or order.created_at, now) or 0.0
        if prep_min > 15.0:
            reason = "RESTAURANT_PREP_DELAY"
            explanation = f"Order has been preparing at the restaurant for {prep_min} min."
        else:
            reason = "PREPARING"
            explanation = f"Restaurant is preparing the order ({prep_min} min elapsed)."
    elif order.status == OrderStatus.READY.value and order.rider_id is None:
        wait_min = _minutes_since(order.ready_at or order.updated_at, now) or 0.0
        if missed_offers > 0:
            reason = "RIDER_OFFER_TIMEOUT"
            explanation = (
                f"Order is ready ({wait_min} min) and {missed_offers} rider offer(s) "
                "timed out or were declined; redispatching to the next nearest rider."
            )
        else:
            reason = "NO_RIDER_AVAILABLE"
            explanation = (
                f"Order is ready ({wait_min} min) and waiting for a nearby available rider."
            )
    elif order.status == OrderStatus.READY.value and order.rider_id is not None:
        live = await get_rider_live_location(order.rider_id)
        if live is None:
            reason = "RIDER_SIGNAL_LOST"
            explanation = "A rider is assigned but has been silent for over 60 seconds."
        else:
            reason = "AWAITING_PICKUP"
            explanation = "Rider is assigned and heading to the restaurant for pickup."
    elif order.status == OrderStatus.PICKED_UP.value:
        transit_min = _minutes_since(order.picked_up_at or order.updated_at, now) or 0.0
        live = await get_rider_live_location(order.rider_id) if order.rider_id else None
        if live is None:
            reason = "RIDER_SIGNAL_LOST"
            explanation = "Order is picked up but the rider's location ping is stale (>60s)."
        elif transit_min > 25.0:
            reason = "IN_TRANSIT_DELAY"
            explanation = f"Rider has been en route for {transit_min} min."
        else:
            reason = "IN_TRANSIT"
            explanation = f"Rider is on the way ({transit_min} min since pickup)."

    order.delay_reason = reason
    order.delay_classified_at = now
    await db.commit()

    return {
        "found": True,
        "order_id": order.id,
        "status": order.status,
        "delay_reason": reason,
        "explanation": explanation,
        "missed_offers": missed_offers,
    }


async def _find_latest_customer_order_id(db: AsyncSession, user: AuthPrincipal) -> str | None:
    if user.role == UserRole.CUSTOMER:
        res = await db.execute(
            select(Order.id)
            .where(Order.customer_id == user.user_id)
            .order_by(Order.created_at.desc())
            .limit(1)
        )
        return res.scalar_one_or_none()
    return None


def _build_gemini_tools() -> list[types.Tool]:
    order_id_schema = types.Schema(
        type=types.Type.OBJECT,
        properties={
            "order_id": types.Schema(
                type=types.Type.STRING,
                description="The UUID of the order to inspect.",
            )
        },
        required=["order_id"],
    )
    return [
        types.Tool(
            function_declarations=[
                types.FunctionDeclaration(
                    name="get_order_status",
                    description="Fetch the real-time status, payment state, and rider assignment.",
                    parameters=order_id_schema,
                ),
                types.FunctionDeclaration(
                    name="get_order_timeline",
                    description="Fetch chronological status transition history for the order.",
                    parameters=order_id_schema,
                ),
                types.FunctionDeclaration(
                    name="get_rider_eta",
                    description="Fetch live rider location, online flag, and current ETA minutes.",
                    parameters=order_id_schema,
                ),
                types.FunctionDeclaration(
                    name="classify_delay_reason",
                    description="Classify and record the operational delay reason for this order.",
                    parameters=order_id_schema,
                ),
            ]
        )
    ]


def _compose_deterministic_answer(
    status_data: dict[str, Any],
    eta_data: dict[str, Any] | None,
    delay_data: dict[str, Any] | None,
) -> str:
    if not status_data.get("found"):
        return "I could not find that order in your account."

    oid = status_data["order_id"]
    st = status_data["status"]
    pay = status_data["payment_status"]
    parts = [f"Order {oid} is currently {st} (payment: {pay})."]

    if eta_data and eta_data.get("found") and eta_data.get("eta_minutes") is not None:
        if st in ("DELIVERED", "CANCELLED"):
            pass
        elif eta_data.get("rider_id"):
            signal = "online" if eta_data.get("rider_online") else "offline (>60s since last ping)"
            parts.append(
                f"Rider {eta_data['rider_id']} is assigned ({signal}), "
                f"estimated ETA: {eta_data['eta_minutes']} min."
            )
        else:
            parts.append(
                f"No rider is assigned yet. Current estimated ETA: {eta_data['eta_minutes']} min."
            )

    if delay_data and delay_data.get("found"):
        parts.append(
            f"Delay classification: {delay_data['delay_reason']} — {delay_data['explanation']}"
        )

    return " ".join(parts)


async def answer_support_question(
    *,
    db: AsyncSession,
    user: AuthPrincipal,
    question: str,
    explicit_order_id: str | None = None,
) -> SupportAskResponse:
    """Answer customer/ops support questions strictly grounded in live tool calls."""
    settings = get_settings()
    order_id = _extract_order_id(question, explicit_order_id)
    if not order_id:
        order_id = await _find_latest_customer_order_id(db, user)

    traces: list[ToolCallTrace] = []
    if not order_id:
        return SupportAskResponse(
            answer="Please provide an order ID so I can check the live status for you.",
            order_id=None,
            grounded_status=None,
            delay_reason=None,
            model="tool-grounded-fallback",
            used_llm=False,
            tool_calls=[],
        )

    async def dispatch_tool(name: str, args: dict[str, Any]) -> dict[str, Any]:
        target_id = str(args.get("order_id") or order_id)
        if name == "get_order_status":
            res = await _tool_get_order_status(db, user, target_id)
        elif name == "get_order_timeline":
            res = await _tool_get_order_timeline(db, user, target_id)
        elif name == "get_rider_eta":
            res = await _tool_get_rider_eta(db, user, target_id)
        elif name == "classify_delay_reason":
            res = await _tool_classify_delay_reason(db, user, target_id)
        else:
            res = {"error": f"Unknown tool '{name}'"}
        traces.append(ToolCallTrace(tool=name, arguments={"order_id": target_id}, result=res))
        return res

    grounded_status: str | None = None
    delay_reason: str | None = None

    # Use Gemini tool calling when GEMINI_API_KEY is configured.
    if settings.gemini_api_key:
        try:
            client = genai.Client(api_key=settings.gemini_api_key)
            tools = _build_gemini_tools()
            contents: list[types.Content] = [
                types.Content(
                    role="user",
                    parts=[
                        types.Part.from_text(text=f"Order ID: {order_id}\nQuestion: {question}")
                    ],
                )
            ]
            config = types.GenerateContentConfig(
                system_instruction=_SYSTEM_PROMPT,
                tools=tools,
                temperature=0.0,
                automatic_function_calling=types.AutomaticFunctionCallingConfig(disable=True),
            )

            final_text = ""
            for _ in range(4):
                response = await client.aio.models.generate_content(
                    model=settings.gemini_model,
                    contents=contents,
                    config=config,
                )
                fcs = response.function_calls or []
                if not fcs:
                    final_text = (response.text or "").strip()
                    break

                if response.candidates and response.candidates[0].content:
                    contents.append(response.candidates[0].content)

                response_parts: list[types.Part] = []
                for fc in fcs:
                    tool_args = dict(fc.args) if fc.args else {"order_id": order_id}
                    result = await dispatch_tool(fc.name, tool_args)
                    if fc.name == "get_order_status" and result.get("found"):
                        grounded_status = result.get("status")
                    if fc.name == "classify_delay_reason" and result.get("found"):
                        delay_reason = result.get("delay_reason")
                    response_parts.append(
                        types.Part.from_function_response(
                            name=fc.name,
                            response=result,
                        )
                    )
                contents.append(types.Content(role="user", parts=response_parts))

            # Guarantee we always persist a delay classification for ops when accessible.
            if delay_reason is None and traces:
                delay_res = await dispatch_tool("classify_delay_reason", {"order_id": order_id})
                if delay_res.get("found"):
                    delay_reason = delay_res.get("delay_reason")
                    grounded_status = grounded_status or delay_res.get("status")

            if final_text and traces:
                return SupportAskResponse(
                    answer=final_text,
                    order_id=order_id,
                    grounded_status=grounded_status,
                    delay_reason=delay_reason,
                    model=settings.gemini_model,
                    used_llm=True,
                    tool_calls=traces,
                )
        except Exception:
            logger.warning(
                "Gemini support call failed; falling back to deterministic tool response"
            )

    # Deterministic tool-backed fallback (100% grounded, zero invented statuses).
    traces.clear()
    status_data = await dispatch_tool("get_order_status", {"order_id": order_id})
    eta_data: dict[str, Any] | None = None
    delay_data: dict[str, Any] | None = None
    if status_data.get("found"):
        grounded_status = status_data.get("status")
        eta_data = await dispatch_tool("get_rider_eta", {"order_id": order_id})
        delay_data = await dispatch_tool("classify_delay_reason", {"order_id": order_id})
        delay_reason = delay_data.get("delay_reason")

    return SupportAskResponse(
        answer=_compose_deterministic_answer(status_data, eta_data, delay_data),
        order_id=order_id,
        grounded_status=grounded_status,
        delay_reason=delay_reason,
        model="tool-grounded-fallback",
        used_llm=False,
        tool_calls=traces,
    )


async def get_ops_delay_summary(db: AsyncSession, limit: int = 25) -> OpsDelaySummaryResponse:
    """Return aggregated delay reason counts and recent classified orders for ops."""
    counts_res = await db.execute(
        select(Order.delay_reason, func.count(Order.id))
        .where(Order.delay_reason.is_not(None))
        .group_by(Order.delay_reason)
    )
    by_reason = {str(reason): int(cnt) for reason, cnt in counts_res.fetchall()}
    total = sum(by_reason.values())

    recent_res = await db.execute(
        select(Order)
        .where(Order.delay_reason.is_not(None))
        .order_by(Order.delay_classified_at.desc())
        .limit(limit)
    )
    recent = [
        {
            "order_id": o.id,
            "status": o.status,
            "delay_reason": o.delay_reason,
            "rider_id": o.rider_id,
            "classified_at": o.delay_classified_at.isoformat() if o.delay_classified_at else None,
        }
        for o in recent_res.scalars().all()
    ]
    return OpsDelaySummaryResponse(total_classified=total, by_reason=by_reason, recent=recent)
