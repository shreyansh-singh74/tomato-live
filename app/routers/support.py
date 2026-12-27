from typing import Annotated

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_db
from app.models import UserRole
from app.schemas import OpsDelaySummaryResponse, SupportAskRequest, SupportAskResponse
from app.security import CurrentUserDep, require_roles
from app.services.support import answer_support_question, get_ops_delay_summary

router = APIRouter(tags=["support"])
DbDep = Annotated[AsyncSession, Depends(get_db)]
OpsAdminDep = Annotated[object, Depends(require_roles(UserRole.ADMIN))]


@router.post("/api/support/ask", response_model=SupportAskResponse)
async def ask_support(
    payload: SupportAskRequest,
    user: CurrentUserDep,
    db: DbDep,
) -> SupportAskResponse:
    """Answer order status and delay questions strictly from live database/Redis tools."""
    return await answer_support_question(
        db=db,
        user=user,
        question=payload.question,
        explicit_order_id=payload.order_id,
    )


@router.get(
    "/api/ops/delays",
    response_model=OpsDelaySummaryResponse,
    dependencies=[Depends(require_roles(UserRole.ADMIN))],
)
async def ops_delay_summary(
    db: DbDep,
    limit: Annotated[int, Query(ge=1, le=200)] = 25,
) -> OpsDelaySummaryResponse:
    """Aggregated AI-classified delay reasons for operations monitoring."""
    return await get_ops_delay_summary(db=db, limit=limit)
