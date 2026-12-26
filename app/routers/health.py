from fastapi import APIRouter
from pydantic import BaseModel

from app.db import ping_db
from app.redis_client import ping_redis

router = APIRouter(tags=["health"])


class HealthResponse(BaseModel):
    status: str
    database: str
    redis: str


@router.get("/health", response_model=HealthResponse)
async def health_check() -> HealthResponse:
    db_status = "ok"
    redis_status = "ok"

    try:
        await ping_db()
    except Exception:
        db_status = "error"

    try:
        await ping_redis()
    except Exception:
        redis_status = "error"

    overall = "ok" if db_status == "ok" and redis_status == "ok" else "degraded"
    return HealthResponse(status=overall, database=db_status, redis=redis_status)
