import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.config import get_settings
from app.db import close_db, init_db
from app.errors import register_exception_handlers
from app.rate_limit import RedisRateLimitMiddleware
from app.redis_client import close_redis
from app.routers import auth, eval_hooks, health, orders, payments, riders, support
from app.services.events import event_hub
from app.workers.dispatch_worker import dispatch_worker
from app.workers.timeout_reaper import timeout_reaper

settings = get_settings()
logging.basicConfig(
    level=getattr(logging, settings.log_level.upper(), logging.INFO),
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    logger.info("Starting %s (%s)", settings.app_name, settings.env)
    await init_db()
    await event_hub.start()
    await dispatch_worker.start()
    await timeout_reaper.start()
    try:
        yield
    finally:
        logger.info("Shutting down %s", settings.app_name)
        await timeout_reaper.stop()
        await dispatch_worker.stop()
        await event_hub.stop()
        await close_redis()
        await close_db()


app = FastAPI(
    title=settings.app_name,
    version="0.1.0",
    description=(
        "High-throughput order dispatch and live tracking backend with idempotent order "
        "management, Redis GEO rider tracking, async outbox dispatch, SSE live tracking, "
        "HMAC-signed payment webhooks, tool-grounded Gemini AI support, and Redis rate limiting."
    ),
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
    lifespan=lifespan,
)

app.add_middleware(RedisRateLimitMiddleware)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

register_exception_handlers(app)
app.include_router(health.router)
app.include_router(auth.router)
app.include_router(eval_hooks.router)
app.include_router(orders.router)
app.include_router(riders.router)
app.include_router(payments.router)
app.include_router(support.router)


@app.get("/", tags=["health"])
async def root() -> dict[str, str]:
    return {
        "service": settings.app_name,
        "docs": "/docs",
        "health": "/health",
    }
