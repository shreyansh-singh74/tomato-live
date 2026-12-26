import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.config import get_settings
from app.db import close_db, init_db
from app.errors import register_exception_handlers
from app.redis_client import close_redis
from app.routers import health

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
    try:
        yield
    finally:
        logger.info("Shutting down %s", settings.app_name)
        await close_redis()
        await close_db()


app = FastAPI(
    title=settings.app_name,
    version="0.1.0",
    description=(
        "High-throughput order dispatch and live tracking backend with idempotent order "
        "management, Redis GEO rider tracking, async outbox dispatch, SSE live tracking, "
        "HMAC-signed payment webhooks, and tool-grounded Gemini AI support."
    ),
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

register_exception_handlers(app)
app.include_router(health.router)


@app.get("/", tags=["health"])
async def root() -> dict[str, str]:
    return {
        "service": settings.app_name,
        "docs": "/docs",
        "health": "/health",
    }
