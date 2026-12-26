from functools import lru_cache

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "Tomato Live"
    env: str = "development"
    port: int = 8000
    log_level: str = "INFO"

    jwt_secret: str = "dev-secret-change-me-at-least-32-bytes-long"
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 1440

    database_url: str = "postgresql+asyncpg://tomato:tomato@localhost:5432/tomato_live"
    redis_url: str = "redis://localhost:6379/0"
    db_pool_size: int = 20
    db_max_overflow: int = 10

    enable_eval_hooks: bool = True

    payment_webhook_secret: str = "whsec_aiopen_r2_test"
    webhook_tolerance_seconds: int = 300

    dispatch_radius_km: float = 5.0
    offer_timeout_seconds: int = 30
    rider_offline_seconds: int = 60
    dispatch_poll_interval_seconds: float = 0.5
    dispatch_batch_size: int = 10
    reaper_interval_seconds: float = 1.0
    default_rider_capacity: int = 2
    avg_rider_speed_kmph: float = 25.0
    prep_buffer_minutes: float = 5.0

    gemini_api_key: str = ""
    gemini_model: str = "gemini-2.5-flash"

    rate_limit_enabled: bool = True
    rate_limit_default_per_min: int = 300
    rate_limit_location_per_min: int = 1200
    rate_limit_eval_per_min: int = 120
    rate_limit_support_per_min: int = 60

    @field_validator("database_url", mode="before")
    @classmethod
    def normalize_database_url(cls, value: str) -> str:
        """Ensure Railway/Postgres URLs always use the asyncpg driver."""
        if not isinstance(value, str):
            return value
        if value.startswith("postgres://"):
            return value.replace("postgres://", "postgresql+asyncpg://", 1)
        if value.startswith("postgresql://") and "+asyncpg" not in value:
            return value.replace("postgresql://", "postgresql+asyncpg://", 1)
        return value


@lru_cache
def get_settings() -> Settings:
    return Settings()
