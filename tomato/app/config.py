"""Runtime configuration, read once from environment variables."""
import os


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default)


def _bool(name: str, default: bool = False) -> bool:
    v = os.environ.get(name)
    return default if v is None else v.strip().lower() in ("1", "true", "yes", "on")


class Settings:
    def __init__(self) -> None:
        self.database_url = _env("DATABASE_URL", "postgresql://tomato:tomato@localhost:5432/tomato")
        self.redis_url = _env("REDIS_URL", "redis://localhost:6379/0")
        self.jwt_secret = _env("JWT_SECRET", "dev-secret-change-me")
        self.jwt_ttl_s = int(_env("JWT_TTL_SECONDS", str(7 * 86400)))
        # Public test secret from the brief; override in real deployments.
        self.webhook_secret = _env("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
        self.webhook_tolerance_s = int(_env("WEBHOOK_TOLERANCE_SECONDS", "300"))
        self.eval_mode = _bool("EVAL_MODE")
        self.embed_worker = _bool("EMBED_WORKER")
        self.admin_bootstrap_key = _env("ADMIN_BOOTSTRAP_KEY")

        # Dispatch
        self.offer_ttl_s = float(_env("OFFER_TTL_SECONDS", "30"))
        self.rider_offline_after_s = int(_env("RIDER_OFFLINE_AFTER_SECONDS", "60"))
        self.radius_steps_km = [float(x) for x in _env("DISPATCH_RADIUS_STEPS_KM", "5,8,12,20").split(",")]
        self.reoffer_cooldown_s = float(_env("REOFFER_COOLDOWN_SECONDS", "90"))
        self.escalate_after = int(_env("DISPATCH_ESCALATE_AFTER", "10"))
        self.batch_pickup_m = float(_env("BATCH_PICKUP_RADIUS_M", "700"))
        self.batch_drop_m = float(_env("BATCH_DROP_RADIUS_M", "2500"))
        self.worker_concurrency = int(_env("WORKER_CONCURRENCY", "20"))
        self.db_pool_max = int(_env("DB_POOL_MAX", "20"))

        # Rate limiting (per principal per minute)
        self.rate_limit_per_min = int(_env("RATE_LIMIT_PER_MIN", "1500"))
        self.rate_limit_anon_per_min = int(_env("RATE_LIMIT_ANON_PER_MIN", "300"))

        # Orders / payments
        self.promised_minutes = int(_env("PROMISED_MINUTES", "45"))
        self.mock_payment_delay_s = float(_env("MOCK_PAYMENT_DELAY_SECONDS", "1"))

        # AI support
        self.anthropic_api_key = _env("ANTHROPIC_API_KEY")
        self.support_model = _env("SUPPORT_MODEL", "claude-sonnet-5-5")


settings = Settings()
