from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    database_url: str = "postgresql://pulsegate:pulsegate_password@localhost:5432/pulsegate_db"
    redis_url: str = "redis://localhost:6379/0"
    rate_limit_capacity: int = 10
    rate_limit_refill_rate: float = 0.5
    webhook_signing_secret: str = "change_me_in_prod"
    worker_poll_interval_sec: float = 1.0

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


settings = Settings()