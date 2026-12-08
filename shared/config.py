"""
Shared configuration, read from environment variables.
Every service imports its settings from here so local docker-compose,
CI and (eventually) Cloudflare/production configs stay consistent.
"""
from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # --- service identity -------------------------------------------------
    service_name: str = "service"
    log_level: str = "INFO"

    # --- postgres -----------------------------------------------------------
    database_url: str = (
        "postgresql+psycopg2://palitan:palitan@postgres:5432/palitan"
    )

    # --- kafka ---------------------------------------------------------------
    kafka_bootstrap_servers: str = "kafka:9092"

    # topics
    topic_transfer_requested: str = "transfer.requested"
    topic_payment_started: str = "payment.started"
    topic_payment_result: str = "payment.result"

    # consumer group ids (must be unique per logical consumer)
    payment_service_group_id: str = "payment-service"
    transfer_status_group_id: str = "transfer-service-status-updater"
    transfer_processing_group_id: str = "transfer-service-processing-updater"
    notification_service_group_id: str = "notification-service"

    # --- transactional outbox relay -----------------------------------------
    outbox_poll_interval_seconds: float = 0.5
    outbox_batch_size: int = 50

    # --- api -------------------------------------------------------------
    allowed_origins: str = "*"  # comma separated list, "*" for local dev

    # --- payment simulation knobs -----------------------------------------
    payment_max_amount: float = 50000.0
    payment_random_failure_rate: float = 0.03  # 3% simulated decline rate


@lru_cache
def get_settings() -> Settings:
    return Settings()
