"""
Centralised settings — loaded from environment variables via pydantic-settings.
All services follow this same pattern.
"""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    app_env: str = "development"
    log_level: str = "INFO"

    # Postgres
    database_url: str = "postgresql+asyncpg://finai:finai_secret@localhost:5432/finaibank"

    # Kafka
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_consumer_group: str = "payment-engine-cg"
    kafka_topic_raw: str = "upi.transactions.raw"
    kafka_topic_processed: str = "upi.transactions.processed"
    kafka_topic_deemed: str = "upi.transactions.deemed"
    kafka_topic_audit: str = "finai.audit"


settings = Settings()