from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_env: str = "development"
    log_level: str = "INFO"

    # Postgres
    database_url: str = "postgresql+asyncpg://finai:finai_secret@postgres:5432/finaibank"

    # Kafka
    kafka_bootstrap_servers: str = "kafka:29092"
    kafka_consumer_group: str = "crime-engine-cg"
    kafka_topic_processed: str = "upi.transactions.processed"
    kafka_topic_alerts: str = "finai.alerts"

    # Scoring thresholds
    alert_threshold: float = 0.65      # risk_score >= this → HIGH alert
    review_threshold: float = 0.40     # risk_score >= this → MEDIUM alert

    # PSI drift threshold
    psi_threshold: float = 0.20        # PSI >= 0.20 → significant drift


settings = Settings()