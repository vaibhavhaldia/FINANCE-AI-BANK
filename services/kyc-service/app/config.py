from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_env: str = "development"
    log_level: str = "INFO"
    database_url: str = "postgresql+asyncpg://finai:finai_secret@postgres:5432/finaibank"

    # RBI thresholds
    rbi_high_value_threshold: float = 50000.0   # flag transactions >= ₹50k
    rbi_daily_limit: float = 100000.0            # ₹1L daily aggregate flag
    rbi_report_top_n: int = 100                  # top-N risky VPAs per report


settings = Settings()
