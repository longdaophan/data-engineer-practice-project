"""
Central configuration — loaded from environment variables via Pydantic Settings.
Never import raw os.environ anywhere else; always use `get_settings()`.
"""
from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # ── MinIO / S3 ──────────────────────────────────────────────────────────
    aws_access_key_id: str
    aws_secret_access_key: str
    aws_endpoint_url: str = "http://minio:9000"
    bronze_bucket: str = "bronze"
    silver_bucket: str = "silver"
    gold_bucket: str = "gold"
    quarantine_bucket: str = "quarantine"

    # ── PostgreSQL ───────────────────────────────────────────────────────────
    postgres_user: str
    postgres_password: str
    postgres_db: str
    postgres_host: str = "postgres"
    postgres_port: int = 5432

    # ── Spark ────────────────────────────────────────────────────────────────
    spark_master_url: str = "local[*]"
    spark_shuffle_partitions: int = 8

    # ── LLM / RAG ────────────────────────────────────────────────────────────
    openai_api_key: str = ""
    ollama_base_url: str = ""
    chroma_persist_path: str = "/app/chroma"

    # ── Pipeline ─────────────────────────────────────────────────────────────
    log_level: str = "INFO"
    environment: str = "local"

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore"
    )

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def s3a_endpoint(self) -> str:
        # Strip http:// prefix for Spark's hadoop-aws config
        return self.aws_endpoint_url


@lru_cache()
def get_settings() -> Settings:
    """Return cached singleton settings. Call this everywhere."""
    return Settings()
