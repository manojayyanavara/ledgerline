from decimal import Decimal

from psycopg.conninfo import make_conninfo
from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Read from environment variables, then from .env in the working directory."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_user: str = "ledgerline"
    postgres_db: str = "ledgerline"
    postgres_password: SecretStr

    @property
    def conninfo(self) -> str:
        return make_conninfo(
            host=self.postgres_host,
            port=self.postgres_port,
            user=self.postgres_user,
            dbname=self.postgres_db,
            password=self.postgres_password.get_secret_value(),
        )


class StorageSettings(Settings):
    s3_endpoint_url: str = "http://localhost:9000"
    s3_bucket: str = "ledgerline"
    minio_root_user: str
    minio_root_password: SecretStr


class ApiSettings(StorageSettings):
    api_host: str = "127.0.0.1"  # there is no login, so do not expose it
    api_port: int = 8000
    chunk_pages: int = 20
    max_upload_mb: int = 50


class WorkerSettings(StorageSettings):
    sarvam_api_key: SecretStr
    sarvam_base_url: str = "https://api.sarvam.ai"
    sarvam_language: str = "hi-IN"

    budget_cap_credits: Decimal = Decimal(100)  # over everything ever spent
    worker_threads: int = 4
