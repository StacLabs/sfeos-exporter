import logging
from typing import Literal

from pydantic import AliasChoices, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    db_url: str = "http://localhost:9200"
    db_username: str | None = None
    db_password: str | None = None
    db_api_key: str | None = None
    db_verify_certs: bool = True
    db_ca_certs: str | None = None
    # DB_FLAVOR is canonical; BACKEND is accepted for SFEOS env-block parity.
    db_flavor: str = Field("auto", validation_alias=AliasChoices("DB_FLAVOR", "BACKEND"))

    export_dir: str = "/data/exports"
    export_max_items: int = 500000
    export_batch_size: int = 5000
    export_pit_keep_alive: str = "2m"
    export_max_concurrent: int = 2
    export_max_queued: int = 20
    export_ttl_secs: int = 3600

    verify_query_hash: bool = True

    duckdb_threads: int = 2
    duckdb_memory_limit: str = "1GB"
    duckdb_log_level: str = "WARNING"

    log_level: str = "INFO"
    log_format: Literal["text", "json"] = "text"

    @field_validator("log_level")
    @classmethod
    def _validate_log_level(cls, value: str) -> str:
        level = value.upper()
        if level not in logging.getLevelNamesMapping():
            raise ValueError(f"invalid log level: {value!r}")
        return level
