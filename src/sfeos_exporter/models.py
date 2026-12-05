from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator


class ExportFields(BaseModel):
    include: list[str] = Field(default_factory=list)
    exclude: list[str] = Field(default_factory=list)


class ExportNormalization(BaseModel):
    strip_link_rels: list[str] = Field(default_factory=list)
    strip_root_fields: list[str] = Field(default_factory=list)


class ExportRequest(BaseModel):
    query_hash: str = Field(pattern=r"^[a-f0-9]{64}$")
    schema_version: int = 1
    format: Literal["parquet", "fgb", "ndjson"]
    indices: list[str] = Field(min_length=1)
    query: dict[str, Any]
    sort: list[dict[str, Any]] = Field(default_factory=lambda: [{"_shard_doc": "asc"}])
    fields: ExportFields = Field(default_factory=ExportFields)
    normalization: ExportNormalization = Field(default_factory=ExportNormalization)
    max_items: int = Field(default=500000, gt=0, le=10_000_000)
    wait_secs: int = Field(default=15, ge=0, le=300)

    @field_validator("indices")
    @classmethod
    def _check_indices(cls, indices: list[str]) -> list[str]:
        for index in indices:
            if not index.strip() or any(ch in index for ch in "/\\?#,"):
                raise ValueError(f"Invalid index name: {index!r}")
        return indices


class ErrorEnvelope(BaseModel):
    code: str
    message: str
    details: dict[str, Any] | None = None


class ExportJobStatus(BaseModel):
    query_hash: str
    format: Literal["parquet", "fgb", "ndjson"]
    extension: str
    media_type: str
    state: Literal["queued", "running", "ready", "failed"]
    progress_pct: int = 0
    item_count: int = 0
    estimated_items: int | None = None
    file_size_bytes: int | None = None
    download_path: str
    status_path: str
    created_at: datetime
    expires_at: datetime | None = None
    retry_after_secs: int | None = None
    error: ErrorEnvelope | None = None
