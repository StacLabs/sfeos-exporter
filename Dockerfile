FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    EXPORT_DIR=/data/exports \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

WORKDIR /app

RUN groupadd -r exporter && useradd -r -g exporter -d /home/exporter -m exporter \
    && mkdir -p /data/exports /data/exports/.duckdb_tmp \
    && chown -R exporter:exporter /data/exports /app

COPY pyproject.toml uv.lock README.md ./
COPY src ./src

RUN uv sync --locked --no-dev --no-editable
ENV PATH="/app/.venv/bin:${PATH}"

USER exporter

RUN python -c "import duckdb; con = duckdb.connect(); con.execute('INSTALL spatial; LOAD spatial;')"

EXPOSE 8001

CMD ["uvicorn", "sfeos_exporter.main:app", "--host", "0.0.0.0", "--port", "8001"]
