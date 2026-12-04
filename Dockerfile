FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    EXPORT_DIR=/data/exports

WORKDIR /app

RUN groupadd -r exporter && useradd -r -g exporter -d /home/exporter -m exporter \
    && mkdir -p /data/exports /data/exports/.duckdb_tmp \
    && chown -R exporter:exporter /data/exports /app

COPY pyproject.toml README.md ./
COPY src ./src

RUN pip install --no-cache-dir .

USER exporter

RUN python -c "import duckdb; con = duckdb.connect(); con.execute('INSTALL spatial; LOAD spatial;')"

EXPOSE 8001

CMD ["uvicorn", "stac_exporter.main:app", "--host", "0.0.0.0", "--port", "8001"]
