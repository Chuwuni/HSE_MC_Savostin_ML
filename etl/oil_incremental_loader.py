"""
incremental_load.py
────────────────────────────────────────────
Инкрементальная загрузка: только новые записи
с момента последней успешной выгрузки.

Логика:
  1. Читаем watermark из etl_watermarks
  2. Выбираем из таблицы только записи с created_at > watermark
  3. Загружаем в MinIO
  4. Обновляем watermark
"""

import os
import io
import logging
from datetime import datetime

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import create_engine, text
from minio import Minio

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

PG_HOST     = os.getenv("POSTGRES_HOST",     "localhost")
PG_PORT     = os.getenv("POSTGRES_PORT",     "5432")
PG_DB       = os.getenv("POSTGRES_DB",       "oildb")
PG_USER     = os.getenv("POSTGRES_USER",     "postgres")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")

MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT",   "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY",  "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY",  "minioadmin")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET",      "oil-pipeline")

# Таблицы с инкрементальной логикой
INCREMENTAL_TABLES = {
    "production": {
        "watermark_col": "created_at",
        "date_col": "date",
    },
    "well_telemetry": {
        "watermark_col": "created_at",
        "date_col": "timestamp",
    },
    "pump_sensors": {
        "watermark_col": "created_at",
        "date_col": "timestamp",
    },
    "deliveries": {
        "watermark_col": "created_at",
        "date_col": "date",
    },
}


def get_pg_engine():
    url = f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DB}"
    return create_engine(url)


def get_minio_client():
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False,
    )


def get_watermark(engine, table_name: str) -> datetime:
    with engine.connect() as conn:
        result = conn.execute(
            text("SELECT last_loaded FROM etl_watermarks WHERE table_name = :t"),
            {"t": table_name},
        ).fetchone()
    if result:
        return result[0]
    return datetime(1970, 1, 1)


def update_watermark(engine, table_name: str, ts: datetime):
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO etl_watermarks (table_name, last_loaded, updated_at)
                VALUES (:t, :ts, NOW())
                ON CONFLICT (table_name)
                DO UPDATE SET last_loaded = :ts, updated_at = NOW()
                """
            ),
            {"t": table_name, "ts": ts},
        )


def load_incremental(engine, minio_client: Minio, table_name: str, cfg: dict):
    watermark = get_watermark(engine, table_name)
    log.info(f"→ {table_name}: loading records after {watermark}")

    query = f"""
        SELECT * FROM {table_name}
        WHERE {cfg['watermark_col']} > :wm
        ORDER BY {cfg['watermark_col']}
    """
    df = pd.read_sql(text(query), engine, params={"wm": watermark})

    if df.empty:
        log.info(f"  {table_name}: no new records")
        return 0

    log.info(f"  {table_name}: found {len(df):,} new rows")

    # Партиционируем по дате
    date_col = cfg["date_col"]
    df[date_col] = pd.to_datetime(df[date_col])
    df["_part"] = df[date_col].dt.date

    run_ts   = datetime.utcnow().strftime("%Y%m%dT%H%M%S")
    new_wm   = df[date_col].max()
    total    = 0

    for part_date, group in df.drop(columns=["_part"]).groupby(df["_part"]):
        table_arrow = pa.Table.from_pandas(group, preserve_index=False)
        buf = io.BytesIO()
        pq.write_table(table_arrow, buf, compression="snappy")
        data = buf.getvalue()

        year, month, day = part_date.year, part_date.month, part_date.day
        key = (
            f"incremental/{table_name}"
            f"/year={year}/month={month:02d}/day={day:02d}"
            f"/{run_ts}.parquet"
        )
        minio_client.put_object(
            MINIO_BUCKET, key,
            io.BytesIO(data), len(data),
            content_type="application/octet-stream",
        )
        log.info(f"  Uploaded: s3://{MINIO_BUCKET}/{key} ({len(data):,} bytes)")
        total += len(group)

    update_watermark(engine, table_name, new_wm)
    log.info(f"  {table_name}: watermark updated → {new_wm}")
    return total


def main():
    engine       = get_pg_engine()
    minio_client = get_minio_client()

    total = 0
    for table_name, cfg in INCREMENTAL_TABLES.items():
        try:
            rows = load_incremental(engine, minio_client, table_name, cfg)
            total += rows
        except Exception as e:
            log.error(f"Failed incremental load for {table_name}: {e}", exc_info=True)

    log.info(f"✓ Incremental load done. Total new rows: {total:,}")


if __name__ == "__main__":
    main()
