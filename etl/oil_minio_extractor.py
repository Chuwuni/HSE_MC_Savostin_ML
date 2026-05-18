"""
Паспорт скрипта: oil_minio_extractor.py
────────────────────────────────────────────────────────────────────────────────
БИЗНЕС-КОНТЕКСТ:
    Модуль экстракции данных (Extract & Load) из операционной БД PostgreSQL 
    в озеро данных (Data Lake) на базе MinIO / S3.

ФОРМАТЫ И СТРУКТУРА ХРАНЕНИЯ:
    - Формат файлов: Apache Parquet (сжатие Snappy) / CSV.
    - Директория справочников: raw/{table_name}/full/{run_ts}.parquet
    - Директория транзакционных логов (Hive-партиционирование): 
      raw/{table_name}/year=YYYY/month=MM/day=DD/{run_ts}.parquet

ИНТЕРФЕЙС ЗАПУСКА:
    python oil_minio_extractor.py [--table TABLE_NAME] [--format parquet|csv]
────────────────────────────────────────────────────────────────────────────────
"""

import argparse
import io
import logging
import os
import sys
from datetime import datetime, timezone

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from minio import Minio
from sqlalchemy import create_engine, text

# Настройка корпоративного формата логирования
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(filename)s:%(lineno)d] %(message)s",
)
logger = logging.getLogger(__name__)

# Чтение конфигурационных параметров инфраструктуры
PG_HOST     = os.getenv("POSTGRES_HOST",     "localhost")
PG_PORT     = os.getenv("POSTGRES_PORT",     "5432")
PG_DB       = os.getenv("POSTGRES_DB",       "oildb")
PG_USER     = os.getenv("POSTGRES_USER",     "postgres")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")

MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT",   "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY",  "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY",  "minioadmin")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET",      "oil-pipeline")

# Матрица конфигурации выгрузки (убраны ресурсоемкие ORDER BY для больших таблиц)
TABLES_CONFIGURATION = {
    "production": {
        "query": "SELECT * FROM production",
        "partition_col": "date",
    },
    "well_telemetry": {
        "query": "SELECT * FROM well_telemetry",
        "partition_col": "timestamp",
    },
    "pump_sensors": {
        "query": "SELECT * FROM pump_sensors",
        "partition_col": "timestamp",
    },
    "deliveries": {
        "query": "SELECT * FROM deliveries",
        "partition_col": "date",
    },
    "wells":         {"query": "SELECT * FROM wells",         "partition_col": None},
    "pumps":         {"query": "SELECT * FROM pumps",         "partition_col": None},
    "pump_failures": {"query": "SELECT * FROM pump_failures", "partition_col": None},
    "drivers":       {"query": "SELECT * FROM drivers",       "partition_col": None},
    "vehicles":      {"query": "SELECT * FROM vehicles",      "partition_col": None},
}


def get_pg_engine():
    """Создание пула соединений SQLAlchemy."""
    url = f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DB}"
    return create_engine(url)


def get_minio_client():
    """Инициализация S3-клиента для работы с MinIO."""
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False,
    )


def ensure_bucket(client: Minio, bucket: str):
    """Гарантирует наличие целевого бакета в S3-хранилище."""
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
        logger.info("Создан новый S3 бакет: '%s'", bucket)


def upload_bytes_to_minio(client: Minio, bucket: str, object_name: str, data: bytes, content_type: str):
    """Низкоуровневая отправка бинарного массива данных в MinIO."""
    buffer = io.BytesIO(data)
    client.put_object(
        bucket_name=bucket,
        object_name=object_name,
        data=buffer,
        length=len(data),
        content_type=content_type,
    )
    logger.info("Успешно загружен объект: s3://%s/%s (%s байт)", bucket, object_name, f"{len(data):,}")


def extract_table(engine, minio_client: Minio, table_name: str, config: dict, fmt: str = "parquet", run_ts: str = None) -> int:
    """Выполняет чтение данных из БД и загрузку в MinIO с нативным партиционированием."""
    logger.info("Инициализация выгрузки таблицы: %s", table_name)
    
    # Использование timezone-aware объектов (стандарт Python 3.12+)
    run_ts = run_ts or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    base_prefix = f"raw/{table_name}"
    
    # Чтение данных из реляционной БД
    df = pd.read_sql(config["query"], engine)
    if df.empty:
        logger.warning("Таблица %s не содержит записей. Пропуск.", table_name)
        return 0
        
    logger.info("Загружено из БД %s строк для таблицы %s", f"{len(df):,}", table_name)
    partition_col = config["partition_col"]

    # КЕЙС 1: Выгрузка плоских справочников (без партиционирования)
    if partition_col is None:
        if fmt == "parquet":
            table = pa.Table.from_pandas(df, preserve_index=False)
            buf = io.BytesIO()
            pq.write_table(table, buf, compression="snappy")
            data = buf.getvalue()
            object_name = f"{base_prefix}/full/{run_ts}.parquet"
            content_type = "application/octet-stream"
        else:
            buf = io.StringIO()
            df.to_csv(buf, index=False)
            data = buf.getvalue().encode("utf-8")
            object_name = f"{base_prefix}/full/{run_ts}.csv"
            content_type = "text/csv"
            
        upload_bytes_to_minio(minio_client, MINIO_BUCKET, object_name, data, content_type)
        return len(df)

    # КЕЙС 2: Выгрузка транзакционных данных с нарезкой на Hive-структуру (PyArrow С++)
    logger.info("Запуск потокового партиционирования PyArrow по полю: %s", partition_col)
    
    # Преобразуем поле в дату для генерации партиций уровня дня
    df[partition_col] = pd.to_datetime(df[partition_col])
    df["year"] = df[partition_col].dt.year
    df["month"] = df[partition_col].dt.strftime("%m")
    df["day"] = df[partition_col].dt.strftime("%d")
    
    table = pa.Table.from_pandas(df, preserve_index=False)
    
    # Инициализируем оперативную ФС в памяти для сбора партиционированных файлов
    mock_fs = pa.fs.InMemoryFileSystem()
    
    # Высокопроизводительное нативное разделение датасета на C++ уровне
    ds.write_dataset(
        data=table,
        base_dir="output",
        basename_template=f"{run_ts}.{{i}}.{fmt}",
        format="parquet" if fmt == "parquet" else "csv",
        partitioning=ds.partitioning(
            pa.schema([pa.field("year", pa.int32()), pa.field("month", pa.string()), pa.field("day", pa.string())]),
            flavor="hive"
        ),
        file_options=ds.ParquetFileFormat().make_write_options(compression="snappy") if fmt == "parquet" else None,
        filesystem=mock_fs
    )
    
    # Рекурсивный обход сгенерированной структуры в памяти и отправка в MinIO
    file_selector = pa.fs.FileSelector("output", recursive=True)
    all_files = mock_fs.get_file_info(file_selector)
    
    uploaded_files_count = 0
    for file_info in all_files:
        if file_info.is_file:
            # Преобразуем локальный путь in-memory ФС в S3-ключ
            relative_path = file_info.path.replace("output/", "")
            target_s3_key = f"{base_prefix}/{relative_path}"
            
            with mock_fs.open_input_file(file_info.path) as f:
                file_bytes = f.read()
                
            content_type = "application/octet-stream" if fmt == "parquet" else "text/csv"
            upload_bytes_to_minio(minio_client, MINIO_BUCKET, target_s3_key, file_bytes, content_type)
            uploaded_files_count += 1

    logger.info("Таблица %s успешно распределена. Загружено %s файлов.", table_name, uploaded_files_count)
    return len(df)


def update_watermark(engine, table_name: str):
    """Запись временной отметки (Watermark) успешного завершения фазы инкремента."""
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO etl_watermarks (table_name, last_loaded, updated_at)
                VALUES (:t, NOW(), NOW())
                ON CONFLICT (table_name)
                DO UPDATE SET last_loaded = NOW(), updated_at = NOW()
                """
            ),
            {"t": table_name},
        )
    logger.info("Обновлен маркер ETL Watermark для таблицы: %s", table_name)


def main():
    """Точка входа скрипта экстракции."""
    parser = argparse.ArgumentParser(description="Скрипт экстракции данных PostgreSQL -> MinIO Data Lake")
    parser.add_argument("--table", default="all", help="Имя целевой таблицы или 'all' для полной выгрузки")
    parser.add_argument("--format", default="parquet", choices=["parquet", "csv"], help="Выходной формат файлов")
    args = parser.parse_args()

    db_engine = get_pg_engine()
    minio_client = get_minio_client()
    ensure_bucket(minio_client, MINIO_BUCKET)

    # Использование ISO-timestamp
    run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    
    target_tables = (
        TABLES_CONFIGURATION
        if args.table == "all"
        else {args.table: TABLES_CONFIGURATION.get(args.table)}
    )

    if not target_tables or list(target_tables.values())[0] is None:
        logger.error("Указанная таблица '%s' не найдена в системном конфигураторе CHECKS.", args.table)
        sys.exit(1)

    total_extracted_rows = 0
    for table_name, config in target_tables.items():
        try:
            rows_processed = extract_table(db_engine, minio_client, table_name, config, args.format, run_ts)
            total_extracted_rows += rows_processed
            if rows_processed > 0:
                update_watermark(db_engine, table_name)
        except Exception as err:
            logger.exception("Критический сбой при обработке таблицы %s: %s", table_name, err)
            # В продакшене здесь можно бросить системное исключение, чтобы зафейлить таску в Airflow
            raise

    logger.info("Репликация в Data Lake успешно завершена. Всего строк обработано: %s", f"{total_extracted_rows:,}")


if __name__ == "__main__":
    main()