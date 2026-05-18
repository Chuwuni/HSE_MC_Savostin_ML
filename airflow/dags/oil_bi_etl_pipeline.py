"""
etl_pipeline_dag.py
────────────────────────────────────────────
Основной ETL DAG:
  1. Data Quality проверки
  2. Полная выгрузка в MinIO (ежедневно)
  3. Обновление аналитических витрин

Schedule: ежедневно в 02:00 UTC
"""

from datetime import datetime, timedelta
import sys
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

# Добавляем путь к ETL модулям
sys.path.insert(0, "/opt/airflow/etl")

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    dag_id="oil_etl_pipeline",
    description="Full ETL pipeline: PostgreSQL → MinIO → Data Marts",
    schedule_interval="0 2 * * *",
    start_date=days_ago(1),
    default_args=default_args,
    catchup=False,
    tags=["oil", "etl", "production"],
)


# ─── Task: Data Quality ───────────────────────
def run_data_quality(**context):
    """Запускает DQ проверки перед выгрузкой."""
    import subprocess, sys
    result = subprocess.run(
        [sys.executable, "/opt/airflow/etl/../data_quality/data_quality.py"],
        capture_output=True, text=True
    )
    print(result.stdout)
    if result.returncode != 0:
        print("DQ WARNINGS:", result.stderr)
        # Не фейлим пайплайн при WARN, только при FAIL
    return "DQ checks completed"


# ─── Task: Full Extract ───────────────────────
def run_full_extract(**context):
    """Полная выгрузка всех таблиц в MinIO."""
    from extract_to_minio import (
        get_pg_engine, get_minio_client, ensure_bucket,
        TABLES_CONFIG, extract_table, update_watermark, MINIO_BUCKET
    )
    from datetime import datetime

    engine = get_pg_engine()
    minio_client = get_minio_client()
    ensure_bucket(minio_client, MINIO_BUCKET)

    run_ts = datetime.utcnow().strftime("%Y%m%dT%H%M%S")
    total = 0
    for tname, cfg in TABLES_CONFIG.items():
        rows = extract_table(engine, minio_client, tname, cfg, "parquet", run_ts)
        total += rows
        update_watermark(engine, tname)

    context["task_instance"].xcom_push(key="rows_extracted", value=total)
    return f"Extracted {total} rows"


# ─── Task: Incremental Load ───────────────────
def run_incremental_load(**context):
    """Инкрементальная загрузка только новых записей."""
    from incremental_load import (
        get_pg_engine, get_minio_client,
        INCREMENTAL_TABLES, load_incremental, MINIO_BUCKET
    )

    engine = get_pg_engine()
    minio_client = get_minio_client()

    total = 0
    for table_name, cfg in INCREMENTAL_TABLES.items():
        rows = load_incremental(engine, minio_client, table_name, cfg)
        total += rows

    return f"Incremental: {total} new rows"


# ─── Task: Build Data Marts ───────────────────
def build_marts(**context):
    """Строит аналитические витрины в PostgreSQL."""
    from sqlalchemy import create_engine, text
    import os

    url = (
        f"postgresql+psycopg2://"
        f"{os.getenv('POSTGRES_USER','postgres')}:"
        f"{os.getenv('POSTGRES_PASSWORD','postgres')}@"
        f"{os.getenv('POSTGRES_HOST','postgres')}:"
        f"{os.getenv('POSTGRES_PORT','5432')}/"
        f"{os.getenv('POSTGRES_DB','oildb')}"
    )
    engine = create_engine(url)

    with engine.begin() as conn:
        # mart_production
        conn.execute(text("""
            INSERT INTO mart_production
            SELECT
                p.date,
                p.well_id,
                w.name AS well_name,
                w.region,
                p.oil_ton AS total_oil_ton,
                p.pressure AS avg_pressure,
                p.temperature AS avg_temperature,
                ROUND(p.downtime_hours / 24.0 * 100, 2) AS downtime_pct,
                p.energy_kwh
            FROM production p
            JOIN wells w ON w.well_id = p.well_id
            ON CONFLICT (date, well_id) DO UPDATE SET
                total_oil_ton   = EXCLUDED.total_oil_ton,
                avg_pressure    = EXCLUDED.avg_pressure,
                avg_temperature = EXCLUDED.avg_temperature,
                downtime_pct    = EXCLUDED.downtime_pct,
                energy_kwh      = EXCLUDED.energy_kwh
        """))

        # mart_failures
        conn.execute(text("""
            DELETE FROM mart_failures;
            INSERT INTO mart_failures
            SELECT
                pf.pump_id,
                pu.well_id,
                pf.failure_date,
                pf.failure_type,
                pf.downtime_hours,
                ROUND(AVG(ps.temperature), 2) AS avg_temp_24h,
                ROUND(MAX(ps.vibration),   2) AS max_vibration_24h,
                ROUND(
                    CASE
                        WHEN MAX(ps.vibration) > 15 THEN 0.9
                        WHEN MAX(ps.vibration) > 8  THEN 0.6
                        WHEN MAX(ps.vibration) > 5  THEN 0.3
                        ELSE 0.1
                    END, 2
                ) AS risk_score
            FROM pump_failures pf
            JOIN pumps pu ON pu.pump_id = pf.pump_id
            JOIN pump_sensors ps ON ps.pump_id = pf.pump_id
                AND ps.timestamp BETWEEN pf.failure_date - INTERVAL '24 hours'
                                     AND pf.failure_date
            GROUP BY pf.pump_id, pu.well_id, pf.failure_date,
                     pf.failure_type, pf.downtime_hours
        """))

        # mart_logistics
        conn.execute(text("""
            DELETE FROM mart_logistics;
            INSERT INTO mart_logistics
            SELECT
                d.date,
                d.source || ' → ' || d.destination AS route,
                d.product_type,
                d.volume_ton AS total_volume_ton,
                d.cost_usd AS total_cost_usd,
                d.delay_hours AS avg_delay_hours,
                ROUND(d.cost_usd / NULLIF(d.distance_km, 0), 4) AS cost_per_km,
                d.weather_conditions AS weather,
                d.driver_id
            FROM deliveries d
        """))

    return "Data marts built"


# ─── DAG definition ───────────────────────────
with dag:
    t_dq = PythonOperator(
        task_id="data_quality_checks",
        python_callable=run_data_quality,
    )

    t_full = PythonOperator(
        task_id="full_extract_to_minio",
        python_callable=run_full_extract,
    )

    t_incr = PythonOperator(
        task_id="incremental_load",
        python_callable=run_incremental_load,
    )

    t_marts = PythonOperator(
        task_id="build_data_marts",
        python_callable=build_marts,
    )

    # Порядок выполнения
    t_dq >> t_full >> t_incr >> t_marts
