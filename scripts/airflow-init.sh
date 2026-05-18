#!/usr/bin/env bash
set -e

echo "==> Installing Python dependencies..."
pip install --quiet psycopg2-binary boto3 minio pyarrow

echo "==> Waiting for airflow_db (postgres user)..."
until python3 - << 'PYEOF'
import psycopg2, sys
try:
    psycopg2.connect(
        host="postgres", port=5432,
        dbname="airflow_db", user="postgres", password="postgres"
    )
    print("airflow_db is ready")
    sys.exit(0)
except Exception as e:
    print(f"Not ready: {e}")
    sys.exit(1)
PYEOF
do
    echo "  retrying in 3s..."
    sleep 3
done

echo "==> Running airflow db migrate..."
airflow db migrate

echo "==> Creating admin user..."
airflow users create \
    --username admin \
    --password admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com || true

echo "==> Airflow init done."
