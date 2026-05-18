-- Создание баз данных для Airflow и Superset (владелец — postgres)
SELECT 'CREATE DATABASE airflow_db'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow_db')\gexec

SELECT 'CREATE DATABASE superset_db'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'superset_db')\gexec
