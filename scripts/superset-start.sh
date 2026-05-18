#!/usr/bin/env bash
set -e

echo "==> Installing psycopg2 into Superset venv..."

VENV_PYTHON="/app/.venv/bin/python3"
VENV_SITE=$($VENV_PYTHON -c "import site; print(site.getsitepackages()[0])")
echo "Venv site-packages: $VENV_SITE"

if command -v uv &>/dev/null; then
    echo "Using uv..."
    uv pip install --python "$VENV_PYTHON" psycopg2-binary
elif $VENV_PYTHON -m ensurepip --version &>/dev/null 2>&1; then
    echo "Using ensurepip + pip..."
    $VENV_PYTHON -m ensurepip --upgrade
    $VENV_PYTHON -m pip install --quiet psycopg2-binary
else
    echo "Using system pip + copy to venv..."
    pip install --quiet --target "$VENV_SITE" psycopg2-binary
fi

$VENV_PYTHON -c "import psycopg2; print('psycopg2 OK:', psycopg2.__version__)"

echo "==> Running superset db upgrade..."
superset db upgrade

echo "==> Creating admin user..."
superset fab create-admin \
    --username admin \
    --firstname Admin \
    --lastname User \
    --email admin@example.com \
    --password admin || true

echo "==> Initializing Superset..."
superset init

echo "==> Starting Superset on :8088..."
exec superset run -h 0.0.0.0 -p 8088 --with-threads