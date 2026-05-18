#!/usr/bin/env bash
set -e

echo "==> Installing Jupyter dependencies..."
pip install --quiet \
    psycopg2-binary \
    sqlalchemy \
    boto3 \
    minio \
    pyarrow \
    fastparquet \
    scikit-learn \
    matplotlib \
    seaborn \
    plotly

echo "==> Starting JupyterLab..."
exec start-notebook.sh \
    --NotebookApp.token="${JUPYTER_TOKEN:-oiltoken}" \
    --NotebookApp.notebook_dir=/home/jovyan/work \
    --NotebookApp.ip=0.0.0.0 \
    --no-browser
