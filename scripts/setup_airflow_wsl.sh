#!/usr/bin/env bash
# One-time setup of Apache Airflow + Playwright inside WSL (Ubuntu 24.04).
# Run from WSL:   bash scripts/setup_airflow_wsl.sh
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
AIRFLOW_VERSION="3.4.0"
PYTHON_VERSION="$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
CONSTRAINTS="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
export AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/airflow}"

echo ">>> Project: $PROJECT_DIR"
echo ">>> Airflow $AIRFLOW_VERSION, Python $PYTHON_VERSION, AIRFLOW_HOME=$AIRFLOW_HOME"

sudo apt-get update
sudo apt-get install -y python3-venv python3-pip

# virtualenv lives in the Linux home folder (much faster than /mnt/c)
python3 -m venv "$HOME/airflow_venv"
source "$HOME/airflow_venv/bin/activate"
pip install --upgrade pip
pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "$CONSTRAINTS"
pip install -r "$PROJECT_DIR/requirements.txt"

# Chromium for Playwright + system libraries it needs
python -m playwright install --with-deps chromium

# Put the DAG into Airflow's dags folder as a symlink to the project file
mkdir -p "$AIRFLOW_HOME/dags"
ln -sf "$PROJECT_DIR/airflow_dag.py" "$AIRFLOW_HOME/dags/gamejolt_games_pipeline.py"

grep -q "AIRFLOW_HOME=" "$HOME/.bashrc" || echo "export AIRFLOW_HOME=$AIRFLOW_HOME" >> "$HOME/.bashrc"

echo ">>> Done. Start Airflow with:"
echo "    source ~/airflow_venv/bin/activate && airflow standalone"
