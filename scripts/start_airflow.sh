#!/usr/bin/env bash
# Start Airflow (api-server/UI + scheduler + dag-processor) inside WSL.
# Run from WSL:   bash scripts/start_airflow.sh      -> UI at http://localhost:8080
set -euo pipefail

source "$HOME/airflow_venv/bin/activate"
export AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/airflow}"
export AIRFLOW__CORE__LOAD_EXAMPLES=False      # show only our DAG in the UI

airflow standalone
