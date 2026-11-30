"""
Airflow DAG: itch.io top-rated games -> SQLite

    scrape_itch_games  ->  clean_itch_games  ->  load_to_sqlite  ->  validate_db

- runs once per day (@daily), catchup disabled
- every task has 2 retries with a 5 minute delay
- tasks pass file paths to each other through XCom (the return value of a task)
- all messages from src/*.py go to the Airflow task logs via the `logging` module
"""

import logging
import os
import sqlite3
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG

try:  # Airflow 3.x
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2.x
    from airflow.operators.python import PythonOperator

# The DAG file can be a symlink inside $AIRFLOW_HOME/dags -> resolve() gives the real project folder
PROJECT_DIR = Path(os.environ.get("ITCH_PROJECT_DIR", Path(__file__).resolve().parent))
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

log = logging.getLogger("itch_pipeline")
MIN_RECORDS = 200


def scrape_task(**context):
    from src.scraper import scrape_games
    raw_path = scrape_games(target=300, headless=True)
    log.info("SCRAPE OK -> %s", raw_path)
    return raw_path  # pushed to XCom


def clean_task(ti, **context):
    from src.cleaner import clean_games
    raw_path = ti.xcom_pull(task_ids="scrape_itch_games")
    clean_path = clean_games(raw_path)
    log.info("CLEAN OK -> %s", clean_path)
    return clean_path


def load_task(ti, **context):
    from src.loader import load_games
    clean_path = ti.xcom_pull(task_ids="clean_itch_games")
    total = load_games(clean_path)
    log.info("LOAD OK -> table `games` has %d rows", total)
    return total


def validate_task(**context):
    """Final check that proves in the logs that the whole pipeline worked."""
    from src.loader import DB_PATH
    conn = sqlite3.connect(DB_PATH)
    try:
        total = conn.execute("SELECT COUNT(*) FROM games").fetchone()[0]
        last_run = conn.execute(
            "SELECT run_id, rows_in_file, rows_inserted, rows_updated, loaded_at "
            "FROM pipeline_runs ORDER BY run_id DESC LIMIT 1").fetchone()
        top = conn.execute(
            "SELECT genre, COUNT(*), ROUND(AVG(rating_avg), 2) FROM games "
            "GROUP BY genre ORDER BY 2 DESC LIMIT 5").fetchall()
    finally:
        conn.close()

    log.info("Rows in `games`: %d", total)
    log.info("Last run (run_id, rows_in_file, inserted, updated, loaded_at): %s", last_run)
    for genre, n, avg in top:
        log.info("  %-20s %4d games, avg rating %s", genre, n, avg)

    if total < MIN_RECORDS:
        raise ValueError(f"Only {total} rows in DB, expected at least {MIN_RECORDS}")
    log.info("PIPELINE FINISHED SUCCESSFULLY")


default_args = {
    "owner": "karas_yerassyl",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=20),
}

with DAG(
    dag_id="itch_games_pipeline",
    description="Scrape itch.io top-rated games, clean them and load into SQLite",
    default_args=default_args,
    start_date=datetime(2026, 11, 29),
    schedule="@daily",          # no more than once every 24 hours
    catchup=False,
    max_active_runs=1,
    tags=["final_project", "scraping", "playwright", "sqlite"],
) as dag:

    scrape = PythonOperator(task_id="scrape_itch_games", python_callable=scrape_task)
    clean = PythonOperator(task_id="clean_itch_games", python_callable=clean_task)
    load = PythonOperator(task_id="load_to_sqlite", python_callable=load_task)
    validate = PythonOperator(task_id="validate_db", python_callable=validate_task)

    scrape >> clean >> load >> validate
