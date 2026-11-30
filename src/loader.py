"""
Step 3 of the pipeline: loading into SQLite3.

Input : data/processed/itch_games_clean_*.csv
Output: data/output.db  (tables `games` and `pipeline_runs`, schema in sql/create_table.sql)

Load strategy = UPSERT by game_id:
  - new game        -> INSERT
  - existing game   -> UPDATE (rating, price, rank... can change every day)
So running the DAG every day never creates duplicates in the table.
"""

import logging
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)

PROJECT_DIR = Path(__file__).resolve().parent.parent
DB_PATH = PROJECT_DIR / "data" / "output.db"
SCHEMA_PATH = PROJECT_DIR / "sql" / "create_table.sql"

COLUMNS = [
    "game_id", "title", "url", "author", "author_url", "is_verified_author",
    "description", "genre", "rating_avg", "rating_count",
    "price_usd", "is_free", "is_on_sale", "discount_percent",
    "is_web_playable", "has_windows", "has_macos", "has_linux", "has_android",
    "platform_count", "rank_position", "source_url", "scraped_at", "loaded_at",
]


def create_tables(conn: sqlite3.Connection) -> None:
    """Create tables from sql/create_table.sql (IF NOT EXISTS -> safe to repeat)."""
    conn.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))


def build_upsert_sql() -> str:
    cols = ", ".join(COLUMNS)
    placeholders = ", ".join("?" for _ in COLUMNS)
    updates = ", ".join(f"{c} = excluded.{c}" for c in COLUMNS if c != "game_id")
    return (f"INSERT INTO games ({cols}) VALUES ({placeholders}) "
            f"ON CONFLICT(game_id) DO UPDATE SET {updates}")


def load_games(clean_path: str, db_path: Path = DB_PATH) -> int:
    """Load the clean CSV into SQLite. Returns the number of rows in `games` after load."""
    clean_path = Path(clean_path)
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)

    df = pd.read_csv(clean_path)
    loaded_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    df["loaded_at"] = loaded_at
    # NaN -> None, so SQLite stores NULL
    df = df[COLUMNS].astype(object).where(df[COLUMNS].notna(), None)
    rows = [tuple(r) for r in df.itertuples(index=False, name=None)]
    logger.info("Loading %d rows from %s into %s", len(rows), clean_path, db_path)

    conn = sqlite3.connect(db_path)
    try:
        create_tables(conn)
        existing = {r[0] for r in conn.execute("SELECT game_id FROM games")}
        new_ids = {int(r[0]) for r in rows}
        inserted = len(new_ids - existing)
        updated = len(new_ids & existing)

        with conn:  # one transaction: either all rows are written, or none
            conn.executemany(build_upsert_sql(), rows)
            total = conn.execute("SELECT COUNT(*) FROM games").fetchone()[0]
            conn.execute(
                "INSERT INTO pipeline_runs (source_file, rows_in_file, rows_inserted, "
                "rows_updated, total_in_table, loaded_at) VALUES (?, ?, ?, ?, ?, ?)",
                (clean_path.name, len(rows), inserted, updated, total, loaded_at),
            )
    finally:
        conn.close()

    logger.info("Inserted %d new games, updated %d existing games", inserted, updated)
    logger.info("Table `games` now contains %d rows", total)
    return total


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    latest = sorted((PROJECT_DIR / "data" / "processed").glob("itch_games_clean_*.csv"))[-1]
    load_games(str(latest))
