"""Print the SQLite tables in a readable form (for screenshots / defense demo).

    python scripts/show_db.py               # everything, first 15 games
    python scripts/show_db.py games 20      # only table `games`, first 20 rows
    python scripts/show_db.py runs          # only table `pipeline_runs`
    python scripts/show_db.py genres        # only statistics per genre
"""

import sqlite3
import sys
from pathlib import Path

import pandas as pd

DB_PATH = Path(__file__).resolve().parent.parent / "data" / "output.db"
ARGS = sys.argv[1:]
LIMIT = next((int(a) for a in ARGS if a.isdigit()), 15)
SECTIONS = [a for a in ARGS if not a.isdigit()] or ["games", "runs", "genres"]

pd.set_option("display.width", 250)
pd.set_option("display.max_columns", 30)
pd.set_option("display.max_colwidth", 32)

conn = sqlite3.connect(DB_PATH)

print(f"Database: {DB_PATH}\n")

if "games" in SECTIONS:
    print("=" * 30, "TABLE games", "=" * 30)
    total = conn.execute("SELECT COUNT(*) FROM games").fetchone()[0]
    print(f"Total rows: {total}\n")
    games = pd.read_sql_query(
        f"""SELECT rank_position AS rank, game_id, title, author, genre,
                   rating_avg AS rating, rating_count AS votes, price_usd AS price,
                   is_free AS free, discount_percent AS disc,
                   has_windows, has_macos, has_linux, has_android, is_web_playable
            FROM games ORDER BY rank_position LIMIT {LIMIT}""", conn)
    # 5 platform flags -> one short column, e.g. "W M L A B" (Windows, Mac, Linux, Android, Browser)
    flags = ["has_windows", "has_macos", "has_linux", "has_android", "is_web_playable"]
    games["platforms"] = games[flags].apply(
        lambda r: " ".join(letter if r[f] else "-" for f, letter in zip(flags, "WMLAB")), axis=1)
    games = games.drop(columns=flags)
    left = {"title": 28, "author": 16, "genre": 19}  # left-aligned text columns
    for col, width in left.items():
        games[col] = games[col].str.slice(0, width).str.ljust(width)
    games["price"] = games["price"].map("{:.2f}".format)
    print(games.to_string(index=False), "\n")
    print("platforms: W = Windows, M = macOS, L = Linux, A = Android, B = play in browser\n")

if "runs" in SECTIONS:
    print("=" * 30, "TABLE pipeline_runs", "=" * 30)
    runs = pd.read_sql_query("SELECT * FROM pipeline_runs ORDER BY run_id", conn)
    print(runs.to_string(index=False), "\n")

if "genres" in SECTIONS:
    print("=" * 30, "Games per genre", "=" * 30)
    genres = pd.read_sql_query(
        """SELECT genre, COUNT(*) AS games, ROUND(AVG(rating_avg), 2) AS avg_rating,
                  ROUND(AVG(price_usd), 2) AS avg_price_usd, SUM(is_free) AS free_games
           FROM games GROUP BY genre ORDER BY games DESC""", conn)
    print(genres.to_string(index=False), "\n")

conn.close()
