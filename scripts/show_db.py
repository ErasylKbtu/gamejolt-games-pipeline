"""Print the SQLite tables in a readable form (for screenshots / defense demo).

    python scripts/show_db.py               # everything, first 15 games
    python scripts/show_db.py games 20      # only table `games`, first 20 rows
    python scripts/show_db.py runs          # only table `pipeline_runs`
    python scripts/show_db.py stats         # only statistics (pricing, platforms)
"""

import sqlite3
import sys
from pathlib import Path

import pandas as pd

DB_PATH = Path(__file__).resolve().parent.parent / "data" / "output.db"
ARGS = sys.argv[1:]
LIMIT = next((int(a) for a in ARGS if a.isdigit()), 15)
SECTIONS = [a for a in ARGS if not a.isdigit()] or ["games", "runs", "stats"]

pd.set_option("display.width", 250)
pd.set_option("display.max_columns", 30)

conn = sqlite3.connect(DB_PATH)

print(f"Database: {DB_PATH}\n")

if "games" in SECTIONS:
    print("=" * 30, "TABLE games", "=" * 30)
    total = conn.execute("SELECT COUNT(*) FROM games").fetchone()[0]
    print(f"Total rows: {total}\n")
    games = pd.read_sql_query(
        f"""SELECT rank_position AS rank, game_id, title, developer, is_verified_developer AS verified,
                   pricing_type AS pricing, price_usd AS price,
                   has_windows, has_mac, has_linux, has_web_build, has_other_os
            FROM games ORDER BY rank_position LIMIT {LIMIT}""", conn)
    # 5 platform flags -> one short column, e.g. "W M L B O" (Windows, Mac, Linux, Browser/web, Other)
    flags = ["has_windows", "has_mac", "has_linux", "has_web_build", "has_other_os"]
    games["platforms"] = games[flags].apply(
        lambda r: " ".join(letter if r[f] else "-" for f, letter in zip(flags, "WMLBO")), axis=1)
    games = games.drop(columns=flags)
    left = {"title": 30, "developer": 20, "pricing": 15}  # left-aligned text columns
    for col, width in left.items():
        games[col] = games[col].str.slice(0, width).str.ljust(width)
    games["price"] = games["price"].map(lambda v: "NULL" if pd.isna(v) else f"{v:.2f}")
    print(games.to_string(index=False), "\n")
    print("platforms: W = Windows, M = macOS, L = Linux, B = web build (HTML5/Unity/Flash), O = other\n")

if "runs" in SECTIONS:
    print("=" * 30, "TABLE pipeline_runs", "=" * 30)
    runs = pd.read_sql_query("SELECT * FROM pipeline_runs ORDER BY run_id", conn)
    print(runs.to_string(index=False), "\n")

if "stats" in SECTIONS:
    print("=" * 30, "Games per pricing type", "=" * 30)
    pricing = pd.read_sql_query(
        """SELECT pricing_type, COUNT(*) AS games,
                  ROUND(AVG(price_usd), 2) AS avg_price_usd, MAX(price_usd) AS max_price_usd,
                  SUM(is_verified_developer) AS verified_devs
           FROM games GROUP BY pricing_type ORDER BY games DESC""", conn)
    print(pricing.to_string(index=False), "\n")
    print("=" * 30, "Games per platform", "=" * 30)
    platforms = pd.read_sql_query(
        """SELECT SUM(has_windows) AS windows, SUM(has_mac) AS mac, SUM(has_linux) AS linux,
                  SUM(has_web_build) AS web_build, SUM(has_other_os) AS other,
                  SUM(platform_count = 0) AS not_listed
           FROM games""", conn)
    print(platforms.to_string(index=False), "\n")

conn.close()
