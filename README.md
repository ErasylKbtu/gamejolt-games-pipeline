# Final Project: itch.io → SQLite pipeline

Mini data pipeline **"from website to database"**:
Playwright scraping of a JavaScript-rendered page → cleaning with pandas → SQLite3 → daily automation with Apache Airflow.

## Team

| Name | Student ID | Group |
|------|-----------|-------|
| Karas Yerassyl | 23B031334 | 1 |

Course: Data Collection and Preparation

## Report and presentation

- Project report (PDF, 12 pages): [docs/Final_Project_Report.pdf](docs/Final_Project_Report.pdf)
- Presentation slides (PDF, 8 slides): [docs/Final_Project_Presentation.pdf](docs/Final_Project_Presentation.pdf)

## Website description

**[itch.io](https://itch.io)** is an open marketplace for independent (indie) video games.
We scrape the catalog page **https://itch.io/games/top-rated**: the highest-rated games on the platform.

**Why the page is dynamic:** the first HTML response contains only 36 game cards.
The next cards are loaded by JavaScript when the user scrolls to the bottom (**infinite scroll**).
A plain `requests` call cannot get them, so we use **Playwright** with a headless Chromium.
It scrolls the page and waits (`wait_for_function`) until new cards appear in the DOM.

Collected fields for each game card:

| Field | Example (raw) |
|-------|---------------|
| game id, title, url | `3631685`, `The Freak Circus`, `https://garula.itch.io/the-freak-circus` |
| short description | `18+ Yandere` |
| author, author url, verified badge | `Garula` |
| rating tooltip | `4.88 average rating from 11,925 total ratings` |
| genre | `Visual Novel` |
| price / price tooltip / sale tag | `$7.49`, `Pay $7.49 or more for this game`, `-50%` |
| platforms | `Download for Windows`, `Download for macOS`, `Play in browser`, ... |
| position in the list | `1` |

## Project structure

```
final_project/
│   README.md
│   requirements.txt
│   airflow_dag.py              # Airflow DAG: scrape -> clean -> load -> validate
│   run_pipeline.py             # run the whole pipeline once without Airflow
├── src/
│   ├── scraper.py              # Playwright, infinite scroll -> data/raw/*.json
│   ├── cleaner.py              # pandas cleaning -> data/processed/*.csv
│   └── loader.py               # SQLite UPSERT -> data/output.db
├── sql/
│   └── create_table.sql        # table schema (games, pipeline_runs)
├── scripts/
│   └── setup_airflow_wsl.sh    # one-time Airflow + Playwright install in WSL
├── data/
│   ├── raw/                    # raw scraped JSON (strings as on the page)
│   ├── processed/              # cleaned CSV
│   └── output.db               # final SQLite database
└── docs/screenshots/           # Airflow UI / logs screenshots for the report
```

## Pipeline

```
scrape_itch_games  ──►  clean_itch_games  ──►  load_to_sqlite  ──►  validate_db
  (Playwright)            (pandas)              (sqlite3 UPSERT)     (checks ≥ 200 rows)
```

Tasks pass file paths to each other through **XCom**.

### Cleaning steps (`src/cleaner.py`)

1. **Text normalization**: Unicode NFKC, removal of invisible characters (zero-width space `​` appears in some titles), collapsing extra spaces, lowercase URLs, title-case genres.
2. **Required fields**: rows without `game_id`, `title` or `url` are removed.
3. **Duplicates**: removed by `game_id` and by `url` (infinite scroll can repeat cards).
4. **Type conversions**:
   - `"4.88 average rating from 11,925 total ratings"` → `rating_avg = 4.88` (REAL), `rating_count = 11925` (INTEGER)
   - `"$7.49"` / `"Pay $3 or more"` → `price_usd` (REAL), with no price tag → `0.0`
   - `"-50%"` → `discount_percent = 50`
   - platform list → 0/1 flags `has_windows`, `has_macos`, `has_linux`, `has_android`, `is_web_playable` + `platform_count`
   - `scraped_at` → UTC datetime `YYYY-MM-DD HH:MM:SS`
5. **Missing values**: `genre` → `"Unknown"`, `description` → `"No description"`, `discount_percent` → `0`. `rating_avg` stays `NULL` if missing, because 0 would be a fake rating.
6. **Validation**: rating in 0..5, price ≥ 0, discount in 0..100.

### Database schema (`sql/create_table.sql`)

- **`games`**: one row per game, `game_id` is the PRIMARY KEY, `url` is UNIQUE, and there are CHECK constraints on ranges.
  The loader uses `INSERT ... ON CONFLICT(game_id) DO UPDATE`, so daily runs update ratings/prices and never create duplicates.
- **`pipeline_runs`**: one row per load (file, rows inserted/updated, total rows, time). This is a history of the DAG runs inside the DB.

## How to run scraping (Windows, without Airflow)

```powershell
cd final_project
python -m venv .venv
.\.venv\Scripts\activate
pip install -r requirements.txt
python -m playwright install chromium

# whole pipeline once
python run_pipeline.py

# or every step separately
python -m src.scraper     # -> data/raw/itch_games_raw_<timestamp>.json
python -m src.cleaner     # -> data/processed/itch_games_clean_<timestamp>.csv
python -m src.loader      # -> data/output.db
```

## How to run Airflow (WSL / Ubuntu)

Airflow does not run natively on Windows, so it runs inside WSL (Ubuntu 24.04, Python 3.12).

**1. One-time install** (Airflow 3.4.0 with official constraints, project requirements, Chromium for Playwright, and a symlink of the DAG into `~/airflow/dags`):

```bash
cd "/mnt/c/Users/USER/Desktop/Practice-1 data/final_project"
bash scripts/setup_airflow_wsl.sh
```

**2. Start Airflow** (scheduler + DAG processor + web UI in one command):

```bash
cd "/mnt/c/Users/USER/Desktop/Practice-1 data/final_project"
bash scripts/start_airflow.sh
```

(the script activates `~/airflow_venv`, sets `AIRFLOW_HOME=~/airflow`, disables example DAGs and runs `airflow standalone`)

The admin password is printed in the terminal (also saved in `~/airflow/simple_auth_manager_passwords.json.generated`).
Open http://localhost:8080.

**3. Run the DAG** `itch_games_pipeline`: unpause it in the UI and press ▶ *Trigger*, or from a second WSL terminal:

```bash
source ~/airflow_venv/bin/activate
airflow dags unpause itch_games_pipeline
airflow dags trigger itch_games_pipeline
```

Quick debug run of the whole DAG in one process, with all logs in the terminal:

```bash
airflow dags test itch_games_pipeline
```

If Airflow cannot import `src`, set the project path explicitly: `export ITCH_PROJECT_DIR="/mnt/c/Users/USER/Desktop/Practice-1 data/final_project"`.

DAG settings: `schedule="@daily"` (no more than once every 24 h), `catchup=False`, `max_active_runs=1`,
`retries=2`, `retry_delay=5 min`, `execution_timeout=20 min`.

## Expected output

- `data/raw/itch_games_raw_<timestamp>.json`: about 324 raw records (9 batches × 36 cards)
- `data/processed/itch_games_clean_<timestamp>.csv`: about 324 clean records (≥ 200 required)
- `data/output.db`: table `games` with ≥ 200 rows and table `pipeline_runs` with one row per run

Example log of a successful run:

```
[INFO] src.scraper: First page loaded: 36 cards
[INFO] src.scraper: Scroll 1: 36 -> 72 cards
...
[INFO] src.scraper: Scroll 8: 288 -> 324 cards
[INFO] src.scraper: Scraped 324 records in 8.6 s -> data/raw/itch_games_raw_20261130_135003.json
[INFO] src.cleaner: Missing values before filling: description 10, genre 16
[INFO] src.cleaner: Clean records: 324 (removed 0)
[INFO] src.loader: Inserted 324 new games, updated 0 existing games
[INFO] src.loader: Table `games` now contains 324 rows
[INFO] itch_pipeline: PIPELINE FINISHED SUCCESSFULLY
```

## Screenshots

**Airflow: successful DAG run (all 4 tasks green)**

![DAG run graph](docs/screenshots/04_run_graph_success.png)

**Airflow: DAG overview (schedule `0 0 * * *` = @daily, 0 failed runs)**

![DAG overview](docs/screenshots/02_dag_overview.png)

**Airflow task logs: scrape → clean → load → validate**

![scrape log](docs/screenshots/05_log_scrape.png)
![clean log](docs/screenshots/06_log_clean.png)
![load log](docs/screenshots/07_log_load.png)
![validate log](docs/screenshots/08_log_validate.png)

**XCom: the scrape task passes the raw file path to the clean task**

![xcom](docs/screenshots/09_xcom.png)

**SQLite: table `games`, table `pipeline_runs`, statistics per genre** (`python scripts/show_db.py`)

![games](docs/screenshots/11_sqlite_games.png)
![pipeline_runs](docs/screenshots/12_sqlite_runs.png)
![genres](docs/screenshots/13_genre_stats.png)

Example queries:

```sql
SELECT title, author, genre, rating_avg, rating_count, price_usd
FROM games ORDER BY rank_position LIMIT 10;

SELECT genre, COUNT(*) AS games, ROUND(AVG(rating_avg), 2) AS avg_rating
FROM games GROUP BY genre ORDER BY games DESC;

SELECT is_free, COUNT(*), ROUND(AVG(rating_avg), 3) FROM games GROUP BY is_free;

SELECT * FROM pipeline_runs ORDER BY run_id DESC;
```
