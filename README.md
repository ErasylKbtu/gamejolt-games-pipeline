# Final Project: Game Jolt → SQLite pipeline

Mini data pipeline **"from website to database"**:
Playwright scraping of a JavaScript-rendered page → cleaning with pandas → SQLite3 → daily automation with Apache Airflow.

## Team

| Name | Student ID |
|------|-----------|
| Karas Yerassyl | 23B031334 |
| Baizhan Zere | 23B031238 |
| Zhaksylyk Torekhan | 23B031461 |

Course: Data Collection and Preparation, Kazakh-British Technical University

## Report and presentation

- Project report (PDF): [docs/Final_Project_Report.pdf](docs/Final_Project_Report.pdf)
- Presentation slides (PDF, 8 slides): [docs/Final_Project_Presentation.pdf](docs/Final_Project_Presentation.pdf)

## Website description

**[Game Jolt](https://gamejolt.com)** is a platform where independent developers publish their games.
We scrape the catalog page **https://gamejolt.com/games/best**: the best-rated games on the platform.

**Why the page is dynamic:**

1. Game Jolt is a single-page application (Vue.js). The HTML the server returns contains **no game cards at all**:
   `requests` + BeautifulSoup gets an empty page. The cards are drawn by JavaScript in the browser.
2. The list uses **infinite scroll**: 36 games are rendered first, and the next 36 are loaded only when the user scrolls to the bottom.

So we use **Playwright** with a headless Chromium. It waits until JavaScript renders the cards, scrolls the page,
and waits (`wait_for_function`) until new cards appear in the DOM.

Collected fields for each game card:

| Field | Example (raw text on the page) |
|-------|---------------|
| link → game id, slug | `/games/batim/231092` |
| title | `Bendy and the Ink Machine` |
| developer + username, verified badge | `Joey Drew Studios (@JoeyDrewStudios)` |
| price | `$19.98`, `Free`, `Name Your Price`, or nothing |
| platforms (icon classes) | `jolticon-windows`, `jolticon-mac`, `jolticon-linux`, `jolticon-html5`, ... |
| position in the list | `2` |

## Project structure

```
final_project/
│   README.md
│   requirements.txt
│   airflow_dag.py              # Airflow DAG: scrape -> clean -> load -> validate
│   run_pipeline.py             # run the whole pipeline once without Airflow
├── src/
│   ├── scraper.py              # Playwright, JS rendering + infinite scroll -> data/raw/*.json
│   ├── cleaner.py              # pandas cleaning -> data/processed/*.csv
│   └── loader.py               # SQLite UPSERT -> data/output.db
├── sql/
│   └── create_table.sql        # table schema (games, pipeline_runs)
├── scripts/
│   ├── setup_airflow_wsl.sh    # one-time Airflow + Playwright install in WSL
│   ├── start_airflow.sh        # start Airflow (airflow standalone)
│   └── show_db.py              # print the SQLite tables
├── data/
│   ├── raw/                    # raw scraped JSON (strings as on the page)
│   ├── processed/              # cleaned CSV
│   └── output.db               # final SQLite database
└── docs/                       # report, slides, screenshots
```

## Pipeline

```
scrape_gamejolt_games  ──►  clean_gamejolt_games  ──►  load_to_sqlite  ──►  validate_db
     (Playwright)                (pandas)             (sqlite3 UPSERT)    (checks ≥ 200 rows)
```

Tasks pass file paths to each other through **XCom**.

### Cleaning steps (`src/cleaner.py`)

1. **Text normalization**: Unicode NFKC, removal of invisible characters, collapsing spaces, trimming trailing spaces
   (`"Kyesen "` → `"Kyesen"`, `"Grimm's Hollow "` → `"Grimm's Hollow"`).
2. **Link parsing**: `/games/batim/231092` → `game_id = 231092` (INTEGER), `slug = "batim"`, absolute `url`.
3. **Required fields and duplicates**: rows without `game_id` or `title` are removed; duplicates are removed by `game_id`.
4. **Type conversions**:
   - price `"$19.98"` (or `"19,98 $"` in other browser locales) → `19.98` (REAL)
   - `"Free"` → `0.0`, `"Name Your Price"` → `0.0` (the minimum price), plus a `pricing_type` column:
     `paid` / `free` / `name_your_price` / `not_listed`
   - `"Joey Drew Studios (@JoeyDrewStudios)"` → `developer`, `developer_username` (regular expression)
   - platform icons → 0/1 flags `has_windows`, `has_mac`, `has_linux`, `has_web_build`, `has_other_os` + `platform_count`
   - `scraped_at` → UTC datetime `YYYY-MM-DD HH:MM:SS`
5. **Missing values**: 35 games show no price → `pricing_type = "not_listed"`, `price_usd = NULL` (0 would be a fake price);
   37 games show no platform → all flags 0; a missing developer name would be filled from the username or `"Unknown"`.
6. **Validation**: `game_id > 0`, price ≥ 0.

### Database schema (`sql/create_table.sql`)

- **`games`**: one row per game, `game_id` is the PRIMARY KEY, `url` is UNIQUE, CHECK constraints on prices, flags and
  `pricing_type`. The loader uses `INSERT ... ON CONFLICT(game_id) DO UPDATE`, so daily runs update prices and positions
  and never create duplicates.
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
python -m src.scraper     # -> data/raw/gamejolt_games_raw_<timestamp>.json
python -m src.cleaner     # -> data/processed/gamejolt_games_clean_<timestamp>.csv
python -m src.loader      # -> data/output.db

# look at the result
python scripts/show_db.py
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

The admin password is printed in the terminal (also saved in `~/airflow/simple_auth_manager_passwords.json.generated`).
Open http://localhost:8080.

**3. Run the DAG** `gamejolt_games_pipeline`: unpause it in the UI and press ▶ *Trigger*, or from a second WSL terminal:

```bash
source ~/airflow_venv/bin/activate
airflow dags unpause gamejolt_games_pipeline
airflow dags trigger gamejolt_games_pipeline
```

Quick debug run of the whole DAG in one process, with all logs in the terminal:

```bash
airflow dags test gamejolt_games_pipeline
```

If Airflow cannot import `src`, set the project path explicitly: `export GAMEJOLT_PROJECT_DIR="/mnt/c/Users/USER/Desktop/Practice-1 data/final_project"`.

DAG settings: `schedule="@daily"` (no more than once every 24 h), `catchup=False`, `max_active_runs=1`,
`retries=2`, `retry_delay=5 min`, `execution_timeout=20 min`.

## Expected output

- `data/raw/gamejolt_games_raw_<timestamp>.json`: 324 raw records (9 batches × 36 cards)
- `data/processed/gamejolt_games_clean_<timestamp>.csv`: 324 clean records (≥ 200 required)
- `data/output.db`: table `games` with 324 rows and table `pipeline_runs` with one row per run

Log of a successful Airflow run (2026-11-30):

```
[INFO] src.scraper: First batch rendered by JavaScript: 36 cards
[INFO] src.scraper: Scroll 1: 36 -> 72 cards
...
[INFO] src.scraper: Scroll 8: 288 -> 324 cards
[INFO] src.scraper: Scraped 324 records in 11.3 s -> data/raw/gamejolt_games_raw_20261130_172633.json
[INFO] src.cleaner: Pricing types: {'free': 223, 'not_listed': 35, 'name_your_price': 34, 'paid': 32}
[INFO] src.cleaner: Clean records: 324 (removed 0)
[INFO] src.loader: Inserted 0 new games, updated 324 existing games
[INFO] src.loader: Table `games` now contains 324 rows
[INFO] gamejolt_pipeline: PIPELINE FINISHED SUCCESSFULLY
```

## Screenshots

**Airflow: successful DAG run (all 4 tasks green)**

![DAG run graph](docs/screenshots/03_run_graph.png)

**Airflow: DAG overview (schedule `0 0 * * *` = @daily, 0 failed runs)**

![DAG overview](docs/screenshots/02_dag_overview.png)

**Airflow task logs: scrape → clean → load → validate**

![scrape log](docs/screenshots/05_log_scrape.png)
![clean log](docs/screenshots/06_log_clean.png)
![load log](docs/screenshots/07_log_load.png)
![validate log](docs/screenshots/08_log_validate.png)

**XCom: the scrape task passes the raw file path to the clean task**

![xcom](docs/screenshots/09_xcom.png)

**SQLite: table `games`, table `pipeline_runs`, statistics** (`python scripts/show_db.py`)

![games](docs/screenshots/10_sqlite_games.png)
![pipeline_runs](docs/screenshots/11_sqlite_runs.png)
![stats](docs/screenshots/12_sqlite_stats.png)

## Example queries

```sql
SELECT rank_position, title, developer, pricing_type, price_usd
FROM games ORDER BY rank_position LIMIT 10;

SELECT pricing_type, COUNT(*) AS games, ROUND(AVG(price_usd), 2) AS avg_price
FROM games GROUP BY pricing_type ORDER BY games DESC;

SELECT SUM(has_windows), SUM(has_mac), SUM(has_linux), SUM(has_web_build) FROM games;

SELECT * FROM pipeline_runs ORDER BY run_id DESC;
```
