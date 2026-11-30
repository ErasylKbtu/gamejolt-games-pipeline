-- SQLite schema for the itch.io pipeline (database file: data/output.db)
-- Executed automatically by src/loader.py before every load.

-- One row = one game from https://itch.io/games/top-rated
-- On every daily run the row is updated (UPSERT by game_id), so the table
-- always contains the latest rating/price of each game.
CREATE TABLE IF NOT EXISTS games (
    game_id             INTEGER PRIMARY KEY,          -- itch.io internal id (data-game_id)
    title               TEXT    NOT NULL,
    url                 TEXT    NOT NULL UNIQUE,
    author              TEXT    NOT NULL,
    author_url          TEXT,
    is_verified_author  INTEGER NOT NULL DEFAULT 0 CHECK (is_verified_author IN (0, 1)),
    description         TEXT,
    genre               TEXT    NOT NULL,
    rating_avg          REAL    CHECK (rating_avg BETWEEN 0 AND 5),
    rating_count        INTEGER NOT NULL DEFAULT 0 CHECK (rating_count >= 0),
    price_usd           REAL    NOT NULL DEFAULT 0 CHECK (price_usd >= 0),
    is_free             INTEGER NOT NULL CHECK (is_free IN (0, 1)),
    is_on_sale          INTEGER NOT NULL CHECK (is_on_sale IN (0, 1)),
    discount_percent    INTEGER NOT NULL DEFAULT 0 CHECK (discount_percent BETWEEN 0 AND 100),
    is_web_playable     INTEGER NOT NULL CHECK (is_web_playable IN (0, 1)),
    has_windows         INTEGER NOT NULL CHECK (has_windows IN (0, 1)),
    has_macos           INTEGER NOT NULL CHECK (has_macos IN (0, 1)),
    has_linux           INTEGER NOT NULL CHECK (has_linux IN (0, 1)),
    has_android         INTEGER NOT NULL CHECK (has_android IN (0, 1)),
    platform_count      INTEGER NOT NULL CHECK (platform_count BETWEEN 0 AND 5),
    rank_position       INTEGER NOT NULL,             -- position in the top-rated list
    source_url          TEXT    NOT NULL,
    scraped_at          TEXT    NOT NULL,             -- UTC, 'YYYY-MM-DD HH:MM:SS'
    loaded_at           TEXT    NOT NULL              -- UTC, when the row was written to DB
);

CREATE INDEX IF NOT EXISTS idx_games_genre  ON games (genre);
CREATE INDEX IF NOT EXISTS idx_games_rating ON games (rating_avg);

-- One row = one pipeline run (proof that the daily loads happened)
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    source_file     TEXT    NOT NULL,
    rows_in_file    INTEGER NOT NULL,
    rows_inserted   INTEGER NOT NULL,
    rows_updated    INTEGER NOT NULL,
    total_in_table  INTEGER NOT NULL,
    loaded_at       TEXT    NOT NULL
);
