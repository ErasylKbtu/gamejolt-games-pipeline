-- SQLite schema for the Game Jolt pipeline (database file: data/output.db)
-- Executed automatically by src/loader.py before every load.

-- One row = one game from https://gamejolt.com/games/best
-- On every daily run the row is updated (UPSERT by game_id), so the table
-- always contains the latest price and position of each game.
CREATE TABLE IF NOT EXISTS games (
    game_id               INTEGER PRIMARY KEY,          -- Game Jolt id from the link /games/<slug>/<id>
    slug                  TEXT    NOT NULL,
    title                 TEXT    NOT NULL,
    url                   TEXT    NOT NULL UNIQUE,
    developer             TEXT    NOT NULL,
    developer_username    TEXT,
    is_verified_developer INTEGER NOT NULL DEFAULT 0 CHECK (is_verified_developer IN (0, 1)),
    pricing_type          TEXT    NOT NULL CHECK (pricing_type IN ('paid', 'free', 'name_your_price', 'not_listed')),
    price_usd             REAL    CHECK (price_usd >= 0),   -- NULL when the card shows no price
    is_free               INTEGER NOT NULL CHECK (is_free IN (0, 1)),
    has_windows           INTEGER NOT NULL CHECK (has_windows IN (0, 1)),
    has_mac               INTEGER NOT NULL CHECK (has_mac IN (0, 1)),
    has_linux             INTEGER NOT NULL CHECK (has_linux IN (0, 1)),
    has_web_build         INTEGER NOT NULL CHECK (has_web_build IN (0, 1)),  -- HTML5, Unity web or Flash
    has_other_os          INTEGER NOT NULL CHECK (has_other_os IN (0, 1)),
    platform_count        INTEGER NOT NULL CHECK (platform_count BETWEEN 0 AND 5),
    rank_position         INTEGER NOT NULL,             -- position in the "Best games" list
    source_url            TEXT    NOT NULL,
    scraped_at            TEXT    NOT NULL,             -- UTC, 'YYYY-MM-DD HH:MM:SS'
    loaded_at             TEXT    NOT NULL              -- UTC, when the row was written to DB
);

CREATE INDEX IF NOT EXISTS idx_games_pricing   ON games (pricing_type);
CREATE INDEX IF NOT EXISTS idx_games_developer ON games (developer);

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
