"""
Step 2 of the pipeline: cleaning and preprocessing.

Input : data/raw/itch_games_raw_*.json   (strings exactly as on the web page)
Output: data/processed/itch_games_clean_*.csv (typed, normalized, no duplicates)

Cleaning steps:
  1. Normalize text fields (remove invisible unicode chars, extra spaces).
  2. Remove records without required fields (game_id, title, url).
  3. Remove duplicates (same game_id or same url).
  4. Type conversions: id/rating/price/discount -> numbers, platform list -> 0/1 flags,
     scraped_at -> datetime.
  5. Handle missing values: genre -> "Unknown", description -> "No description",
     price missing -> 0.0 (free game), discount missing -> 0.
  6. Validate ranges (rating 0..5, price >= 0, discount 0..100).
"""

import json
import logging
import re
import unicodedata
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)

PROJECT_DIR = Path(__file__).resolve().parent.parent
PROCESSED_DIR = PROJECT_DIR / "data" / "processed"

# Final column order = columns of the SQLite table (see sql/create_table.sql)
FINAL_COLUMNS = [
    "game_id", "title", "url", "author", "author_url", "is_verified_author",
    "description", "genre", "rating_avg", "rating_count",
    "price_usd", "is_free", "is_on_sale", "discount_percent",
    "is_web_playable", "has_windows", "has_macos", "has_linux", "has_android",
    "platform_count", "rank_position", "source_url", "scraped_at",
]

# zero-width space, zero-width joiner/non-joiner, BOM, non-breaking space ...
INVISIBLE_CHARS = re.compile(r"[​‌‍⁠﻿]")
PRICE_RE = re.compile(r"\$\s*([\d,]+(?:\.\d+)?)")
RATING_RE = re.compile(r"([\d.]+)\s+average rating from\s+([\d,]+)")
INT_RE = re.compile(r"[\d,]+")


def normalize_text(value):
    """Clean one text value. Empty strings become None (= missing)."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    text = unicodedata.normalize("NFKC", str(value))
    text = INVISIBLE_CHARS.sub("", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text or None


def parse_price(price_value, price_title):
    """'$7.99' -> 7.99. If the visible price is missing, use the tooltip
    'Pay $3 or more for this game'. No price tag at all means the game is free."""
    for source in (price_value, price_title):
        if isinstance(source, str):
            match = PRICE_RE.search(source)
            if match:
                return float(match.group(1).replace(",", ""))
    return 0.0


def parse_rating(tooltip):
    """'4.88 average rating from 11,925 total ratings' -> (4.88, 11925)."""
    if not isinstance(tooltip, str):  # None / NaN = missing
        return None, None
    match = RATING_RE.search(tooltip)
    if not match:
        return None, None
    return float(match.group(1)), int(match.group(2).replace(",", ""))


def parse_int(text):
    """'(11,925 total ratings)' -> 11925, '-45%' -> 45."""
    if not isinstance(text, str):  # None / NaN = missing
        return None
    match = INT_RE.search(text)
    return int(match.group(0).replace(",", "")) if match else None


def clean_dataframe(raw_records: list) -> pd.DataFrame:
    df = pd.DataFrame(raw_records)
    n_raw = len(df)
    logger.info("Raw records: %d", n_raw)

    # 1. Normalize text fields
    text_cols = ["game_id", "title", "url", "description", "author", "author_url",
                 "genre", "rating_tooltip", "rating_count", "price_value",
                 "price_title", "sale_tag", "source_url"]
    for col in text_cols:
        df[col] = df[col].map(normalize_text).astype(object)
    df["url"] = df["url"].str.rstrip("/").str.lower()
    df["genre"] = df["genre"].str.title()

    # 2. Required fields
    before = len(df)
    df = df.dropna(subset=["game_id", "title", "url"])
    logger.info("Dropped %d rows without game_id/title/url", before - len(df))

    # 3. Duplicates (infinite scroll can show the same card twice)
    before = len(df)
    df = df.drop_duplicates(subset="game_id", keep="first")
    df = df.drop_duplicates(subset="url", keep="first")
    logger.info("Dropped %d duplicate rows", before - len(df))

    # 4. Type conversions
    df["game_id"] = df["game_id"].astype(int)
    df["rank_position"] = df["position"].astype(int)

    ratings = df["rating_tooltip"].map(parse_rating)
    df["rating_avg"] = ratings.map(lambda r: r[0])
    df["rating_count"] = [rc if rc is not None else parse_int(txt)
                          for rc, txt in zip(ratings.map(lambda r: r[1]), df["rating_count"])]

    df["price_usd"] = [parse_price(v, t) for v, t in zip(df["price_value"], df["price_title"])]
    df["discount_percent"] = df["sale_tag"].map(parse_int)
    df["is_on_sale"] = df["sale_tag"].notna().astype(int)

    platforms = df["platforms"].map(lambda lst: " ".join(lst or []).lower())
    df["has_windows"] = platforms.str.contains("windows").astype(int)
    df["has_macos"] = platforms.str.contains("macos").astype(int)
    df["has_linux"] = platforms.str.contains("linux").astype(int)
    df["has_android"] = platforms.str.contains("android").astype(int)
    df["is_web_playable"] = df["web_playable"].astype(bool).astype(int)
    df["is_verified_author"] = df["verified"].astype(bool).astype(int)
    df["platform_count"] = df[["has_windows", "has_macos", "has_linux",
                               "has_android", "is_web_playable"]].sum(axis=1)

    df["scraped_at"] = pd.to_datetime(df["scraped_at"], utc=True).dt.strftime("%Y-%m-%d %H:%M:%S")

    # 5. Missing values
    missing = df[["description", "genre", "author", "rating_avg", "rating_count"]].isna().sum()
    logger.info("Missing values before filling:\n%s", missing.to_string())
    df["genre"] = df["genre"].fillna("Unknown")
    df["description"] = df["description"].fillna("No description")
    df["author"] = df["author"].fillna("Unknown")
    df["discount_percent"] = df["discount_percent"].fillna(0).astype(int)
    df["rating_count"] = df["rating_count"].fillna(0).astype(int)
    # rating_avg stays NULL if the site did not show it (0 would be a fake rating)
    df["is_free"] = (df["price_usd"] == 0).astype(int)

    # 6. Validation of ranges
    before = len(df)
    valid = (df["rating_avg"].isna() | df["rating_avg"].between(0, 5)) \
        & (df["price_usd"] >= 0) & df["discount_percent"].between(0, 100)
    df = df[valid]
    logger.info("Dropped %d rows with invalid values", before - len(df))

    df = df[FINAL_COLUMNS].sort_values("rank_position").reset_index(drop=True)
    logger.info("Clean records: %d (removed %d)", len(df), n_raw - len(df))
    return df


def clean_games(raw_path: str, output_dir: Path = PROCESSED_DIR) -> str:
    """Read the raw JSON, clean it and save as CSV. Returns the CSV path."""
    raw_path = Path(raw_path)
    logger.info("Cleaning %s", raw_path)
    records = json.loads(raw_path.read_text(encoding="utf-8"))

    df = clean_dataframe(records)
    if len(df) < 200:
        logger.warning("Only %d clean records - assignment requires at least 200", len(df))

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    out_path = output_dir / raw_path.name.replace("_raw_", "_clean_").replace(".json", ".csv")
    df.to_csv(out_path, index=False, encoding="utf-8")
    logger.info("Saved clean dataset -> %s", out_path)
    return str(out_path)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    latest = sorted((PROJECT_DIR / "data" / "raw").glob("itch_games_raw_*.json"))[-1]
    clean_games(str(latest))
