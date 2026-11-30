"""
Step 2 of the pipeline: cleaning and preprocessing.

Input : data/raw/gamejolt_games_raw_*.json   (strings exactly as on the web page)
Output: data/processed/gamejolt_games_clean_*.csv (typed, normalized, no duplicates)

Cleaning steps:
  1. Normalize text fields (Unicode NFKC, invisible characters, extra/trailing spaces).
  2. Parse the link "/games/<slug>/<id>" -> game_id (int), slug, absolute URL.
  3. Remove records without required fields (game_id, title) and duplicates.
  4. Type conversions:
       price "$14.99" / "14,99 $" -> 14.99 (REAL), "Free" -> 0.0, "Name Your Price" -> 0.0
       pricing type -> one of: paid, free, name_your_price, not_listed
       developer "Name (@user)" -> developer + developer_username
       platform icon classes -> 0/1 flags + platform_count
       scraped_at -> datetime
  5. Handle missing values: no price on the card -> pricing_type "not_listed", price NULL;
     no platform icons -> all flags 0 and platforms_listed = 0.
  6. Validate ranges (price >= 0, game_id > 0).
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
BASE_URL = "https://gamejolt.com"

# Final column order = columns of the SQLite table (see sql/create_table.sql)
FINAL_COLUMNS = [
    "game_id", "slug", "title", "url", "developer", "developer_username",
    "is_verified_developer", "pricing_type", "price_usd", "is_free",
    "has_windows", "has_mac", "has_linux", "has_web_build", "has_other_os",
    "platform_count", "rank_position", "source_url", "scraped_at",
]

# zero-width space, zero-width joiner/non-joiner, word joiner, BOM
INVISIBLE_CHARS = re.compile(r"[​‌‍⁠﻿]")
HREF_RE = re.compile(r"^/games/([^/]+)/(\d+)$")          # /games/batim/231092
USERNAME_RE = re.compile(r"\(@([A-Za-z0-9_.-]+)\)\s*$")  # "Joey Drew Studios (@JoeyDrewStudios)"
NUMBER_RE = re.compile(r"\d+(?:[.,]\d+)?")                # 14.99 or 14,99

# icon class on the page -> our column
PLATFORM_ICONS = {
    "jolticon-windows": "has_windows",
    "jolticon-mac": "has_mac",
    "jolticon-linux": "has_linux",
    "jolticon-html5": "has_web_build",
    "jolticon-unity": "has_web_build",
    "jolticon-flash": "has_web_build",
    "jolticon-other-os": "has_other_os",
}
PLATFORM_COLUMNS = ["has_windows", "has_mac", "has_linux", "has_web_build", "has_other_os"]


def normalize_text(value):
    """Clean one text value. Empty strings become None (= missing)."""
    if not isinstance(value, str):  # None / NaN = missing
        return None
    text = unicodedata.normalize("NFKC", value)
    text = INVISIBLE_CHARS.sub("", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text or None


def parse_href(href):
    """'/games/batim/231092' -> (231092, 'batim'). Anything else -> (None, None)."""
    match = HREF_RE.match(href) if isinstance(href, str) else None
    if not match:
        return None, None
    return int(match.group(2)), match.group(1)


def parse_username(developer_attr):
    """'Joey Drew Studios (@JoeyDrewStudios)' -> 'JoeyDrewStudios'."""
    match = USERNAME_RE.search(developer_attr) if isinstance(developer_attr, str) else None
    return match.group(1) if match else None


def parse_price(price_amount, price_tag):
    """Return (pricing_type, price_usd).

    '$14.99' or '14,99 $' -> ('paid', 14.99)   (comma = decimal separator in some locales)
    'Free'                -> ('free', 0.0)
    'Name Your Price'     -> ('name_your_price', 0.0)   minimum price is 0
    nothing on the card   -> ('not_listed', None)
    """
    if isinstance(price_amount, str):
        match = NUMBER_RE.search(price_amount)
        if match:
            return "paid", float(match.group(0).replace(",", "."))
    if isinstance(price_tag, str):
        tag = price_tag.lower()
        if tag == "free":
            return "free", 0.0
        if "name your price" in tag:
            return "name_your_price", 0.0
    return "not_listed", None


def platform_flags(icon_classes):
    """['jolticon jolticon-windows -icon', ...] -> {'has_windows': 1, ...}."""
    flags = dict.fromkeys(PLATFORM_COLUMNS, 0)
    for cls in icon_classes or []:
        for icon, column in PLATFORM_ICONS.items():
            if icon in cls.split():
                flags[column] = 1
    return flags


def clean_dataframe(raw_records: list) -> pd.DataFrame:
    df = pd.DataFrame(raw_records)
    n_raw = len(df)
    logger.info("Raw records: %d", n_raw)

    # 1. Normalize text fields
    for col in ["href", "title", "title_attr", "developer", "developer_attr",
                "price_amount", "price_tag", "source_url"]:
        df[col] = df[col].map(normalize_text).astype(object)
    # the visible title can be cut on the card; the title attribute holds the full one
    df["title"] = df["title_attr"].where(df["title_attr"].notna(), df["title"])

    # 2. Link -> id, slug, absolute URL
    parsed = df["href"].map(parse_href)
    df["game_id"] = parsed.map(lambda p: p[0])
    df["slug"] = parsed.map(lambda p: p[1])
    df["url"] = BASE_URL + df["href"].fillna("")

    # 3. Required fields and duplicates
    before = len(df)
    df = df.dropna(subset=["game_id", "title"])
    logger.info("Dropped %d rows without game_id/title", before - len(df))
    before = len(df)
    df = df.drop_duplicates(subset="game_id", keep="first")
    logger.info("Dropped %d duplicate rows", before - len(df))

    # 4. Type conversions
    df["game_id"] = df["game_id"].astype(int)
    df["rank_position"] = df["position"].astype(int)
    df["developer_username"] = df["developer_attr"].map(parse_username)
    df["developer"] = df["developer"].fillna(df["developer_username"])
    df["is_verified_developer"] = df["verified"].astype(bool).astype(int)

    prices = [parse_price(a, t) for a, t in zip(df["price_amount"], df["price_tag"])]
    df["pricing_type"] = [p[0] for p in prices]
    df["price_usd"] = [p[1] for p in prices]
    df["is_free"] = df["pricing_type"].isin(["free", "name_your_price"]).astype(int)

    flags = pd.DataFrame([platform_flags(icons) for icons in df["os_icons"]], index=df.index)
    df = pd.concat([df, flags], axis=1)
    df["platform_count"] = df[PLATFORM_COLUMNS].sum(axis=1)

    df["scraped_at"] = pd.to_datetime(df["scraped_at"], utc=True).dt.strftime("%Y-%m-%d %H:%M:%S")

    # 5. Missing values (report them; price stays NULL when the card shows no price)
    logger.info("Pricing types: %s", df["pricing_type"].value_counts().to_dict())
    logger.info("Games without price on the card: %d (price_usd = NULL)",
                int((df["pricing_type"] == "not_listed").sum()))
    logger.info("Games without platform icons: %d", int((df["platform_count"] == 0).sum()))
    missing_dev = int(df["developer"].isna().sum())
    df["developer"] = df["developer"].fillna("Unknown")
    logger.info("Missing developer names filled with 'Unknown': %d", missing_dev)

    # 6. Validation of ranges
    before = len(df)
    valid = (df["game_id"] > 0) & (df["price_usd"].isna() | (df["price_usd"] >= 0))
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
    latest = sorted((PROJECT_DIR / "data" / "raw").glob("gamejolt_games_raw_*.json"))[-1]
    clean_games(str(latest))
