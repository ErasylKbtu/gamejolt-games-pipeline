"""Run the whole pipeline once without Airflow (for testing / demo):

    python run_pipeline.py
"""

import logging

from src.cleaner import clean_games
from src.loader import load_games
from src.scraper import scrape_games

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    raw_path = scrape_games(target=300)
    clean_path = clean_games(raw_path)
    total = load_games(clean_path)
    logging.info("Done: %d games in data/output.db", total)
