# ingestion/fetch_heroes.py

from datetime import datetime, timezone
import logging
from psycopg2.extras import execute_values
import requests

from ingestion.utils import get_db_connection

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)
logger = logging.getLogger(__name__)

OPENDOTA_BASE = "https://api.opendota.com/api"

def fetch_heroes() -> list[dict]:
    logger.info("Fetching heroes from OpenDota...")
    res = requests.get(f"{OPENDOTA_BASE}/heroes", timeout=30)
    res.raise_for_status()
    heroes = res.json()
    logger.info(f"Fetched {len(heroes)} heroes")
    return heroes

def load_heroes(conn, heroes: list[dict]) -> None:
    rows = [
        (
            h["id"],
            h["name"],
            h["localized_name"],
            h.get("primary_attr"),
            h.get("attack_type"),
            h.get("roles", []),
            datetime.now(timezone.utc)
        ) for h in heroes
    ]

    with conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE raw.heroes")
        execute_values(
            cur,
            """
            INSERT INTO raw.heroes
                (hero_id, name, localized_name, primary_attr, attack_type, roles, ingested_at)
            VALUES %s
            """,
            rows
        )
        conn.commit()
        logger.info(f"Loaded {len(rows)} heroes into raw.heroes")

if __name__ == "__main__":
    conn = get_db_connection()
    try:
        heroes = fetch_heroes()
        load_heroes(conn, heroes)
    finally:
        conn.close()
