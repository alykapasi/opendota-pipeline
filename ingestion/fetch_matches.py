# ingestion/fetch_matches.py

from datetime import datetime, timezone
import logging
from psycopg2.extras import execute_values
import requests

from ingestion.utils import get_db_connection, get_watermark, update_watermark

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)
logger = logging.getLogger(__name__)

OPENDOTA_BASE = "https://api.opendota.com/api"
BATCH_SIZE = 100

def fetch_public_matches(less_than_match_id: int | None = None) -> list[dict]:
    params: dict = {"limit": BATCH_SIZE}
    if less_than_match_id:
        params["less_than_match_id"] = less_than_match_id

    logger.info(f"Fetching matches (less_than_match_id'{less_than_match_id})...")
    res = requests.get(f"{OPENDOTA_BASE}/publicMatches", params=params, timeout=30)
    res.raise_for_status()
    matches = res.json()
    logger.info(f"Fetched {len(matches)} matches")
    return matches

def parse_team(team_str: str) -> list[int]:
    """Convert '1,2,3,4,5' -> [1,2,3,4,5], handling NULLs gracefully"""
    if not team_str:
        return []
    return [
        int(x) for x in str(team_str).split(",") if x.strip().isdigit()
    ]

def load_matches(conn, matches: list[dict]) -> int:
    if not matches:
        return 0
    
    rows = [
        (
            m["match_id"],
            datetime.fromtimestamp(m["start_time"], tz=timezone.utc),
            m.get("duration"),
            m.get("radiant_win"),
            m.get("game_mode"),
            m.get("patch"),
            m.get("avg_mmr"),
            m.get("lobby_type"),
            parse_team(m.get("radiant_team", "")),
            parse_team(m.get("dire_team", "")),
            datetime.now(timezone.utc)
        ) for m in matches
    ]

    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO raw.matches
                (match_id, start_time, duration, radiant_win, game_mode, patch, avg_mmr, lobby_type, radiant_team, dire_team, ingested_at)
            VALUES %s
            ON CONFLICT (match_id) DO NOTHING
            """,
            rows,
        )
    conn.commit()

    logger.info(f"Loaded {len(rows)} matches (dupes skipped via ON CONFLICT DO NOTHING)")
    return len(rows)

if __name__ == "__main__":
    conn = get_db_connection()
    try:
        watermark = get_watermark(conn)
        logger.info(f"Watermark: {watermark}")

        # pass watermark on paginate backward through match history
        # on first run (watermark = 0), fetches the latest 100 matches
        matches = fetch_public_matches(
            less_than_match_id=watermark if watermark > 0 else None
        )

        if matches:
            load_matches(conn, matches)
            new_watermark = min(m["match_id"] for m in matches)
            update_watermark(conn, new_watermark)
            logger.info(f"Watermark updated -> {new_watermark}")
    finally:
        conn.close()
