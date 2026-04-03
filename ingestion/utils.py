# ingestion/utils.py

import os
import psycopg2
from dotenv import load_dotenv

load_dotenv()

def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "opendota_db"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
    )

def get_watermark(conn) -> int:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT value FROM public.pipeline_state WHERE key = 'last_match_id'"
        )
        row = cur.fetchone()
        return row[0] if row else 0
    
def update_watermark(conn, match_id: int) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO public.pipeline_state (key, value, updated_at)
            VALUES ('last_match_id', %s, NOW())
            ON CONFLICT (key) DO UPDATE
                SET value = EXCLUDED.value,
                    updated_at = NOW()
            """,
            (match_id,),
        )
    conn.commit()
