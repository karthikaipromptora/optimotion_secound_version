import os
from datetime import date, datetime

import asyncpg
from dotenv import load_dotenv
from loguru import logger

load_dotenv()

_pool: asyncpg.Pool | None = None


def get_pool() -> asyncpg.Pool:
    if _pool is None:
        raise RuntimeError("Database pool not initialised — call init_db() first")
    return _pool


def _row(r) -> dict | None:
    if not r:
        return None
    out = {}
    for k, v in dict(r).items():
        out[k] = v.isoformat() if isinstance(v, (datetime, date)) else v
    return out


async def init_db():
    global _pool
    _pool = await asyncpg.create_pool(
        os.getenv("DATABASE_URL"),
        min_size=5,
        max_size=25,
        statement_cache_size=0,
    )
    async with _pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS calls (
                call_uuid      TEXT PRIMARY KEY,
                caller_number  TEXT NOT NULL,
                called_number  TEXT NOT NULL,
                status         TEXT NOT NULL DEFAULT 'pending',
                duration_secs  INTEGER NOT NULL DEFAULT 0,
                recording_id   TEXT,
                recording_url  TEXT,
                created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS transcripts (
                id          SERIAL PRIMARY KEY,
                call_uuid   TEXT REFERENCES calls(call_uuid),
                role        TEXT NOT NULL,
                text        TEXT NOT NULL,
                turn_index  INTEGER NOT NULL
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS usecases (
                id           SERIAL PRIMARY KEY,
                name         TEXT NOT NULL,
                instructions TEXT NOT NULL,
                is_active    BOOLEAN NOT NULL DEFAULT FALSE,
                created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS call_analysis (
                id                   SERIAL PRIMARY KEY,
                call_uuid            TEXT UNIQUE REFERENCES calls(call_uuid) ON DELETE CASCADE,
                summary              TEXT,
                sentiment            TEXT,
                customer_name        TEXT,
                service_type         TEXT,
                service_requested    TEXT,
                department           TEXT,
                preferred_branch     TEXT,
                appointment_date     TEXT,
                appointment_time     TEXT,
                urgency              TEXT,
                call_outcome         TEXT,
                follow_up_required   BOOLEAN,
                appointment_confirmed BOOLEAN,
                processed_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS bot_settings (
                id     INTEGER PRIMARY KEY DEFAULT 1,
                voice  TEXT NOT NULL DEFAULT 'shubh',
                CHECK (id = 1)
            )
        """)
        await conn.execute("""
            INSERT INTO bot_settings (id, voice) VALUES (1, 'shubh')
            ON CONFLICT (id) DO NOTHING
        """)
    logger.info("Database initialised — all tables ready")


async def close_db():
    if _pool:
        await _pool.close()
