from .base import _row, get_pool

VALID_VOICES = {"shubh", "simran"}


async def get_bot_settings() -> dict:
    async with get_pool().acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM bot_settings WHERE id = 1")
    return _row(row) or {"id": 1, "voice": "shubh"}


async def update_voice(voice: str) -> dict:
    if voice not in VALID_VOICES:
        raise ValueError(f"Invalid voice '{voice}'. Must be one of: {VALID_VOICES}")
    async with get_pool().acquire() as conn:
        row = await conn.fetchrow(
            "UPDATE bot_settings SET voice = $1 WHERE id = 1 RETURNING *",
            voice,
        )
    return _row(row)
