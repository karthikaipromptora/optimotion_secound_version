from .base import _row, get_pool


async def insert_transcript(call_uuid: str, turns: list[dict]):
    async with get_pool().acquire() as conn:
        await conn.executemany(
            "INSERT INTO transcripts (call_uuid, role, text, turn_index) VALUES ($1, $2, $3, $4)",
            [(call_uuid, t["role"], t["text"], t["index"]) for t in turns],
        )


async def get_transcript(call_uuid: str) -> list:
    async with get_pool().acquire() as conn:
        rows = await conn.fetch(
            "SELECT * FROM transcripts WHERE call_uuid=$1 ORDER BY turn_index ASC",
            call_uuid,
        )
    return [_row(r) for r in rows]
