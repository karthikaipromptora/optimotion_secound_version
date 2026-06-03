from .base import _row, get_pool


async def insert_call(call_uuid: str, caller_number: str, called_number: str):
    async with get_pool().acquire() as conn:
        await conn.execute(
            "INSERT INTO calls (call_uuid, caller_number, called_number) VALUES ($1, $2, $3)",
            call_uuid, caller_number, called_number,
        )


async def update_call_status(call_uuid: str, status: str):
    async with get_pool().acquire() as conn:
        await conn.execute(
            "UPDATE calls SET status=$1 WHERE call_uuid=$2",
            status, call_uuid,
        )


async def update_call_duration(call_uuid: str, duration_secs: int):
    async with get_pool().acquire() as conn:
        await conn.execute(
            "UPDATE calls SET duration_secs=$1 WHERE call_uuid=$2",
            duration_secs, call_uuid,
        )


async def update_call_recording(call_uuid: str, recording_id: str, recording_url: str):
    async with get_pool().acquire() as conn:
        await conn.execute(
            "UPDATE calls SET recording_id=$1, recording_url=$2 WHERE call_uuid=$3",
            recording_id, recording_url, call_uuid,
        )


async def get_call(call_uuid: str) -> dict | None:
    async with get_pool().acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM calls WHERE call_uuid=$1", call_uuid)
    return _row(row)


async def get_calls() -> list:
    async with get_pool().acquire() as conn:
        rows = await conn.fetch("""
            SELECT
                c.*,
                a.summary, a.sentiment, a.customer_name,
                a.service_type, a.service_requested, a.department,
                a.preferred_branch, a.appointment_date, a.appointment_time,
                a.urgency, a.call_outcome, a.follow_up_required, a.appointment_confirmed
            FROM calls c
            LEFT JOIN call_analysis a ON a.call_uuid = c.call_uuid
            ORDER BY c.created_at DESC
        """)
    return [_row(r) for r in rows]
