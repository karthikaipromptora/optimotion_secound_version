from .base import _row, get_pool


async def insert_analysis(call_uuid: str, data: dict) -> dict | None:
    pool = get_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO call_analysis (
                call_uuid, summary, sentiment, customer_name,
                service_type, service_requested, department,
                preferred_branch, appointment_date, appointment_time,
                urgency, call_outcome, follow_up_required, appointment_confirmed
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
            ON CONFLICT (call_uuid) DO UPDATE SET
                summary              = EXCLUDED.summary,
                sentiment            = EXCLUDED.sentiment,
                customer_name        = EXCLUDED.customer_name,
                service_type         = EXCLUDED.service_type,
                service_requested    = EXCLUDED.service_requested,
                department           = EXCLUDED.department,
                preferred_branch     = EXCLUDED.preferred_branch,
                appointment_date     = EXCLUDED.appointment_date,
                appointment_time     = EXCLUDED.appointment_time,
                urgency              = EXCLUDED.urgency,
                call_outcome         = EXCLUDED.call_outcome,
                follow_up_required   = EXCLUDED.follow_up_required,
                appointment_confirmed = EXCLUDED.appointment_confirmed,
                processed_at         = NOW()
            RETURNING *
            """,
            call_uuid,
            data.get("summary"),
            data.get("sentiment"),
            data.get("customer_name"),
            data.get("service_type"),
            data.get("service_requested"),
            data.get("department"),
            data.get("preferred_branch"),
            data.get("appointment_date"),
            data.get("appointment_time"),
            data.get("urgency"),
            data.get("call_outcome"),
            data.get("follow_up_required"),
            data.get("appointment_confirmed"),
        )
        return _row(row)


async def get_analysis(call_uuid: str) -> dict | None:
    pool = get_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM call_analysis WHERE call_uuid = $1",
            call_uuid,
        )
        return _row(row)
