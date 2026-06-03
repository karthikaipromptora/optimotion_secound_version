from .base import _row, get_pool


async def create_usecase(name: str, instructions: str) -> dict:
    async with get_pool().acquire() as conn:
        row = await conn.fetchrow(
            "INSERT INTO usecases (name, instructions) VALUES ($1, $2) RETURNING *",
            name, instructions,
        )
    return _row(row)


async def get_usecases() -> list:
    async with get_pool().acquire() as conn:
        rows = await conn.fetch("SELECT * FROM usecases ORDER BY created_at DESC")
    return [_row(r) for r in rows]


async def get_active_usecase() -> dict | None:
    async with get_pool().acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM usecases WHERE is_active = TRUE LIMIT 1")
    return _row(row)


async def activate_usecase(usecase_id: int) -> bool:
    async with get_pool().acquire() as conn:
        async with conn.transaction():
            await conn.execute("UPDATE usecases SET is_active = FALSE")
            result = await conn.execute(
                "UPDATE usecases SET is_active = TRUE WHERE id = $1", usecase_id,
            )
    return result == "UPDATE 1"


async def update_usecase(usecase_id: int, name: str, instructions: str) -> dict | None:
    async with get_pool().acquire() as conn:
        row = await conn.fetchrow(
            "UPDATE usecases SET name=$1, instructions=$2 WHERE id=$3 RETURNING *",
            name, instructions, usecase_id,
        )
    return _row(row)


async def deactivate_usecase(usecase_id: int) -> bool:
    async with get_pool().acquire() as conn:
        result = await conn.execute(
            "UPDATE usecases SET is_active = FALSE WHERE id = $1 AND is_active = TRUE",
            usecase_id,
        )
    return result == "UPDATE 1"


async def delete_usecase(usecase_id: int) -> bool:
    async with get_pool().acquire() as conn:
        result = await conn.execute(
            "DELETE FROM usecases WHERE id = $1 AND is_active = FALSE", usecase_id,
        )
    return result == "DELETE 1"
