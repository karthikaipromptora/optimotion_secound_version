from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from helpers.db import (
    activate_usecase,
    create_usecase,
    deactivate_usecase,
    delete_usecase,
    get_usecases,
    update_usecase,
)

router = APIRouter(prefix="/usecases")


@router.get("")
async def list_usecases() -> JSONResponse:
    return JSONResponse(await get_usecases())


@router.post("")
async def create_usecase_endpoint(request: Request) -> JSONResponse:
    body = await request.json()
    name         = (body.get("name")         or "").strip()
    instructions = (body.get("instructions") or "").strip()
    if not name or not instructions:
        return JSONResponse({"error": "name and instructions are required"}, status_code=400)
    usecase = await create_usecase(name, instructions)
    return JSONResponse(usecase, status_code=201)


@router.put("/{usecase_id}")
async def update_usecase_endpoint(usecase_id: int, request: Request) -> JSONResponse:
    body = await request.json()
    name         = (body.get("name")         or "").strip()
    instructions = (body.get("instructions") or "").strip()
    if not name or not instructions:
        return JSONResponse({"error": "name and instructions are required"}, status_code=400)
    usecase = await update_usecase(usecase_id, name, instructions)
    if not usecase:
        return JSONResponse({"error": "Usecase not found"}, status_code=404)
    return JSONResponse(usecase)


@router.put("/{usecase_id}/activate")
async def activate_usecase_endpoint(usecase_id: int) -> JSONResponse:
    ok = await activate_usecase(usecase_id)
    if not ok:
        return JSONResponse({"error": "Usecase not found"}, status_code=404)
    return JSONResponse({"status": "ok"})


@router.put("/{usecase_id}/deactivate")
async def deactivate_usecase_endpoint(usecase_id: int) -> JSONResponse:
    ok = await deactivate_usecase(usecase_id)
    if not ok:
        return JSONResponse({"error": "Usecase not found or not currently active"}, status_code=400)
    return JSONResponse({"status": "ok"})


@router.delete("/{usecase_id}")
async def delete_usecase_endpoint(usecase_id: int) -> JSONResponse:
    ok = await delete_usecase(usecase_id)
    if not ok:
        return JSONResponse(
            {"error": "Cannot delete an active usecase. Deactivate it first."},
            status_code=400,
        )
    return JSONResponse({"status": "ok"})
