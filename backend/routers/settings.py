from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from helpers.db import get_bot_settings, update_voice

router = APIRouter(prefix="/settings")


@router.get("")
async def get_settings() -> JSONResponse:
    return JSONResponse(await get_bot_settings())


@router.put("/voice")
async def set_voice(request: Request) -> JSONResponse:
    body = await request.json()
    voice = (body.get("voice") or "").strip().lower()
    if voice not in ("shubh", "simran"):
        return JSONResponse({"error": "voice must be 'shubh' or 'simran'"}, status_code=400)
    updated = await update_voice(voice)
    return JSONResponse(updated)
