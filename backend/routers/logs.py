from fastapi import APIRouter
from fastapi.responses import JSONResponse

from helpers.db import get_analysis, get_call, get_calls, get_transcript

router = APIRouter(prefix="/logs")


@router.get("")
async def list_calls() -> JSONResponse:
    calls = await get_calls()
    return JSONResponse(calls)


@router.get("/{call_uuid}")
async def get_call_detail(call_uuid: str) -> JSONResponse:
    call = await get_call(call_uuid)
    if not call:
        return JSONResponse({"error": "Not found"}, status_code=404)
    transcript = await get_transcript(call_uuid)
    analysis = await get_analysis(call_uuid)
    return JSONResponse({"call": call, "transcript": transcript, "analysis": analysis})
