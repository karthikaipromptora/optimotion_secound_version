import asyncio
import base64
import json
import os
from datetime import datetime

import aiohttp
from fastapi import APIRouter, Query, Request, WebSocket
from fastapi.responses import JSONResponse, Response
from loguru import logger
from pipecat.runner.types import WebSocketRunnerArguments

from helpers.analysis import run_call_analysis
from helpers.bot import bot
from helpers.db import (
    get_call,
    insert_call,
    insert_transcript,
    update_call_duration,
    update_call_recording,
    update_call_status,
)

router = APIRouter()


# ── Helpers ────────────────────────────────────────────────────────────────────

def _get_server_url(request: Request) -> str:
    url = os.getenv("SERVER_URL", "").rstrip("/")
    if not url:
        host = request.headers.get("host", "")
        protocol = "https" if not host.startswith(("localhost", "127.0.0.1")) else "http"
        url = f"{protocol}://{host}"
    return url


async def _fetch_plivo_recording(session: aiohttp.ClientSession, call_uuid: str) -> dict | None:
    auth_id = os.getenv("PLIVO_AUTH_ID", "")
    auth_token = os.getenv("PLIVO_AUTH_TOKEN", "")
    url = f"https://api.plivo.com/v1/Account/{auth_id}/Recording/"
    params = {"call_uuid": call_uuid}
    try:
        async with session.get(url, params=params, auth=aiohttp.BasicAuth(auth_id, auth_token)) as resp:
            if resp.status != 200:
                logger.warning(f"[{call_uuid}] Plivo recording fetch failed — status={resp.status}")
                return None
            data = await resp.json()
            objects = data.get("objects", [])
            if not objects:
                logger.info(f"[{call_uuid}] No recording found on Plivo yet")
                return None
            rec = objects[0]
            return {
                "recording_id":  rec.get("recording_id", ""),
                "recording_url": rec.get("recording_url", ""),
            }
    except Exception as e:
        logger.error(f"[{call_uuid}] Error fetching Plivo recording: {e}")
        return None


# ── Answer webhook ─────────────────────────────────────────────────────────────

@router.get("/answer")
async def answer(
    request: Request,
    CallUUID: str = Query(None),
    From: str = Query(None),
    To: str = Query(None),
) -> Response:
    logger.info(f"Inbound call — uuid={CallUUID} from={From} to={To}")

    body_data = {}
    if From:      body_data["from"] = From
    if To:        body_data["to"] = To
    if CallUUID:  body_data["call_uuid"] = CallUUID

    if CallUUID:
        try:
            await insert_call(call_uuid=CallUUID, caller_number=From or "unknown", called_number=To or "unknown")
        except Exception as e:
            logger.warning(f"[{CallUUID}] Could not insert call record: {e}")

    server_url = _get_server_url(request)
    ws_base = server_url.replace("https://", "wss://").replace("http://", "ws://") + "/ws"

    body_b64 = base64.b64encode(json.dumps(body_data).encode()).decode()
    ws_url = f"{ws_base}?body={body_b64}"

    xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Record recordSession="true" fileFormat="mp3" maxLength="3600"/>
  <Stream bidirectional="true" keepCallAlive="true" contentType="audio/x-mulaw;rate=8000">
    {ws_url}
  </Stream>
</Response>"""

    logger.info(f"[{CallUUID}] Answer XML → ws={ws_url}")
    return Response(content=xml, media_type="application/xml")


# ── WebSocket ──────────────────────────────────────────────────────────────────

@router.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket, body: str = Query(None)):
    await websocket.accept()

    body_data: dict = {}
    if body:
        try:
            body_data = json.loads(base64.b64decode(body).decode("utf-8"))
        except Exception as e:
            logger.warning(f"Failed to decode body param: {e}")

    call_uuid = body_data.get("call_uuid")
    logger.info(f"WebSocket accepted — call_uuid={call_uuid}")

    if call_uuid:
        try:
            await update_call_status(call_uuid, "active")
        except Exception as e:
            logger.warning(f"[{call_uuid}] Could not set status active: {e}")

    transcript: list = []
    call_start = datetime.now()

    try:
        runner_args = WebSocketRunnerArguments(websocket=websocket, body=body_data)
        await bot(runner_args, transcript_out=transcript)
    except Exception as e:
        logger.error(f"[{call_uuid}] Bot error: {e}")
        await websocket.close()
    finally:
        if call_uuid:
            duration_secs = int((datetime.now() - call_start).total_seconds())
            try:
                await update_call_duration(call_uuid, duration_secs)
            except Exception as e:
                logger.warning(f"[{call_uuid}] Could not update duration: {e}")

        if call_uuid and transcript:
            try:
                await insert_transcript(call_uuid, transcript)
                logger.info(f"[{call_uuid}] Transcript stored — {len(transcript)} turns")
                asyncio.create_task(run_call_analysis(call_uuid, transcript))
            except Exception as e:
                logger.error(f"[{call_uuid}] Failed to store transcript: {e}")

        if call_uuid:
            try:
                row = await get_call(call_uuid)
                if (row or {}).get("status") in ("active", "pending"):
                    await update_call_status(call_uuid, "completed")
            except Exception as e:
                logger.warning(f"[{call_uuid}] Could not finalise call status: {e}")


# ── Hangup webhook ─────────────────────────────────────────────────────────────

@router.post("/hangup")
async def hangup(request: Request) -> JSONResponse:
    form = await request.form()
    call_uuid   = str(form.get("CallUUID",   "") or "")
    call_status = str(form.get("CallStatus", "") or "").lower()
    try:
        duration_secs = int(form.get("Duration", 0) or 0)
    except (ValueError, TypeError):
        duration_secs = 0

    logger.info(f"Hangup — uuid={call_uuid} status={call_status} duration={duration_secs}s")

    if call_uuid:
        try:
            await update_call_status(call_uuid, call_status or "completed")
        except Exception as e:
            logger.warning(f"[{call_uuid}] Could not update status: {e}")

        if duration_secs > 0:
            try:
                await update_call_duration(call_uuid, duration_secs)
            except Exception as e:
                logger.warning(f"[{call_uuid}] Could not update duration: {e}")

        async def _store_recording(call_uuid: str):
            await asyncio.sleep(3)
            try:
                rec = await _fetch_plivo_recording(request.app.state.session, call_uuid)
                if rec:
                    await update_call_recording(call_uuid, rec["recording_id"], rec["recording_url"])
                    logger.info(f"[{call_uuid}] Recording stored — id={rec['recording_id']}")
                else:
                    logger.warning(f"[{call_uuid}] Recording not found after delay")
            except Exception as e:
                logger.warning(f"[{call_uuid}] Recording fetch failed: {e}")

        asyncio.create_task(_store_recording(call_uuid))

    return JSONResponse({"status": "ok"})
