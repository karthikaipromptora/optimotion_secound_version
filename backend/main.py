import sys
from contextlib import asynccontextmanager
from pathlib import Path

import aiohttp
import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from loguru import logger

from helpers.db import close_db, init_db
from routers.inbound import router as inbound_router
from routers.logs import router as logs_router
from routers.settings import router as settings_router
from routers.usecases import router as usecases_router

# ── Logging ────────────────────────────────────────────────────────────────────

logger.remove()


def _log_filter(record):
    level = record["level"].no
    name  = record["name"]
    msg   = record["message"]
    if level >= 30:
        return True
    if name.startswith(("helpers", "routers", "__main__")):
        return level >= 20
    if "TRANSCRIPTION:" in msg or "Generating TTS:" in msg:
        return True
    return False


logger.add(
    sys.stderr,
    filter=_log_filter,
    format="<green>{time:HH:mm:ss}</green> | <level>{level:<8}</level> | {message}",
    colorize=True,
)

# ── Lifespan ───────────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    app.state.session = aiohttp.ClientSession()
    yield
    await app.state.session.close()
    await close_db()


# ── App ────────────────────────────────────────────────────────────────────────

app = FastAPI(title="Vijaya Diagnostic Centre — Inbound Call Bot", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

_static_dir = Path(__file__).parent.parent / "frontend" / "static"
app.mount("/static", StaticFiles(directory=_static_dir), name="static")


@app.get("/")
async def dashboard() -> FileResponse:
    return FileResponse(_static_dir / "index.html")


# ── Routers ────────────────────────────────────────────────────────────────────

app.include_router(inbound_router)
app.include_router(logs_router)
app.include_router(settings_router)
app.include_router(usecases_router)


# ── Entry point ────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=8022)
