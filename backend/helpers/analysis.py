import json
import os
import re

from loguru import logger
from openai import AsyncOpenAI

from helpers.db import insert_analysis

_EXTRACTION_PROMPT = """You are a call analysis assistant. Read the following conversation transcript from a diagnostic centre inbound call and extract structured information.

Return ONLY a valid JSON object with these exact keys:
- summary: 2-3 sentence summary of what the call was about
- sentiment: one of "positive", "neutral", or "negative" based on the caller's overall tone
- customer_name: the caller's name if mentioned, otherwise null
- service_type: one of "home_collection", "branch_visit", or null if not applicable
- service_requested: the specific test, scan, or package the caller asked about, or null
- department: one of "pathology", "radiology", "health_package", "cardiology", "inquiry", or null
- preferred_branch: the branch name the caller preferred or was suggested, or null
- appointment_date: the date mentioned for the appointment (as a string), or null
- appointment_time: the time slot mentioned, or null
- urgency: one of "urgent", "normal", "flexible", or null
- call_outcome: one of "appointment_booked", "inquiry_only", "callback_requested", "incomplete"
- follow_up_required: true or false
- appointment_confirmed: true if the bot explicitly confirmed an appointment, false otherwise

Do not include any explanation or text outside the JSON object.

TRANSCRIPT:
{transcript}"""


def _format_transcript(turns: list) -> str:
    lines = []
    for turn in turns:
        role = "Caller" if turn.get("role") == "user" else "Vijay"
        lines.append(f"{role}: {turn.get('text', '').strip()}")
    return "\n".join(lines)


def _parse_llm_response(text: str) -> dict:
    text = text.strip()
    match = re.search(r"\{.*\}", text, re.DOTALL)
    if match:
        text = match.group(0)
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        logger.warning("Failed to parse analysis JSON — returning empty result")
        return {}


async def run_call_analysis(call_uuid: str, transcript: list) -> None:
    if not transcript:
        logger.info(f"[{call_uuid}] No transcript — skipping analysis")
        return

    formatted = _format_transcript(transcript)
    prompt = _EXTRACTION_PROMPT.format(transcript=formatted)

    client = AsyncOpenAI(
        api_key="local",
        base_url=os.getenv("LOCAL_LLM_URL", "http://164.52.198.104:8049/v1"),
    )

    try:
        response = await client.chat.completions.create(
            model="google/gemma-4-26B-A4B-it",
            messages=[{"role": "user", "content": prompt}],
            temperature=0.1,
            max_tokens=512,
        )
        raw = response.choices[0].message.content or ""
        data = _parse_llm_response(raw)
        if data:
            await insert_analysis(call_uuid, data)
            logger.info(f"[{call_uuid}] Call analysis stored — outcome={data.get('call_outcome')}")
        else:
            logger.warning(f"[{call_uuid}] Analysis returned empty data")
    except Exception as e:
        logger.error(f"[{call_uuid}] Call analysis failed: {e}")
