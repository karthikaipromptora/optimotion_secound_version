from enum import Enum
from typing import Optional
from pydantic import BaseModel


class CallStatus(str, Enum):
    pending = "pending"
    active = "active"
    completed = "completed"
    failed = "failed"
    no_answer = "no-answer"
    busy = "busy"
    cancelled = "cancelled"


class InboundCall(BaseModel):
    call_uuid: str
    caller_number: str
    called_number: str
    status: CallStatus = CallStatus.pending
    duration_secs: int = 0
    recording_id: Optional[str] = None
    recording_url: Optional[str] = None
    created_at: Optional[str] = None
