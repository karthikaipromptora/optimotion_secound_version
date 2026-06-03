from enum import Enum
from pydantic import BaseModel


class TranscriptRole(str, Enum):
    user = "user"
    assistant = "assistant"


class TranscriptTurn(BaseModel):
    role: TranscriptRole
    text: str
    index: int
