from datetime import datetime
from typing import Optional
from pydantic import BaseModel


class UsecaseCreate(BaseModel):
    name: str
    instructions: str


class Usecase(BaseModel):
    id: int
    name: str
    instructions: str
    is_active: bool
    created_at: Optional[datetime] = None
