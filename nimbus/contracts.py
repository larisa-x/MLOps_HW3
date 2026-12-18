from dataclasses import dataclass
from typing import Annotated, Literal

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, StringConstraints

Identifier = Annotated[str, StringConstraints(min_length=1, max_length=96, pattern=r"^[a-zA-Z0-9_.:-]+$")]
Short = Annotated[str, StringConstraints(min_length=1, max_length=240, strip_whitespace=True)]
Body = Annotated[str, StringConstraints(min_length=1, max_length=2500, strip_whitespace=True)]
Query = Annotated[str, StringConstraints(min_length=1, max_length=500, strip_whitespace=True)]
ServiceId = Literal["upload", "auth", "search"]
Priority = Literal["P1", "P2", "P3"]

SERVICE_IDS = ("upload", "auth", "search")
FAULTS = ("lost_write_response_once", "stale_vector_memory")


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class MessageIn(Strict):
    text: Body


class MemoryIn(Strict):
    value: Short


class TicketDraft(Strict):
    service_id: ServiceId
    subject: Short
    description: Body
    priority: Priority = "P3"


class SearchArgs(Strict):
    query: Query


class StatusArgs(Strict):
    service_id: ServiceId


class TicketArgs(Strict):
    ticket_id: Identifier


class EmptyArgs(Strict):
    pass


@dataclass
class Identity:
    user_id: str
    tenant_id: str
    role: str
    token: str = ""


class ToolError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
        self.message = message


def authenticate(authorization, settings):
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="Требуется заголовок Authorization: Bearer <token>")
    token = authorization.split(" ", 1)[1].strip()
    user_id = settings.tokens.get(token)
    if user_id is None:
        raise HTTPException(status_code=401, detail="Неизвестный токен")
    ident = settings.identity_by_user(user_id)
    if ident is None:
        raise HTTPException(status_code=401, detail="Неизвестный пользователь")
    return Identity(user_id=ident["user_id"], tenant_id=ident["tenant_id"], role=ident["role"], token=token)


def check_eval_access(settings, eval_key_header):
    if settings.live:
        raise HTTPException(status_code=404, detail="Недоступно в live")
    if settings.eval_key and eval_key_header != settings.eval_key:
        raise HTTPException(status_code=403, detail="Неверный ключ оценки")
