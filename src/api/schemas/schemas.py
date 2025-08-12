from typing import Optional, Literal
from pydantic import BaseModel


class Notification(BaseModel):
    mensagemId: Optional[str] = None
    conteudoMensagem: str
    tipoNotificacao: Literal["email", "sms", "push"]


class NotificationResponse(BaseModel):
    mensagemId: str
    traceId: str


class NotificationStatusResponse(BaseModel):
    traceId: str
    mensagemId: str
    conteudoMensagem: str
    tipoNotificacao: str
    status: str
