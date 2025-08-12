from fastapi import HTTPException
from src.services.notification_service import NotificationService
from src.api.schemas import NotificationStatusResponse


class GetNotificationStatusController:

    def __init__(self, service: NotificationService):
        self.service = service

    async def handle(self, trace_id: str):
        try:
            notification = await self.service.get_notification_status(trace_id)

            if not notification:
                raise HTTPException(status_code=404, detail="Notificação não encontrada")

            return NotificationStatusResponse(
                traceId=notification['traceId'],
                mensagemId=notification['mensagemId'],
                conteudoMensagem=notification['conteudoMensagem'],
                tipoNotificacao=notification['tipoNotificacao'],
                status=notification['status']
            )
        except Exception as e:
            print(e)
            
            if isinstance(e, HTTPException):
                raise e

            raise HTTPException(status_code=500, detail="Ocorreu um erro ao buscar status da notificação")
    