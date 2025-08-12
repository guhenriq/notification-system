from fastapi import HTTPException
from src.services.notification_service import NotificationService
from src.api.schemas import Notification, NotificationResponse

class SendNotificationController:

    def __init__(
        self, 
        notification_service: NotificationService, 
    ):
        self.notification_service = notification_service

    async def handle(self, notification: Notification):
        try:
            result = await self.notification_service.send_notification(
                notification.model_dump()
            )
            
            return NotificationResponse(
                mensagemId=result['mensagemId'],
                traceId=result['traceId']
            )
        except Exception as e:
            print(e)
            raise HTTPException(status_code=500, detail="Ocorreu um erro ao enviar notificação")
    