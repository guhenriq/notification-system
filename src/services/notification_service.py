import uuid
import settings

from src.infra.repositories import InMemoryNotificationRepo
from src.domain.enums.notification import NotificationStatus
from src.infra.providers.rabbitmq import RabbitMQProvider


class NotificationService:

    def __init__(self, repository: InMemoryNotificationRepo, messaging_provider: RabbitMQProvider):
        self.repository = repository
        self.messaging_provider = messaging_provider
    
    async def send_notification(self, notification):
        if not notification.get('mensagemId'):
            notification['mensagemId'] = str(uuid.uuid4())

        notification['traceId'] = str(uuid.uuid4())
        notification['status'] = NotificationStatus.RECEBIDO.value

        print(f"💾 Salvando notificação: {notification['traceId']}")
        created_notification = self.repository.save(notification)
        
        print(f"📤 Enviando mensagem para fila: {settings.RABBITMQ_QUEUE_NOTIFICATION_ENTRY}")
        print(f"📤 Conteúdo da mensagem: {created_notification}")
        await self.messaging_provider.publish(
            created_notification, settings.RABBITMQ_QUEUE_NOTIFICATION_ENTRY)
        
        print(f"✅ Notificação enviada com sucesso: {notification['traceId']}")
        return created_notification
    
    async def get_notification_status(self, trace_id: str):
        notification = self.repository.get_by_trace_id(trace_id)

        if not notification:
            return None
        
        return notification[0]
    
    async def update_status(self, trace_id: str, status: NotificationStatus):
        print(f"🔄 Atualizando status da notificação {trace_id} para {status.value}")
        return self.repository.update_status(trace_id, status)
    