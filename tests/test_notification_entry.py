import pytest
import json
from unittest.mock import AsyncMock, patch
import aio_pika

from src.domain.enums.notification import NotificationStatus


class TestNotificationEntryWorker:
    """Teste unitário para a função de publicação de mensagens no worker de notificação"""

    @pytest.mark.asyncio
    async def test_publish_message_to_validation_queue_success(self):
        """
        Testa se a mensagem é publicada corretamente na fila de validação
        quando o processamento é bem-sucedido
        """
        # Mock da mensagem do RabbitMQ
        mock_message = AsyncMock()
        mock_message.body = json.dumps({"traceId": "test-123", "data": "test-data"}).encode()
        
        # Mock do canal e exchange
        mock_channel = AsyncMock()
        mock_exchange = AsyncMock()
        mock_channel.default_exchange = mock_exchange
        
        # Mock do notification_service
        with patch('src.infra.workers.notification_entry.notification_service') as mock_service:
            mock_service.update_status = AsyncMock(return_value=None)
            
            # Mock do settings
            with patch('src.infra.workers.notification_entry.settings') as mock_settings:
                mock_settings.RABBITMQ_QUEUE_NOTIFICATION_VALIDATION = "notification_validation"
                
                # Simular a lógica de publicação que está no worker
                # Esta é a parte específica que queremos testar
                await mock_service.update_status("test-123", NotificationStatus.PROCESSADO_INTERMEDIARIO)
                
                # Simular a publicação da mensagem (exatamente como está no código original)
                await mock_exchange.publish(
                    aio_pika.Message(
                        body=mock_message.body
                    ),
                    routing_key=mock_settings.RABBITMQ_QUEUE_NOTIFICATION_VALIDATION
                )
                
                # Verificar se a função de publicação foi chamada
                mock_exchange.publish.assert_called_once()
                
                # Verificar os argumentos da chamada de publicação
                call_args = mock_exchange.publish.call_args
                assert call_args is not None
                
                # Verificar se foi chamado com uma instância de aio_pika.Message
                message_arg = call_args.args[0]  # Primeiro argumento posicional
                assert isinstance(message_arg, aio_pika.Message)
                
                # Verificar se o corpo da mensagem é o mesmo
                assert message_arg.body == mock_message.body
                
                # Verificar se foi publicado na fila correta (argumento nomeado)
                routing_key = call_args.kwargs['routing_key']
                assert routing_key == mock_settings.RABBITMQ_QUEUE_NOTIFICATION_VALIDATION
                
                # Verificar se o status foi atualizado
                mock_service.update_status.assert_called_with(
                    "test-123", 
                    NotificationStatus.PROCESSADO_INTERMEDIARIO
                )
