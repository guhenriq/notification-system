import asyncio
import logging
import random
import aio_pika
import json
import settings

from src.controllers import notification_service
from src.domain.enums.notification import NotificationStatus


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
aio_pika.logger.setLevel(logging.INFO)

async def worker_notification_entry():
    logger.info(f"🔄 Iniciando worker para a fila: {settings.RABBITMQ_QUEUE_NOTIFICATION_ENTRY}")
    
    try:
        logger.info("Conectando ao RabbitMQ...")
        connection = await aio_pika.connect_robust(settings.RABBITMQ_CONNECTION_STRING)
        logger.info("✅ Conectado ao RabbitMQ com sucesso!")
        
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=1)
        logger.info("✅ Canal configurado com QoS")

        try:
            queue = await channel.declare_queue(settings.RABBITMQ_QUEUE_NOTIFICATION_ENTRY, passive=True)
            logger.info(f"✅ Fila encontrada: {settings.RABBITMQ_QUEUE_NOTIFICATION_ENTRY}")
        except Exception as e:
            logger.warning(f"⚠️ Fila não encontrada, criando nova: {e}")
            queue = await channel.declare_queue(settings.RABBITMQ_QUEUE_NOTIFICATION_ENTRY, durable=True)
            logger.info(f"✅ Nova fila criada: {settings.RABBITMQ_QUEUE_NOTIFICATION_ENTRY}")
        
        logger.info("🔄 Iniciando consumo de mensagens...")
        async with queue.iterator() as queue_iter:
            async for message in queue_iter:
                try:
                    message_body = message.body.decode()
                    logger.info(f"📨 Mensagem recebida: {message_body}")

                    # Tentar fazer parse do JSON
                    try:
                        message_data = json.loads(message_body)
                        trace_id = message_data.get('traceId')
                    except json.JSONDecodeError:
                        logger.warning("⚠️ Mensagem não é JSON válido, usando corpo como trace_id")
                        trace_id = message_body
                    
                    if random.random() < 0.15:
                        await notification_service.update_status(trace_id, NotificationStatus.FALHA_PROCESSAMENTO_INICIAL)

                        await channel.default_exchange.publish(
                            aio_pika.Message(
                                body=message.body
                            ),
                            routing_key=settings.RABBITMQ_QUEUE_NOTIFICATION_RETRY
                        )

                        raise Exception("Falha simulada no processamento da mensagem")
                    
                    await asyncio.sleep(random.uniform(1, 1.5))
                    
                    await notification_service.update_status(trace_id, NotificationStatus.PROCESSADO_INTERMEDIARIO)

                    await channel.default_exchange.publish(
                        aio_pika.Message(
                            body=message.body
                        ),
                        routing_key=settings.RABBITMQ_QUEUE_NOTIFICATION_VALIDATION
                    )
                    
                    logger.info(f"✅ Mensagem processada com sucesso: {trace_id}")
                    await message.ack()
                        
                except Exception as e:
                    logger.error(f"❌ Erro ao processar mensagem: {e}")
                    await message.reject(requeue=False)
                    
    except Exception as e:
        logger.error(f"❌ Erro crítico no worker: {e}")
        # Aguardar um pouco antes de tentar reconectar
        await asyncio.sleep(5)
        raise e
                