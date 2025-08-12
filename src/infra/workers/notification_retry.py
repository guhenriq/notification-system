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

async def worker_notification_retry():
    logger.info(f"🔄 Iniciando worker para a fila: {settings.RABBITMQ_QUEUE_NOTIFICATION_RETRY}")
    
    try:
        logger.info("Conectando ao RabbitMQ...")
        connection = await aio_pika.connect_robust(settings.RABBITMQ_CONNECTION_STRING)
        logger.info("✅ Conectado ao RabbitMQ com sucesso!")
        
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=1)
        logger.info("✅ Canal configurado com QoS")

        try:
            queue = await channel.declare_queue(settings.RABBITMQ_QUEUE_NOTIFICATION_RETRY, passive=True)
            logger.info(f"✅ Fila encontrada: {settings.RABBITMQ_QUEUE_NOTIFICATION_RETRY}")
        except Exception as e:
            logger.warning(f"⚠️ Fila não encontrada, criando nova: {e}")
            queue = await channel.declare_queue(settings.RABBITMQ_QUEUE_NOTIFICATION_RETRY, durable=True)
            logger.info(f"✅ Nova fila criada: {settings.RABBITMQ_QUEUE_NOTIFICATION_RETRY}")
        
        logger.info("🔄 Iniciando consumo de mensagens...")
        async with queue.iterator() as queue_iter:
            async for message in queue_iter:
                try:
                    await asyncio.sleep(3)

                    message_body = message.body.decode()
                    logger.info(f"📨 Mensagem recebida: {message_body}")

                    try:
                        message_data = json.loads(message_body)
                        trace_id = message_data.get('traceId')
                    except json.JSONDecodeError:
                        logger.warning("⚠️ Mensagem não é JSON válido, usando corpo como trace_id")
                        trace_id = message_body
                    
                    if random.random() < 0.20:
                        logger.error("❌ Falha simulada no processamento da mensagem")
                        await notification_service.update_status(trace_id, NotificationStatus.FALHA_FINAL_REPROCESSAMENTO)
                        raise Exception("Falha simulada no processamento da mensagem")
                    
                    await notification_service.update_status(trace_id, NotificationStatus.REPROCESSADO_COM_SUCESSO)
                    
                    logger.info(f"✅ Mensagem processada com sucesso: {trace_id}")
                    await message.ack()
                        
                except Exception as e:
                    logger.error(f"❌ Erro ao processar mensagem: {e}")
                    await message.reject(requeue=False)
                    
    except Exception as e:
        logger.error(f"❌ Erro crítico no worker: {e}")
        await asyncio.sleep(5)
        raise e
                