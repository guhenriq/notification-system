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

async def worker_notification_validation():
    logger.info(f"🔄 Iniciando worker para a fila: {settings.RABBITMQ_QUEUE_NOTIFICATION_VALIDATION}")
    
    try:
        logger.info("Conectando ao RabbitMQ...")
        await asyncio.sleep(2)
        
        connection = await aio_pika.connect_robust(settings.RABBITMQ_CONNECTION_STRING)
        logger.info("✅ Conectado ao RabbitMQ com sucesso!")
        
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=1)
        logger.info("✅ Canal configurado com QoS")

        try:
            queue = await channel.declare_queue(settings.RABBITMQ_QUEUE_NOTIFICATION_VALIDATION, passive=True)
            logger.info(f"✅ Fila encontrada: {settings.RABBITMQ_QUEUE_NOTIFICATION_VALIDATION}")
        except Exception as e:
            logger.warning(f"⚠️ Fila não encontrada, criando nova: {e}")
            try:
                queue = await channel.declare_queue(settings.RABBITMQ_QUEUE_NOTIFICATION_VALIDATION, durable=True)
                logger.info(f"✅ Nova fila criada: {settings.RABBITMQ_QUEUE_NOTIFICATION_VALIDATION}")
            except Exception as create_error:
                logger.error(f"❌ Erro ao criar fila: {create_error}")
                queue = await channel.declare_queue(settings.RABBITMQ_QUEUE_NOTIFICATION_VALIDATION)
                logger.info(f"✅ Fila criada sem durable: {settings.RABBITMQ_QUEUE_NOTIFICATION_VALIDATION}")
        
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
                    
                    if random.random() < 0.5:
                        await notification_service.update_status(trace_id, NotificationStatus.FALHA_ENVIO_FINAL)
                        raise Exception("Falha simulada no processamento da mensagem")
                    
                    tipo_notificacao = message_data.get('tipoNotificacao')

                    if tipo_notificacao == 'email':
                        logger.info("🔄 Aguardando 1 a 1.5 segundos para enviar email...")
                        await asyncio.sleep(random.uniform(1, 1.5))
                    elif tipo_notificacao == 'sms':
                        logger.info("🔄 Aguardando 2 a 2.5 segundos para enviar SMS...")
                        await asyncio.sleep(random.uniform(2, 2.5))
                    elif tipo_notificacao == 'push':
                        logger.info("🔄 Aguardando 0.5 a 1 segundos para enviar push...")
                        await asyncio.sleep(random.uniform(0.5, 1))

                    logger.info("🔄 Mensagem enviada com sucesso")
                    await notification_service.update_status(trace_id, NotificationStatus.ENVIADO_COM_SUCESSO)
                    
                    logger.info(f"✅ Mensagem processada com sucesso: {trace_id}")
                    await message.ack()
                        
                except Exception as e:
                    logger.error(f"❌ Erro ao processar mensagem: {e}")

                    await channel.default_exchange.publish(
                        aio_pika.Message(
                            body=message.body
                        ),
                        routing_key=settings.RABBITMQ_QUEUE_NOTIFICATION_DLQ
                    )

                    await message.reject(requeue=False)
                    
    except Exception as e:
        logger.error(f"❌ Erro crítico no worker: {e}")
        logger.error(f"Tipo do erro: {type(e)}")
        # Aguardar mais tempo antes de tentar reconectar
        await asyncio.sleep(10)
        raise e
                