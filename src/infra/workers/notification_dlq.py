import asyncio
import logging
import aio_pika
import settings


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
aio_pika.logger.setLevel(logging.INFO)

async def worker_notification_dlq():
    logger.info(f"🔄 Iniciando worker para a fila: {settings.RABBITMQ_QUEUE_NOTIFICATION_DLQ}")
    
    try:
        logger.info("Conectando ao RabbitMQ...")
        # Aguardar um pouco antes de conectar para evitar conflitos
        await asyncio.sleep(2)
        
        connection = await aio_pika.connect_robust(settings.RABBITMQ_CONNECTION_STRING)
        logger.info("✅ Conectado ao RabbitMQ com sucesso!")
        
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=1)
        logger.info("✅ Canal configurado com QoS")

        try:
            queue = await channel.declare_queue(settings.RABBITMQ_QUEUE_NOTIFICATION_DLQ, passive=True)
            logger.info(f"✅ Fila encontrada: {settings.RABBITMQ_QUEUE_NOTIFICATION_DLQ}")
        except Exception as e:
            logger.warning(f"⚠️ Fila não encontrada, criando nova: {e}")
            try:
                queue = await channel.declare_queue(settings.RABBITMQ_QUEUE_NOTIFICATION_DLQ, durable=True)
                logger.info(f"✅ Nova fila criada: {settings.RABBITMQ_QUEUE_NOTIFICATION_DLQ}")
            except Exception as create_error:
                logger.error(f"❌ Erro ao criar fila: {create_error}")
                queue = await channel.declare_queue(settings.RABBITMQ_QUEUE_NOTIFICATION_DLQ)
                logger.info(f"✅ Fila criada sem durable: {settings.RABBITMQ_QUEUE_NOTIFICATION_DLQ}")
        
        logger.info("🔄 Iniciando consumo de mensagens...")
        async with queue.iterator() as queue_iter:
            async for message in queue_iter:
                try:
                    message_body = message.body.decode()
                    logger.info(f"📨 Mensagem recebida na DLQ: {message_body}")
                    logger.warning("⚠️ Mensagem movida para DLQ e não será mais processada")                
                except Exception as e:
                    logger.error(f"❌ Erro ao processar mensagem: {e}")
                    await message.reject(requeue=False)
                    
    except Exception as e:
        logger.error(f"❌ Erro crítico no worker: {e}")
        logger.error(f"Tipo do erro: {type(e)}")
        await asyncio.sleep(10)
        raise e
                