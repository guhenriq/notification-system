import asyncio
import json
import aio_pika
import settings

from typing import Callable


class RabbitMQProvider:

    def __init__(self):
        self.connection_string = settings.RABBITMQ_CONNECTION_STRING

    async def publish(self, message, routing_key: str):
        connection = await aio_pika.connect_robust(self.connection_string)
        async with connection:
            channel = await connection.channel()
            
            if isinstance(message, dict):
                message_body = json.dumps(message, ensure_ascii=False)
            else:
                message_body = str(message)
                
            await channel.default_exchange.publish(
                aio_pika.Message(body=message_body.encode('utf-8')),
                routing_key=routing_key
            )

    async def consume(self, queue_name: str, callback: Callable, config: dict):
        connection = await aio_pika.connect_robust(self.connection_string)
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=config.get('prefetch_count', 1))

        try:
            queue = await channel.declare_queue(queue_name, passive=True)
        except aio_pika.exceptions.QueueEmpty:
            queue = await channel.declare_queue(queue_name, durable=True)
        
        print(f"🔗 Conectado à fila: {queue_name}")
        await queue.consume(callback)

        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            print("🛑 Conexão cancelada, fechando...")
            await connection.close()
        except Exception as e:
            print(f"❌ Erro na conexão: {e}")
            await connection.close()
            raise e
