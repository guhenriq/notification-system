import uvicorn
import logging
import threading
import time
import asyncio

from src.infra.workers.notification_entry import worker_notification_entry
from src.infra.workers.notification_retry import worker_notification_retry
from src.infra.workers.notification_validation import worker_notification_validation
from src.infra.workers.notification_dlq import worker_notification_dlq

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def run_worker_entry():
    """Executa o worker de entrada em uma thread separada"""
    logger.info("🔄 Iniciando worker de entrada...")
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(worker_notification_entry())
    except Exception as e:
        logger.error(f"❌ Erro no worker de entrada: {e}")
    finally:
        loop.close()

def run_worker_retry():
    """Executa o worker de retry em uma thread separada"""
    logger.info("🔄 Iniciando worker de retry...")
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(worker_notification_retry())
    except Exception as e:
        logger.error(f"❌ Erro no worker de retry: {e}")
    finally:
        loop.close()

def run_worker_validation():
    """Executa o worker de validação em uma thread separada"""
    logger.info("🔄 Iniciando worker de validação...")
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(worker_notification_validation())
    except Exception as e:
        logger.error(f"❌ Erro no worker de validação: {e}")
    finally:
        loop.close()

def run_worker_dlq():
    """Executa o worker de DLQ em uma thread separada"""
    logger.info("🔄 Iniciando worker de DLQ...")
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(worker_notification_dlq())
    except Exception as e:
        logger.error(f"❌ Erro no worker de DLQ: {e}")
    finally:
        loop.close()

if __name__ == "__main__":
    logger.info("🚀 Iniciando aplicação...")
    
    thread_api = threading.Thread(
        target=uvicorn.run, 
        args=("src.api.config.app:app",), 
        kwargs={"host": "0.0.0.0", "port": 8000, "reload": False}, 
        daemon=True
    )
    thread_api.start()
    logger.info("✅ API iniciada")

    time.sleep(2)

    # Iniciar workers com delays maiores para evitar conflitos de conexão
    thread_notification_entry = threading.Thread(target=run_worker_entry, daemon=True)
    thread_notification_entry.start()
    logger.info("✅ Worker de entrada iniciado")
    
    # Aguardar mais tempo entre workers para evitar conflitos
    time.sleep(5)
    
    thread_notification_retry = threading.Thread(target=run_worker_retry, daemon=True)
    thread_notification_retry.start()
    logger.info("✅ Worker de retry iniciado")

    # Aguardar mais tempo antes do terceiro worker
    time.sleep(5)
    
    thread_notification_validation = threading.Thread(target=run_worker_validation, daemon=True)
    thread_notification_validation.start()
    logger.info("✅ Worker de validação iniciado")

    time.sleep(5)
    
    thread_notification_dlq = threading.Thread(target=run_worker_dlq, daemon=True)
    thread_notification_dlq.start()
    logger.info("✅ Worker de DLQ iniciado")

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logger.info("⚠️ Interrupção detectada, finalizando...")
    finally:
        logger.info("✅ Aplicação finalizada")



