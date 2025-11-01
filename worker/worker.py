# worker/worker.py
"""
Worker que consume tareas de RabbitMQ, las procesa y publica
resultados en la cola 'results'.
"""

import json
import time
import os
import traceback
from concurrent.futures import ThreadPoolExecutor

import pika


RABBIT_URL = os.getenv("RABBIT_URL", "amqp://guest:guest@localhost:5672/")

params = pika.URLParameters(RABBIT_URL)

executor = ThreadPoolExecutor(max_workers=4)


def process_task(task):
    """Simula el procesamiento de una tarea y publica el resultado."""
    try:
        print("Procesando:", task)
        # simulación de trabajo
        time.sleep(2)
        result = {
            "task_id": task["task_id"],
            "result": f"processed: {task.get('payload')}",
        }
        # publicar resultado en la cola 'results'
        conn = pika.BlockingConnection(params)
        ch = conn.channel()
        ch.queue_declare(queue="results", durable=True)
        ch.basic_publish(
            exchange="", routing_key="results", body=json.dumps(result)
        )
        conn.close()
    except Exception:
        print("Error en process_task:")
        traceback.print_exc()


def callback(ch, method, properties, body):
    """Callback de RabbitMQ: recibe la tarea y la encola en el pool."""
    try:
        task = json.loads(body)
    except Exception:
        print("Error parseando tarea:")
        traceback.print_exc()
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    # enviar al executor y confirmar consumo
    executor.submit(process_task, task)
    ch.basic_ack(delivery_tag=method.delivery_tag)


def main():
    """Configura la conexión a RabbitMQ y comienza a consumir."""
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    ch.exchange_declare(
        exchange="tasks", exchange_type="direct", durable=True
    )
    ch.queue_declare(queue="tasks_queue", durable=True)
    ch.queue_bind(
        exchange="tasks", queue="tasks_queue", routing_key="task"
    )

    ch.basic_qos(prefetch_count=4)
    ch.basic_consume(queue="tasks_queue", on_message_callback=callback)
    print("Worker listo, esperando tareas...")
    ch.start_consuming()


if __name__ == "__main__":
    main()
