# server/server.py
"""
Servidor TCP que recibe tareas y las publica en RabbitMQ.
Escucha la cola 'results' y reenvía los resultados al cliente
que originó la tarea.
"""

import socket
import threading
import json
import uuid
import pika
import select
import os
import time
import traceback

RABBIT_URL = os.getenv(
    "RABBIT_URL", "amqp://guest:guest@localhost:5672/"
)

# Mapa task_id -> socket cliente
pending = {}
pending_lock = threading.Lock()


class RabbitManager:
    """Gestiona conexión y publicación/consumo en RabbitMQ."""

    def __init__(self, url):
        self.url = url
        self.params = pika.URLParameters(self.url)
        self.connection = None
        self.channel = None
        self._conn_lock = threading.Lock()

    def connect(self, retry_interval=3):
        """Intentar conectar en bucle hasta lograr conexión."""
        while True:
            try:
                print("RabbitManager: intentando conectar...")
                conn = pika.BlockingConnection(self.params)
                ch = conn.channel()
                ch.exchange_declare(
                    exchange="tasks", exchange_type="direct", durable=True
                )
                ch.queue_declare(queue="results", durable=True)
                with self._conn_lock:
                    self.connection = conn
                    self.channel = ch
                print("RabbitManager: conectado a RabbitMQ.")
                return
            except Exception as exc:
                print("RabbitManager: error al conectar:", exc)
                print(f"Reintentando en {retry_interval}s...")
                time.sleep(retry_interval)

    def publish_task(self, task):
        """Publica una tarea; reconecta si hace falta."""
        with self._conn_lock:
            ch = self.channel
        if ch is None:
            self.connect()
            with self._conn_lock:
                ch = self.channel
        body = json.dumps(task)
        try:
            ch.basic_publish(exchange="tasks", routing_key="task", body=body)
        except Exception:
            traceback.print_exc()
            print("publish_task: fallo publish, intentando reconectar...")
            self.connect()
            with self._conn_lock:
                self.channel.basic_publish(
                    exchange="tasks", routing_key="task", body=body
                )

    def start_result_consumer(self):
        """Arranca en un hilo el consumidor de la cola 'results'."""
        # arrancar hilo sin asignarlo a variable para evitar F841
        threading.Thread(
            target=self._result_consumer_loop, daemon=True
        ).start()

    def _result_consumer_loop(self):
        """Bucle que consume resultados y los reenvía a clientes."""
        while True:
            try:
                print(
                    "ResultConsumer: creando conexión para consumir "
                    "la cola 'results'..."
                )
                conn = pika.BlockingConnection(self.params)
                ch = conn.channel()
                ch.queue_declare(queue="results", durable=True)

                def callback(ch, method, properties, body):
                    try:
                        data = json.loads(body)
                        task_id = data.get("task_id")
                        result = data.get("result")
                        with pending_lock:
                            sock = pending.pop(task_id, None)
                        if sock:
                            try:
                                payload = json.dumps(
                                    {"task_id": task_id, "result": result}
                                ) + "\n"
                                sock.sendall(payload.encode())
                            except Exception as err:
                                print("Error enviando al cliente:", err)
                        ch.basic_ack(delivery_tag=method.delivery_tag)
                    except Exception:
                        print("Error procesando mensaje de 'results':")
                        traceback.print_exc()
                        ch.basic_nack(
                            delivery_tag=method.delivery_tag, requeue=False
                        )

                ch.basic_consume(
                    queue="results", on_message_callback=callback
                )
                print("ResultConsumer: escuchando cola 'results'...")
                ch.start_consuming()
            except Exception as exc:
                print("ResultConsumer: conexión perdida o error:", exc)
                traceback.print_exc()
                print("ResultConsumer: reintentando en 3s...")
                time.sleep(3)
                continue


def handle_client(conn, addr, rabbit: RabbitManager):
    """Maneja una conexión cliente: recibe tareas y las publica."""
    print("Cliente conectado", addr)
    buffer = b""
    try:
        while True:
            # usamos select para no bloquear la lectura y evitar warnings
            ready = select.select([conn], [], [], 0.1)[0]
            if not ready:
                continue
            data = conn.recv(4096)
            if not data:
                break
            buffer += data
            while b"\n" in buffer:
                line, buffer = buffer.split(b"\n", 1)
                try:
                    task = json.loads(line.decode())
                except Exception as exc:
                    conn.sendall(
                        (
                            json.dumps(
                                {"error": "json invalid", "detail": str(exc)}
                            )
                            + "\n"
                        ).encode()
                    )
                    continue
                # usamos uuid para generar id único de tarea
                task_id = str(uuid.uuid4())
                task["task_id"] = task_id
                with pending_lock:
                    pending[task_id] = conn
                rabbit.publish_task(task)
                conn.sendall(
                    (
                        json.dumps({"task_id": task_id, "status": "queued"})
                        + "\n"
                    ).encode()
                )
    except Exception as exc:
        print("Cliente handler error", exc)
        traceback.print_exc()
    finally:
        with pending_lock:
            remove_keys = [k for k, s in pending.items() if s is conn]
            for k in remove_keys:
                pending.pop(k, None)
        try:
            conn.close()
        except Exception:
            pass
        print("Cliente desconectado", addr)


def main():
    rabbit = RabbitManager(RABBIT_URL)
    rabbit.connect()
    rabbit.start_result_consumer()

    HOST = "0.0.0.0"
    PORT = 6000
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((HOST, PORT))
    sock.listen(50)
    print("Server listening on %s" % PORT)
    try:
        while True:
            conn, addr = sock.accept()
            threading.Thread(
                target=handle_client, args=(conn, addr, rabbit), daemon=True
            ).start()
    except KeyboardInterrupt:
        print("Shutting down")
    finally:
        with rabbit._conn_lock:
            if rabbit.connection:
                try:
                    rabbit.connection.close()
                except Exception:
                    pass


if __name__ == "__main__":
    main()
