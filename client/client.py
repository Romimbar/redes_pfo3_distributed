# client/client.py
"""
Cliente simple que envía una tarea JSON por socket al servidor
y escucha respuestas (una por línea con terminador '\\n').
"""

import socket
import json
import sys
import threading


def listen(sock):
    """Lee del socket en bucle y muestra líneas completas recibidas."""
    buffer = b""
    try:
        while True:
            data = sock.recv(4096)
            if not data:
                break
            buffer += data
            while b"\n" in buffer:
                line, buffer = buffer.split(b"\n", 1)
                print("RECV:", line.decode())
    except Exception as exc:
        print("Listen error:", exc)
    finally:
        try:
            sock.close()
        except Exception:
            pass


def main():
    """Conecta al servidor, manda una tarea de ejemplo y espera respuestas."""
    host = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 6000

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.connect((host, port))

    threading.Thread(target=listen, args=(sock,), daemon=True).start()

    tarea = {"payload": "mensaje de prueba"}
    sock.sendall((json.dumps(tarea) + "\n").encode())

    try:
        # Mantener el programa vivo para recibir la respuesta
        while True:
            pass
    except KeyboardInterrupt:
        try:
            sock.close()
        except Exception:
            pass
        print("cliente cerrado")


if __name__ == "__main__":
    main()
