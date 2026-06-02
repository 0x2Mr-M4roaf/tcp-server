"""
TCP Server — Multi-threaded
----------------------------
A professional, multi-threaded TCP server that handles
multiple client connections concurrently using threads.

Usage:
    python tcp_server.py
    python tcp_server.py --host 0.0.0.0 --port 9998 --buffer 2048
"""

import socket
import threading
import logging
import argparse
import signal
import sys
from datetime import datetime

# ──────────────────────────────────────────────
#  Logging Setup
# ──────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  [%(levelname)s]  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("server.log", encoding="utf-8"),
    ],
)
logger = logging.getLogger(__name__)


# ──────────────────────────────────────────────
#  Configuration
# ──────────────────────────────────────────────
DEFAULT_HOST   = "0.0.0.0"
DEFAULT_PORT   = 9998
DEFAULT_BUFFER = 1024
MAX_QUEUE      = 5


# ──────────────────────────────────────────────
#  Client Handler
# ──────────────────────────────────────────────
def handle_client(client_socket: socket.socket, address: tuple) -> None:
    """
    Handle an individual client connection.

    Args:
        client_socket : Connected client socket.
        address       : (ip, port) tuple of the client.
    """
    ip, port = address
    logger.info(f"New connection  →  {ip}:{port}")

    try:
        with client_socket:
            while True:
                data = client_socket.recv(DEFAULT_BUFFER)

                # Empty data = client disconnected
                if not data:
                    logger.info(f"Client disconnected  →  {ip}:{port}")
                    break

                message = data.decode("utf-8").strip()
                logger.info(f"Received from {ip}:{port}  →  '{message}'")

                # ── Build response ──────────────────────────
                timestamp = datetime.now().strftime("%H:%M:%S")
                response  = f"[{timestamp}] ACK: '{message}'\n"
                client_socket.sendall(response.encode("utf-8"))

    except ConnectionResetError:
        logger.warning(f"Connection reset by client  →  {ip}:{port}")
    except OSError as e:
        logger.error(f"Socket error with {ip}:{port}  →  {e}")


# ──────────────────────────────────────────────
#  Server
# ──────────────────────────────────────────────
def start_server(host: str, port: int, buffer_size: int) -> None:
    """
    Start the TCP server and listen for incoming connections.

    Args:
        host        : IP address to bind (e.g. '0.0.0.0').
        port        : Port number to listen on.
        buffer_size : Max bytes to receive per message.
    """
    global DEFAULT_BUFFER
    DEFAULT_BUFFER = buffer_size

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

    # Allow port reuse immediately after server restarts
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    try:
        server.bind((host, port))
    except OSError as e:
        logger.critical(f"Failed to bind {host}:{port}  →  {e}")
        sys.exit(1)

    server.listen(MAX_QUEUE)
    logger.info(f"Server listening on {host}:{port}")
    logger.info("Press Ctrl+C to stop.\n")

    # ── Graceful shutdown on Ctrl+C ─────────────
    def shutdown(sig, frame):
        logger.info("Shutting down server...")
        server.close()
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown)

    # ── Accept loop ─────────────────────────────
    while True:
        try:
            client_socket, address = server.accept()
            thread = threading.Thread(
                target=handle_client,
                args=(client_socket, address),
                daemon=True,           # Thread dies when main program exits
            )
            thread.start()
            logger.info(f"Active threads: {threading.active_count() - 1}")
        except OSError:
            break  # Server socket was closed (shutdown)


# ──────────────────────────────────────────────
#  Entry Point
# ──────────────────────────────────────────────
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Multi-threaded TCP Server",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--host",   default=DEFAULT_HOST,   help="Bind address")
    parser.add_argument("--port",   default=DEFAULT_PORT,   type=int, help="Port number")
    parser.add_argument("--buffer", default=DEFAULT_BUFFER, type=int, help="Receive buffer size")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    start_server(host=args.host, port=args.port, buffer_size=args.buffer)