"""A connection to PostgreSQL that breaks at the worst moment: after the commit, before the answer.

A small TCP proxy stands between one writer and the catalog. When it is armed, it passes the next
COMMIT on, waits until PostgreSQL says that it is done, and then hangs up without telling the writer
"""

import contextlib
import socket
import threading

CONFIRMED = b"COMMIT\0"  # the tag with which PostgreSQL confirms


class LosesTheReply:
    def __init__(self, port: int) -> None:
        self._target = port
        self._armed = threading.Event()
        self.confirmed = False  # PostgreSQL had committed when the connection broke
        self._server = socket.create_server(("127.0.0.1", 0))
        self.port = self._server.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def arm(self) -> None:
        self._armed.set()

    def close(self) -> None:
        self._server.close()

    def _accept(self) -> None:
        while True:
            try:
                writer, _ = self._server.accept()
            except OSError:  # closed
                return
            catalog = socket.create_connection(("127.0.0.1", self._target))
            asked = threading.Event()
            for work in (self._questions, self._answers):
                threading.Thread(target=work, args=(writer, catalog, asked), daemon=True).start()

    def _questions(self, writer: socket.socket, catalog: socket.socket, asked) -> None:
        while data := _receive(writer):
            if self._armed.is_set() and b"COMMIT" in data:
                asked.set()  # before it is sent, so the answer cannot be faster
            catalog.sendall(data)
        _hang_up(catalog)

    def _answers(self, writer: socket.socket, catalog: socket.socket, asked) -> None:
        kept = b""
        while data := _receive(catalog):
            if not asked.is_set():
                writer.sendall(data)
                continue
            kept += data
            if CONFIRMED in kept:
                self.confirmed = True
                break
        _hang_up(writer)
        _hang_up(catalog)


def _receive(connection: socket.socket) -> bytes:
    try:
        return connection.recv(65536)
    except OSError:
        return b""


def _hang_up(connection: socket.socket) -> None:
    with contextlib.suppress(OSError):  # the other side was faster
        connection.shutdown(socket.SHUT_RDWR)
    connection.close()
