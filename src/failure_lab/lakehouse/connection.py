"""A connection to PostgreSQL that breaks at the worst moment: after the commit, before the answer.

A small TCP proxy stands between one writer and the catalog. When it is armed, it passes the next
COMMIT on, waits until PostgreSQL says that it is done, and then hangs up without telling the writer

It can also be away: then it hangs up on everybody, as if there were no catalog.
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
        self.stays_away = False  # after it has lost a reply
        self._away = threading.Event()
        self._open: list[socket.socket] = []
        self._server = socket.create_server(("127.0.0.1", 0))
        self.port = self._server.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def arm(self) -> None:
        self._armed.set()

    def go_away(self) -> None:
        self._away.set()
        for connection in self._open:
            _hang_up(connection)

    def come_back(self) -> None:
        self._away.clear()

    def close(self) -> None:
        self._server.close()

    def _accept(self) -> None:
        while True:
            try:
                writer, _ = self._server.accept()
            except OSError:  # closed
                return
            if self._away.is_set():
                _hang_up(writer)
                continue
            catalog = socket.create_connection(("127.0.0.1", self._target))
            self._open += [writer, catalog]
            asked = threading.Event()
            for work in (self._questions, self._answers):
                threading.Thread(target=work, args=(writer, catalog, asked), daemon=True).start()

    def _questions(self, writer: socket.socket, catalog: socket.socket, asked) -> None:
        while data := _receive(writer):
            if self._armed.is_set() and b"COMMIT" in data:
                asked.set()  # before it is sent, so the answer cannot be faster
            with contextlib.suppress(OSError):  # it was hung up in the meantime
                catalog.sendall(data)
        _hang_up(catalog)

    def _answers(self, writer: socket.socket, catalog: socket.socket, asked) -> None:
        kept = b""
        while data := _receive(catalog):
            if not asked.is_set():
                with contextlib.suppress(OSError):
                    writer.sendall(data)
                continue
            kept += data
            if CONFIRMED in kept:
                self.confirmed = True
                if self.stays_away:
                    self._away.set()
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
