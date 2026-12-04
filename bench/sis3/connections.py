import queue
from contextlib import contextmanager

import psycopg


def open_connection(dsn: str) -> psycopg.Connection:
    return psycopg.connect(dsn, autocommit=True, prepare_threshold=None)


class PerRequestConnections:
    def __init__(self, dsn: str):
        self._dsn = dsn

    @contextmanager
    def connection(self):
        connection = open_connection(self._dsn)
        try:
            yield connection
        finally:
            connection.close()

    def close(self) -> None:
        pass


class KeptConnections:
    def __init__(self, dsn: str):
        self._dsn = dsn
        self._idle = queue.SimpleQueue()

    @contextmanager
    def connection(self):
        try:
            connection = self._idle.get_nowait()
        except queue.Empty:
            connection = open_connection(self._dsn)
        try:
            yield connection
        finally:
            self._idle.put(connection)

    def close(self) -> None:
        while not self._idle.empty():
            connection = self._idle.get_nowait()
            connection.close()


class Database:
    def __init__(self, writes, reads):
        self.writes = writes
        self.reads = reads

    def close(self) -> None:
        self.writes.close()
        self.reads.close()


def connect(pooled: bool, writer_dsn: str, reader_dsn: str) -> Database:
    provider = KeptConnections if pooled else PerRequestConnections
    writes = provider(writer_dsn)
    if reader_dsn == writer_dsn:
        return Database(writes, writes)
    reads = provider(reader_dsn)
    return Database(writes, reads)
