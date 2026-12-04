import asyncio
import multiprocessing
import socket

from polls.config import Settings
from polls.fault import FaultInjector
from polls.memory import InMemoryStore
from polls.service import PollService
from polls.transport.grpc_server import GrpcServer
from polls.transport.rest_server import RestServer

HOST = "127.0.0.1"
STARTUP_TIMEOUT_S = 30
SHUTDOWN_TIMEOUT_S = 10
STOP_POLL_S = 0.1


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind((HOST, 0))
        address = probe.getsockname()
        return address[1]


async def serve(grpc_port: int, rest_port: int, failure_rate: float, ready, stop) -> None:
    store = InMemoryStore()
    poll_service = PollService(store, store, store)
    fault_injector = FaultInjector(failure_rate)
    settings = Settings(grpc_port=grpc_port, rest_port=rest_port, max_in_flight=0, shutdown_grace_s=1.0)
    grpc_server = GrpcServer(poll_service, settings, fault_injector)
    rest_server = RestServer(poll_service, settings, fault_injector)
    await grpc_server.start()
    await rest_server.start()
    ready.set()
    while not stop.is_set():
        await asyncio.sleep(STOP_POLL_S)
    await grpc_server.stop()
    await rest_server.stop()


def run_servers(grpc_port: int, rest_port: int, failure_rate: float, ready, stop) -> None:
    coroutine = serve(grpc_port, rest_port, failure_rate, ready, stop)
    asyncio.run(coroutine)


class ServerProcess:
    def __init__(self, failure_rate: float):
        self.grpc_port = free_port()
        self.rest_port = free_port()
        context = multiprocessing.get_context("spawn")
        self._ready = context.Event()
        self._stop = context.Event()
        arguments = (self.grpc_port, self.rest_port, failure_rate, self._ready, self._stop)
        self._process = context.Process(target=run_servers, args=arguments, daemon=True)

    def __enter__(self) -> "ServerProcess":
        self._process.start()
        if not self._ready.wait(STARTUP_TIMEOUT_S):
            self._process.terminate()
            raise RuntimeError("Servers did not start")
        return self

    def __exit__(self, *exc_info) -> None:
        self._stop.set()
        self._process.join(SHUTDOWN_TIMEOUT_S)
