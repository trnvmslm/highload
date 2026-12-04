import asyncio
import threading
import time

import pytest

from polls.clients.grpc_client import GrpcPollClient
from polls.clients.rest_client import RestPollClient
from polls.clients.retry import ClientSettings, RetryPolicy
from polls.config import Settings
from polls.fault import FaultInjector
from polls.memory import InMemoryStore
from polls.models import CreatePollCommand, VoteOutcome
from polls.service import PollService
from polls.transport.grpc_server import GrpcServer
from polls.transport.rest_server import RestServer

HOST = "127.0.0.1"
VOTES = 100
SERVER_SETTINGS = Settings(grpc_port=0, rest_port=0, shutdown_grace_s=0.1)
FAST_RETRIES = RetryPolicy(max_attempts=4, initial_backoff_s=0.005, max_backoff_s=0.05)
CLIENT_SETTINGS = ClientSettings(timeout_s=5.0, retry_policy=FAST_RETRIES)


class EveryThirdRequestFails(FaultInjector):
    def __init__(self):
        super().__init__()
        self.requests = 0
        self._lock = threading.Lock()

    def should_fail(self) -> bool:
        with self._lock:
            self.requests += 1
            return self.requests % 3 == 0


class ServersThread:
    def __init__(self, fault_injector: FaultInjector):
        self._fault_injector = fault_injector
        self._loop = asyncio.new_event_loop()
        self._ready = threading.Event()
        self._thread = threading.Thread(target=self._loop.run_forever, daemon=True)

    def start(self) -> tuple[int, int]:
        self._thread.start()
        coroutine = self._start()
        starting = asyncio.run_coroutine_threadsafe(coroutine, self._loop)
        return starting.result(timeout=10)

    def stop(self) -> None:
        coroutine = self._stop()
        stopping = asyncio.run_coroutine_threadsafe(coroutine, self._loop)
        stopping.result(timeout=10)
        self._loop.call_soon_threadsafe(self._loop.stop)

    async def _start(self) -> tuple[int, int]:
        store = InMemoryStore()
        service = PollService(store, store, store)
        self._grpc = GrpcServer(service, SERVER_SETTINGS, self._fault_injector)
        self._rest = RestServer(service, SERVER_SETTINGS, self._fault_injector)
        await self._grpc.start()
        await self._rest.start()
        return self._grpc.port, self._rest.port

    async def _stop(self) -> None:
        await self._grpc.stop()
        await self._rest.stop()


@pytest.fixture
def fault_injector() -> EveryThirdRequestFails:
    return EveryThirdRequestFails()


@pytest.fixture
def ports(fault_injector):
    servers = ServersThread(fault_injector)
    grpc_port, rest_port = servers.start()
    yield grpc_port, rest_port
    servers.stop()


def assert_all_votes_stored_once(client, fault_injector: EveryThirdRequestFails) -> None:
    now_ms = time.time() * 1000
    ends_at_ms = int(now_ms) + 3_600_000
    poll = CreatePollCommand(1, "Retry test?", ("Yes", "No"), ends_at_ms)
    poll_id = client.create_poll("retry-test-poll", poll)

    outcomes = [client.cast_vote(poll_id, user_id, 1) for user_id in range(1, VOTES + 1)]
    results = client.get_results(poll_id)

    assert outcomes.count(VoteOutcome.ACCEPTED) == VOTES
    assert results.total_votes == VOTES
    assert fault_injector.requests > VOTES


def test_grpc_client_retries_unavailable(ports, fault_injector):
    grpc_port, _ = ports
    client = GrpcPollClient(HOST, grpc_port, CLIENT_SETTINGS)
    assert_all_votes_stored_once(client, fault_injector)
    client.close()


def test_rest_client_retries_service_unavailable(ports, fault_injector):
    _, rest_port = ports
    client = RestPollClient(HOST, rest_port, CLIENT_SETTINGS)
    assert_all_votes_stored_once(client, fault_injector)
    client.close()
