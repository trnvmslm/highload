import asyncio
import dataclasses

import grpc
import pytest
from grpc_health.v1 import health_pb2, health_pb2_grpc

from polls.config import Settings
from polls.errors import DependencyUnavailableError
from polls.memory import InMemoryStore
from polls.service import PollService
from polls.transport.grpc_server import GrpcServer
from polls.v1 import polls_pb2, polls_pb2_grpc

FAR_FUTURE_MS = 4_000_000_000_000
TEST_SETTINGS = Settings(grpc_port=0, max_in_flight=64, request_budget_s=1.0, shutdown_grace_s=0.1)


class SlowStore(InMemoryStore):
    async def tally(self, poll_id: int):
        await asyncio.sleep(0.3)
        return await super().tally(poll_id)


class BrokenVotes(InMemoryStore):
    async def cast(self, poll_id: int, user_id: int, option_id: int, now_ms: int):
        raise DependencyUnavailableError("primary")


async def start(store: InMemoryStore, settings: Settings):
    service = PollService(store, store, store)
    server = GrpcServer(service, settings)
    await server.start()
    channel = grpc.aio.insecure_channel(f"127.0.0.1:{server.port}")
    stub = polls_pb2_grpc.PollServiceStub(channel)
    request = polls_pb2.CreatePollRequest(owner_id=7, question="Q?", options=["A", "B"], ends_at_epoch_ms=FAR_FUTURE_MS)
    response = await stub.CreatePoll(request)
    return server, channel, stub, response.poll_id


@pytest.fixture
async def running():
    store = InMemoryStore()
    server, channel, stub, poll_id = await start(store, TEST_SETTINGS)
    yield server, channel, stub, poll_id
    await channel.close()
    await server.stop()


async def test_vote_statuses_and_errors_map_to_grpc_codes(running):
    _, _, stub, poll_id = running
    first = polls_pb2.CastVoteRequest(poll_id=poll_id, user_id=1, option_id=1)
    other = polls_pb2.CastVoteRequest(poll_id=poll_id, user_id=1, option_id=2)
    missing = polls_pb2.CastVoteRequest(poll_id=999, user_id=1, option_id=1)

    accepted = await stub.CastVote(first)
    repeated = await stub.CastVote(first)
    with pytest.raises(grpc.aio.AioRpcError) as conflict:
        await stub.CastVote(other)
    with pytest.raises(grpc.aio.AioRpcError) as not_found:
        await stub.CastVote(missing)

    assert accepted.status == polls_pb2.VOTE_STATUS_ACCEPTED
    assert repeated.status == polls_pb2.VOTE_STATUS_ALREADY_COUNTED
    assert conflict.value.code() == grpc.StatusCode.ALREADY_EXISTS
    assert not_found.value.code() == grpc.StatusCode.NOT_FOUND


async def test_health_reports_serving_then_not_serving_on_drain(running):
    server, channel, _, _ = running
    health = health_pb2_grpc.HealthStub(channel)
    request = health_pb2.HealthCheckRequest()

    before = await health.Check(request)
    await server.drain()
    after = await health.Check(request)

    assert before.status == health_pb2.HealthCheckResponse.SERVING
    assert after.status == health_pb2.HealthCheckResponse.NOT_SERVING


async def test_load_shedding_refuses_calls_above_in_flight_limit():
    settings = dataclasses.replace(TEST_SETTINGS, max_in_flight=1)
    store = SlowStore()
    server, channel, stub, poll_id = await start(store, settings)
    request = polls_pb2.GetResultsRequest(poll_id=poll_id)

    calls = [stub.GetResults(request) for _ in range(3)]
    outcomes = await asyncio.gather(*calls, return_exceptions=True)
    await channel.close()
    await server.stop()

    codes = [outcome.code() for outcome in outcomes if isinstance(outcome, grpc.aio.AioRpcError)]
    assert codes.count(grpc.StatusCode.RESOURCE_EXHAUSTED) == 2


async def test_request_budget_turns_slow_calls_into_deadline_exceeded():
    settings = dataclasses.replace(TEST_SETTINGS, request_budget_s=0.05)
    store = SlowStore()
    server, channel, stub, poll_id = await start(store, settings)
    request = polls_pb2.GetResultsRequest(poll_id=poll_id)

    with pytest.raises(grpc.aio.AioRpcError) as error:
        await stub.GetResults(request)
    await channel.close()
    await server.stop()

    assert error.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED


async def test_unavailable_dependency_maps_to_unavailable():
    store = BrokenVotes()
    server, channel, stub, poll_id = await start(store, TEST_SETTINGS)
    request = polls_pb2.CastVoteRequest(poll_id=poll_id, user_id=1, option_id=1)

    with pytest.raises(grpc.aio.AioRpcError) as error:
        await stub.CastVote(request)
    await channel.close()
    await server.stop()

    assert error.value.code() == grpc.StatusCode.UNAVAILABLE
