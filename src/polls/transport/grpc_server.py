import asyncio
import time
from collections.abc import Awaitable
from typing import TypeVar

import grpc
from grpc_health.v1 import health, health_pb2, health_pb2_grpc

from polls import metrics
from polls.config import Settings
from polls.errors import (
    DependencyUnavailableError,
    InvalidPollError,
    NotPollOwnerError,
    PollNotFoundError,
    RateLimitedError,
)
from polls.fault import FaultInjector
from polls.models import VoteOutcome
from polls.resilience import InFlightLimiter
from polls.service import PollService
from polls.transport import mapping
from polls.v1 import polls_pb2, polls_pb2_grpc

T = TypeVar("T")

HEALTH_PREFIX = "/grpc.health.v1.Health/"
DEADLINE_MARGIN_S = 0.01
MIN_BUDGET_S = 0.001

VOTE_STATUSES = {
    VoteOutcome.ACCEPTED: polls_pb2.VOTE_STATUS_ACCEPTED,
    VoteOutcome.ALREADY_COUNTED: polls_pb2.VOTE_STATUS_ALREADY_COUNTED,
}

VOTE_ERRORS = {
    VoteOutcome.CONFLICT: (grpc.StatusCode.ALREADY_EXISTS, "User already voted for another option"),
    VoteOutcome.POLL_CLOSED: (grpc.StatusCode.FAILED_PRECONDITION, "Poll is closed"),
    VoteOutcome.INVALID_OPTION: (grpc.StatusCode.INVALID_ARGUMENT, "Unknown option"),
}

ERROR_CODES = {
    PollNotFoundError: grpc.StatusCode.NOT_FOUND,
    NotPollOwnerError: grpc.StatusCode.PERMISSION_DENIED,
    InvalidPollError: grpc.StatusCode.INVALID_ARGUMENT,
    RateLimitedError: grpc.StatusCode.RESOURCE_EXHAUSTED,
    DependencyUnavailableError: grpc.StatusCode.UNAVAILABLE,
}


class PollServicer(polls_pb2_grpc.PollServiceServicer):
    def __init__(self, poll_service: PollService, request_budget_s: float):
        self._poll_service = poll_service
        self._request_budget_s = request_budget_s

    async def CreatePoll(self, request, context):
        command = mapping.to_command(request)
        operation = self._poll_service.create_poll(request.idempotency_key, command)
        poll_id = await self._run(context, operation)
        return polls_pb2.CreatePollResponse(poll_id=poll_id)

    async def CastVote(self, request, context):
        operation = self._poll_service.cast_vote(request.poll_id, request.user_id, request.option_id)
        outcome = await self._run(context, operation)
        if outcome in VOTE_ERRORS:
            status_code, message = VOTE_ERRORS[outcome]
            await context.abort(status_code, message)
        return polls_pb2.CastVoteResponse(status=VOTE_STATUSES[outcome])

    async def GetResults(self, request, context):
        operation = self._poll_service.get_results(request.poll_id)
        results = await self._run(context, operation)
        return mapping.to_results_response(results)

    async def GetPoll(self, request, context):
        operation = self._poll_service.get_poll(request.poll_id, request.user_id)
        details = await self._run(context, operation)
        return mapping.to_poll_response(details)

    async def ClosePoll(self, request, context):
        operation = self._poll_service.close_poll(request.poll_id, request.user_id)
        poll = await self._run(context, operation)
        return polls_pb2.ClosePollResponse(ends_at_epoch_ms=poll.ends_at_ms)

    async def _run(self, context: grpc.aio.ServicerContext, operation: Awaitable[T]) -> T:
        budget_s = self._budget(context)
        try:
            async with asyncio.timeout(budget_s):
                return await operation
        except TimeoutError:
            await context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, "Request budget exhausted")
        except tuple(ERROR_CODES) as error:
            code = ERROR_CODES[type(error)]
            message = str(error)
            await context.abort(code, message)

    def _budget(self, context: grpc.aio.ServicerContext) -> float:
        remaining = context.time_remaining()
        if remaining is None:
            return self._request_budget_s
        budget = min(self._request_budget_s, remaining - DEADLINE_MARGIN_S)
        return max(budget, MIN_BUDGET_S)


def _status_name(context: grpc.aio.ServicerContext) -> str:
    code = context.code()
    if isinstance(code, grpc.StatusCode):
        return code.name
    return "UNKNOWN"


def _wrap_handler(handler: grpc.RpcMethodHandler, behavior) -> grpc.RpcMethodHandler:
    return grpc.unary_unary_rpc_method_handler(
        behavior,
        request_deserializer=handler.request_deserializer,
        response_serializer=handler.response_serializer,
    )


class AdmissionInterceptor(grpc.aio.ServerInterceptor):
    def __init__(self, limiter: InFlightLimiter):
        self._limiter = limiter

    async def intercept_service(self, continuation, handler_call_details):
        handler = await continuation(handler_call_details)
        if handler is None or handler.unary_unary is None or handler_call_details.method.startswith(HEALTH_PREFIX):
            return handler
        method = handler_call_details.method.rsplit("/", 1)[-1]
        behavior = self._admitted(method, handler.unary_unary)
        return _wrap_handler(handler, behavior)

    def _admitted(self, method: str, inner):
        async def behavior(request, context):
            if not self._limiter.try_acquire():
                metrics.SHED.inc()
                metrics.REQUESTS.labels(method, "RESOURCE_EXHAUSTED").inc()
                await context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, "Server is overloaded, retry later")
            metrics.IN_FLIGHT.inc()
            started = time.perf_counter()
            code = "OK"
            try:
                return await inner(request, context)
            except BaseException:
                code = _status_name(context)
                raise
            finally:
                self._limiter.release()
                metrics.IN_FLIGHT.dec()
                elapsed = time.perf_counter() - started
                metrics.LATENCY.labels(method).observe(elapsed)
                metrics.REQUESTS.labels(method, code).inc()

        return behavior


class FaultInjectionInterceptor(grpc.aio.ServerInterceptor):
    def __init__(self, fault_injector: FaultInjector):
        self._fault_injector = fault_injector

    async def intercept_service(self, continuation, handler_call_details):
        handler = await continuation(handler_call_details)
        if handler is None or handler.unary_unary is None or handler_call_details.method.startswith(HEALTH_PREFIX):
            return handler
        behavior = self._faulty(handler.unary_unary)
        return _wrap_handler(handler, behavior)

    def _faulty(self, inner):
        async def behavior(request, context):
            if self._fault_injector.should_fail():
                await context.abort(grpc.StatusCode.UNAVAILABLE, "Injected fault")
            return await inner(request, context)

        return behavior


class GrpcServer:
    def __init__(self, poll_service: PollService, settings: Settings, fault_injector: FaultInjector | None = None):
        limiter = InFlightLimiter(settings.max_in_flight)
        interceptors = [AdmissionInterceptor(limiter)]
        if fault_injector is not None:
            fault_interceptor = FaultInjectionInterceptor(fault_injector)
            interceptors.append(fault_interceptor)
        connection_age_ms = settings.max_connection_age_s * 1000
        options = [
            ("grpc.max_connection_age_ms", connection_age_ms),
            ("grpc.max_connection_age_grace_ms", 5000),
            ("grpc.so_reuseport", 0),
        ]
        self._server = grpc.aio.server(interceptors=interceptors, options=options)
        self._shutdown_grace_s = settings.shutdown_grace_s
        servicer = PollServicer(poll_service, settings.request_budget_s)
        polls_pb2_grpc.add_PollServiceServicer_to_server(servicer, self._server)
        self.health = health.aio.HealthServicer()
        health_pb2_grpc.add_HealthServicer_to_server(self.health, self._server)
        address = f"[::]:{settings.grpc_port}"
        self.port = self._server.add_insecure_port(address)

    async def start(self) -> None:
        await self._server.start()
        await self.health.set("", health_pb2.HealthCheckResponse.SERVING)

    async def drain(self) -> None:
        await self.health.set("", health_pb2.HealthCheckResponse.NOT_SERVING)

    async def stop(self) -> None:
        await self._server.stop(self._shutdown_grace_s)

    async def wait(self) -> None:
        await self._server.wait_for_termination()
