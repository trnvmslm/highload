import asyncio
import json
from http import HTTPStatus

from aiohttp import web

from polls.config import Settings
from polls.errors import (
    DependencyUnavailableError,
    InvalidPollError,
    NotPollOwnerError,
    PollNotFoundError,
    RateLimitedError,
)
from polls.fault import FaultInjector
from polls.models import CreatePollCommand, PollDetails, PollResults, VoteOutcome
from polls.service import PollService

IDEMPOTENCY_KEY_HEADER = "Idempotency-Key"
SERVICE_KEY = web.AppKey("service", PollService)
FAULTS_KEY = web.AppKey("faults", FaultInjector)
BUDGET_KEY = web.AppKey("budget", float)

VOTE_RESPONSES = {
    VoteOutcome.ACCEPTED: (HTTPStatus.CREATED, {"status": "ACCEPTED"}),
    VoteOutcome.ALREADY_COUNTED: (HTTPStatus.OK, {"status": "ALREADY_COUNTED"}),
    VoteOutcome.CONFLICT: (HTTPStatus.CONFLICT, {"error": "User already voted for another option"}),
    VoteOutcome.POLL_CLOSED: (HTTPStatus.GONE, {"error": "Poll is closed"}),
    VoteOutcome.INVALID_OPTION: (HTTPStatus.BAD_REQUEST, {"error": "Unknown option"}),
}

ERROR_STATUSES = {
    PollNotFoundError: HTTPStatus.NOT_FOUND,
    NotPollOwnerError: HTTPStatus.FORBIDDEN,
    InvalidPollError: HTTPStatus.BAD_REQUEST,
    RateLimitedError: HTTPStatus.TOO_MANY_REQUESTS,
    DependencyUnavailableError: HTTPStatus.SERVICE_UNAVAILABLE,
    ValueError: HTTPStatus.BAD_REQUEST,
    KeyError: HTTPStatus.BAD_REQUEST,
    TypeError: HTTPStatus.BAD_REQUEST,
}


def to_json_bytes(body: dict) -> bytes:
    text = json.dumps(body, separators=(",", ":"))
    return text.encode()


def json_response(status: HTTPStatus, body: dict) -> web.Response:
    payload = to_json_bytes(body)
    return web.Response(status=status, body=payload, content_type="application/json")


def results_to_json(results: PollResults) -> dict:
    return {
        "pollId": results.poll_id,
        "totalVotes": results.total_votes,
        "options": [
            {"optionId": option.option_id, "text": option.text, "votes": option.votes, "percent": option.percent}
            for option in results.options
        ],
        "countedAtEpochMs": results.counted_at_ms,
    }


def poll_to_json(details: PollDetails) -> dict:
    poll = details.poll
    return {
        "pollId": poll.id,
        "ownerId": poll.owner_id,
        "question": poll.question,
        "options": list(poll.options),
        "endsAtEpochMs": poll.ends_at_ms,
        "open": details.is_open,
        "myOptionId": details.my_option_id,
    }


@web.middleware
async def guard(request: web.Request, handler) -> web.Response:
    if request.app[FAULTS_KEY].should_fail():
        return json_response(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "Injected fault"})
    try:
        async with asyncio.timeout(request.app[BUDGET_KEY]):
            return await handler(request)
    except TimeoutError:
        return json_response(HTTPStatus.GATEWAY_TIMEOUT, {"error": "Request budget exhausted"})
    except tuple(ERROR_STATUSES) as error:
        status = ERROR_STATUSES[type(error)]
        message = str(error)
        response = json_response(status, {"error": message})
        if status == HTTPStatus.TOO_MANY_REQUESTS:
            response.headers["Retry-After"] = "1"
        return response


async def create_poll(request: web.Request) -> web.Response:
    body = await request.json()
    options = tuple(body["options"])
    command = CreatePollCommand(body["ownerId"], body["question"], options, body["endsAtEpochMs"])
    idempotency_key = request.headers.get(IDEMPOTENCY_KEY_HEADER, "")
    poll_id = await request.app[SERVICE_KEY].create_poll(idempotency_key, command)
    return json_response(HTTPStatus.CREATED, {"pollId": poll_id})


async def get_poll(request: web.Request) -> web.Response:
    poll_id = int(request.match_info["poll_id"])
    raw_user_id = request.query.get("userId", "0")
    user_id = int(raw_user_id)
    details = await request.app[SERVICE_KEY].get_poll(poll_id, user_id)
    body = poll_to_json(details)
    return json_response(HTTPStatus.OK, body)


async def cast_vote(request: web.Request) -> web.Response:
    poll_id = int(request.match_info["poll_id"])
    body = await request.json()
    outcome = await request.app[SERVICE_KEY].cast_vote(poll_id, body["userId"], body["optionId"])
    status, reply = VOTE_RESPONSES[outcome]
    return json_response(status, reply)


async def get_results(request: web.Request) -> web.Response:
    poll_id = int(request.match_info["poll_id"])
    results = await request.app[SERVICE_KEY].get_results(poll_id)
    body = results_to_json(results)
    return json_response(HTTPStatus.OK, body)


async def close_poll(request: web.Request) -> web.Response:
    poll_id = int(request.match_info["poll_id"])
    body = await request.json()
    poll = await request.app[SERVICE_KEY].close_poll(poll_id, body["userId"])
    return json_response(HTTPStatus.OK, {"endsAtEpochMs": poll.ends_at_ms})


def build_app(
    poll_service: PollService, settings: Settings, fault_injector: FaultInjector | None = None
) -> web.Application:
    app = web.Application(middlewares=[guard])
    app[SERVICE_KEY] = poll_service
    app[FAULTS_KEY] = fault_injector or FaultInjector()
    app[BUDGET_KEY] = settings.request_budget_s
    app.router.add_post("/v1/polls", create_poll)
    app.router.add_get("/v1/polls/{poll_id}", get_poll)
    app.router.add_post("/v1/polls/{poll_id}/votes", cast_vote)
    app.router.add_get("/v1/polls/{poll_id}/results", get_results)
    app.router.add_post("/v1/polls/{poll_id}/close", close_poll)
    return app


class RestServer:
    def __init__(self, poll_service: PollService, settings: Settings, fault_injector: FaultInjector | None = None):
        app = build_app(poll_service, settings, fault_injector)
        self._runner = web.AppRunner(app, access_log=None)
        self._port = settings.rest_port
        self.port = settings.rest_port

    async def start(self) -> None:
        await self._runner.setup()
        site = web.TCPSite(self._runner, "0.0.0.0", self._port)
        await site.start()
        address = self._runner.addresses[0]
        self.port = address[1]

    async def stop(self) -> None:
        await self._runner.cleanup()
