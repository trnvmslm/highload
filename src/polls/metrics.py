from aiohttp import web
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

REQUESTS = Counter("polls_requests_total", "gRPC requests by method and status code", ["method", "code"])
LATENCY = Histogram(
    "polls_request_seconds",
    "gRPC request latency",
    ["method"],
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
)
IN_FLIGHT = Gauge("polls_in_flight_requests", "gRPC requests being handled")
SHED = Counter("polls_shed_requests_total", "Requests refused by load shedding")
CACHE_LOOKUPS = Counter("polls_cache_lookups_total", "Cache lookups", ["cache", "result"])
DEGRADED = Counter("polls_degraded_calls_total", "Calls that fell back because a dependency failed", ["dependency"])
DB_QUERIES = Counter("polls_db_queries_total", "Database round trips", ["pool"])
BREAKER_OPEN = Gauge("polls_breaker_open", "1 while a circuit breaker is not closed", ["breaker"])
EVENTS_PUBLISHED = Counter("polls_events_published_total", "Vote events published to Kafka by the relay")
OUTBOX_BACKLOG = Gauge("polls_outbox_backlog", "Vote events waiting in the outbox table")
EVENTS_APPLIED = Counter("polls_events_applied_total", "Vote events counted by the aggregator")
EVENTS_DUPLICATE = Counter("polls_events_duplicate_total", "Vote events skipped because they were already counted")
EVENTS_POISON = Counter("polls_events_poison_total", "Unreadable events skipped by the aggregator")
CONSUMER_LAG = Gauge("polls_consumer_lag", "Events in Kafka not yet read by the aggregator")
WORKER_ERRORS = Counter("polls_worker_errors_total", "Transient errors retried by a worker", ["worker"])


async def metrics_handler(request: web.Request) -> web.Response:
    body = generate_latest()
    return web.Response(body=body, headers={"Content-Type": CONTENT_TYPE_LATEST})


async def health_handler(request: web.Request) -> web.Response:
    return web.Response(text="ok")


async def start_http(port: int) -> web.AppRunner:
    app = web.Application()
    app.router.add_get("/metrics", metrics_handler)
    app.router.add_get("/healthz", health_handler)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    return runner
