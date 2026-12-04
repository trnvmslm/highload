import asyncio
import logging
import signal
import sys
from functools import partial

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import CommitFailedError, KafkaError

from polls import metrics
from polls.aggregator import ResultsAggregator, consumer_lag, decode_batch
from polls.config import Settings, load_settings
from polls.errors import DependencyUnavailableError
from polls.kafka import KAFKA_STARTUP_ERRORS, STARTUP_BACKOFF, build_producer, ensure_topic
from polls.relay import RELAY_ERRORS, OutboxRelay
from polls.resilience import Backoff, retry_forever
from polls.transport.grpc_server import GrpcServer
from polls.transport.rest_server import RestServer
from polls.wiring import Resources, build_pool, build_redis, build_service

log = logging.getLogger("polls")

AGGREGATOR_GROUP = "results-aggregator"
WORKER_POOL_SIZE = 2
WORKER_DB_TIMEOUT_S = 30.0
GAUGE_INTERVAL_S = 5.0
FORGET_INTERVAL_S = 60.0
DB_ERRORS = (DependencyUnavailableError,)


def stop_event() -> asyncio.Event:
    event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signal_number in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signal_number, event.set)
    return event


async def sleep_or_stop(stop: asyncio.Event, seconds: float) -> None:
    try:
        waiter = stop.wait()
        await asyncio.wait_for(waiter, seconds)
    except TimeoutError:
        pass


def reporter(worker: str):
    def report(error: BaseException) -> None:
        metrics.WORKER_ERRORS.labels(worker).inc()
        log.warning("%s: retrying after %s", worker, error)

    return report


async def run_api(settings: Settings) -> None:
    stop = stop_event()
    service, resources = await build_service(settings)
    server = GrpcServer(service, settings)
    await server.start()
    http = await metrics.start_http(settings.metrics_port)
    log.info("gRPC API on port %s, storage %s", server.port, settings.storage)
    await stop.wait()
    log.info("draining for %s s", settings.shutdown_drain_s)
    await server.drain()
    await asyncio.sleep(settings.shutdown_drain_s)
    await server.stop()
    await http.cleanup()
    await resources.close()


async def run_rest(settings: Settings) -> None:
    stop = stop_event()
    service, resources = await build_service(settings)
    server = RestServer(service, settings)
    await server.start()
    log.info("REST API on port %s, storage %s", server.port, settings.storage)
    await stop.wait()
    await server.stop()
    await resources.close()


async def run_relay(settings: Settings) -> None:
    stop = stop_event()
    resources = Resources()
    http = await metrics.start_http(settings.metrics_port)
    await ensure_topic(settings, "relay")
    pool = await build_pool("relay", settings.primary_dsn, WORKER_POOL_SIZE, WORKER_DB_TIMEOUT_S, False, resources)
    producer = build_producer(settings)
    report = reporter("relay")
    await retry_forever(producer.start, KAFKA_STARTUP_ERRORS, STARTUP_BACKOFF, report)
    relay = OutboxRelay(pool, producer, settings.kafka_topic, settings.relay_batch_size)
    backoff = Backoff()
    loop = asyncio.get_running_loop()
    next_gauge = 0.0
    log.info("outbox relay started, topic %s", settings.kafka_topic)
    while not stop.is_set():
        published = await retry_forever(relay.relay_once, RELAY_ERRORS, backoff, report)
        if loop.time() >= next_gauge:
            backlog = await retry_forever(relay.backlog, RELAY_ERRORS, backoff, report)
            metrics.OUTBOX_BACKLOG.set(backlog)
            next_gauge = loop.time() + GAUGE_INTERVAL_S
        if published == 0:
            await sleep_or_stop(stop, settings.relay_idle_s)
    await producer.stop()
    await http.cleanup()
    await resources.close()


async def run_aggregator(settings: Settings) -> None:
    stop = stop_event()
    resources = Resources()
    http = await metrics.start_http(settings.metrics_port)
    await ensure_topic(settings, "aggregator")
    pool = await build_pool("aggregator", settings.primary_dsn, WORKER_POOL_SIZE, WORKER_DB_TIMEOUT_S, False, resources)
    redis = build_redis(settings, resources) if settings.cache_enabled else None
    aggregator = ResultsAggregator(pool, redis, settings.results_cache_ttl_s)
    consumer = AIOKafkaConsumer(
        settings.kafka_topic,
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=AGGREGATOR_GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=settings.aggregator_batch_size,
    )
    report = reporter("aggregator")
    await retry_forever(consumer.start, KAFKA_STARTUP_ERRORS, STARTUP_BACKOFF, report)
    backoff = Backoff()
    loop = asyncio.get_running_loop()
    next_gauge = 0.0
    next_forget = loop.time() + FORGET_INTERVAL_S
    log.info("results aggregator started, group %s", AGGREGATOR_GROUP)
    while not stop.is_set():
        batches = await consumer.getmany(
            timeout_ms=settings.aggregator_poll_ms, max_records=settings.aggregator_batch_size
        )
        records = [record for partition_records in batches.values() for record in partition_records]
        if records:
            events = decode_batch(records)
            apply = partial(aggregator.apply, events)
            tallies = await retry_forever(apply, DB_ERRORS, backoff, report)
            await aggregator.refresh_cache(tallies)
            try:
                await consumer.commit()
            except (CommitFailedError, KafkaError) as error:
                report(error)
        if loop.time() >= next_gauge:
            lag = await consumer_lag(consumer)
            metrics.CONSUMER_LAG.set(lag)
            next_gauge = loop.time() + GAUGE_INTERVAL_S
        if loop.time() >= next_forget:
            retention = settings.applied_events_retention_s
            forget = partial(aggregator.forget_old_events, retention)
            await retry_forever(forget, DB_ERRORS, backoff, report)
            next_forget = loop.time() + FORGET_INTERVAL_S
    await consumer.stop()
    await http.cleanup()
    await resources.close()


COMMANDS = {"api": run_api, "rest": run_rest, "relay": run_relay, "aggregator": run_aggregator}


def run(command: str) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = load_settings()
    entrypoint = COMMANDS[command]
    coroutine = entrypoint(settings)
    asyncio.run(coroutine)


def api() -> None:
    run("api")


def rest() -> None:
    run("rest")


def relay() -> None:
    run("relay")


def aggregator() -> None:
    run("aggregator")


if __name__ == "__main__":
    run(sys.argv[1])
