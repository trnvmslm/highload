import asyncio
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import grpc
import psycopg
from grpc_health.v1 import health_pb2, health_pb2_grpc

PROJECT_DIR = Path(__file__).parent.parent.parent
API_PORT = 55051
API_TARGET = f"127.0.0.1:{API_PORT}"
METRICS_PORTS = {"api": 19100, "relay": 9101, "aggregator": 9102}
PRIMARY_URL = os.environ.get("BENCH_PRIMARY_URL", "host=localhost port=15432 dbname=polls user=polls password=polls")
REDIS_HOST_PORT = os.environ.get("BENCH_REDIS_PORT", "16379")
BASE_ENV = {
    "STORAGE": "postgres",
    "PRIMARY_DSN": os.environ.get(
        "BENCH_POOLED_PRIMARY", "host=localhost port=16432 dbname=polls user=polls password=polls"
    ),
    "REPLICA_DSN": os.environ.get(
        "BENCH_POOLED_REPLICA", "host=localhost port=16432 dbname=polls_replica user=polls password=polls"
    ),
    "REDIS_URL": f"redis://localhost:{REDIS_HOST_PORT}/0",
    "KAFKA_BOOTSTRAP": os.environ.get("BENCH_KAFKA", "localhost:19092"),
    "GRPC_PORT": str(API_PORT),
    "VOTES_PER_USER_PER_SECOND": "0",
}
RESET_SQL = "TRUNCATE votes, vote_events, applied_events, poll_requests, poll_options, polls"
PENDING_SQL = """
SELECT ((SELECT count(*) FROM votes) - (SELECT coalesce(sum(vote_count), 0) FROM poll_options))::bigint,
       (SELECT count(*) FROM vote_events)
"""
COUNTER_UPDATES_SQL = "SELECT n_tup_upd FROM pg_stat_user_tables WHERE relname = 'poll_options'"
STARTUP_TIMEOUT_S = 30.0
STATS_FLUSH_S = 1.5


def compose(*arguments: str) -> None:
    command = ["docker", "compose", *arguments]
    subprocess.run(command, cwd=PROJECT_DIR, check=True, capture_output=True)


def start_workers() -> None:
    compose("--profile", "app", "up", "-d", "--build", "relay", "aggregator")


class ServiceProcess:
    def __init__(self, command: str, overrides: dict[str, str]):
        metrics_port = METRICS_PORTS[command]
        environment = {**os.environ, **BASE_ENV, "METRICS_PORT": str(metrics_port), **overrides}
        arguments = [sys.executable, "-m", "polls.main", command]
        self.metrics_port = metrics_port
        self._process = subprocess.Popen(arguments, cwd=PROJECT_DIR, env=environment, stderr=subprocess.DEVNULL)

    def stop(self) -> None:
        self._process.terminate()
        try:
            self._process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            self._process.kill()


async def wait_for_api() -> None:
    deadline = time.monotonic() + STARTUP_TIMEOUT_S
    request = health_pb2.HealthCheckRequest()
    while time.monotonic() < deadline:
        channel = grpc.aio.insecure_channel(API_TARGET)
        stub = health_pb2_grpc.HealthStub(channel)
        try:
            response = await stub.Check(request, timeout=1)
            if response.status == health_pb2.HealthCheckResponse.SERVING:
                await channel.close()
                return
        except grpc.aio.AioRpcError:
            pass
        await channel.close()
        await asyncio.sleep(0.2)
    raise RuntimeError("API did not start")


async def start_api(overrides: dict[str, str]) -> ServiceProcess:
    api = ServiceProcess("api", overrides)
    await wait_for_api()
    return api


def scrape(port: int) -> dict[str, float]:
    url = f"http://127.0.0.1:{port}/metrics"
    with urllib.request.urlopen(url, timeout=2) as response:
        raw = response.read()
    text = raw.decode()
    samples: dict[str, float] = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        series, value = line.rsplit(" ", 1)
        samples[series] = float(value)
    return samples


def metric_total(samples: dict[str, float], name: str, label: str = "") -> float:
    total = 0.0
    for series, value in samples.items():
        base = series.split("{", 1)[0]
        if base == name and label in series:
            total += value
    return total


def reset_data() -> None:
    with psycopg.connect(PRIMARY_URL, autocommit=True) as connection:
        connection.execute(RESET_SQL)
    command = ["redis-cli", "-p", REDIS_HOST_PORT, "FLUSHALL"]
    redis_cli = subprocess.run(command, capture_output=True)
    if redis_cli.returncode != 0:
        compose("exec", "-T", "redis", "redis-cli", "FLUSHALL")


def pending_counts() -> tuple[int, int]:
    with psycopg.connect(PRIMARY_URL, autocommit=True) as connection:
        cursor = connection.execute(PENDING_SQL)
        row = cursor.fetchone()
    return row[0], row[1]


async def wait_until_counted(timeout_s: float) -> float:
    started = time.monotonic()
    while time.monotonic() - started < timeout_s:
        uncounted, backlog = await asyncio.to_thread(pending_counts)
        if uncounted == 0 and backlog == 0:
            return time.monotonic() - started
        await asyncio.sleep(0.1)
    return float("nan")


def counter_row_updates() -> int:
    with psycopg.connect(PRIMARY_URL, autocommit=True) as connection:
        connection.execute("SELECT pg_stat_clear_snapshot()")
        cursor = connection.execute(COUNTER_UPDATES_SQL)
        row = cursor.fetchone()
    return row[0]
