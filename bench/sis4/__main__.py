import argparse
import asyncio
from pathlib import Path

from bench.sis4 import stack, steps
from bench.sis4.report import write_files

DEFAULT_OUTPUT = Path("results/sis4")
STEPS = {
    "cache": (steps.step_cache, 64),
    "writes": (steps.step_writes, 32),
    "kafka": (steps.step_kafka_outage, 16),
    "redis": (steps.step_redis_outage, 32),
    "replica": (steps.step_replica_outage, 32),
    "primary": (steps.step_primary_outage, 32),
    "shedding": (steps.step_load_shedding, 256),
}
ALL_STEPS = ",".join(STEPS)
OUTAGE_STEPS = {"kafka", "redis", "replica", "primary"}
OUTAGE_DURATION_S = 30.0


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="SIS #4: caching, Kafka and resilience before and after")
    parser.add_argument("--duration", type=float, default=20.0)
    parser.add_argument("--steps", default=ALL_STEPS)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    return parser.parse_args()


async def run(arguments: argparse.Namespace) -> list[steps.Row]:
    stack.start_workers()
    rows = []
    names = arguments.steps.split(",")
    for name in names:
        step, concurrency = STEPS[name]
        duration_s = OUTAGE_DURATION_S if name in OUTAGE_STEPS else arguments.duration
        print(f"step {name}: {duration_s:.0f} s, {concurrency} concurrent", flush=True)
        step_rows = await step(duration_s, concurrency)
        rows.extend(step_rows)
    return rows


def main() -> None:
    arguments = parse_arguments()
    coroutine = run(arguments)
    rows = asyncio.run(coroutine)
    markdown = write_files(arguments.output, rows, arguments.duration)
    print(markdown)


if __name__ == "__main__":
    main()
