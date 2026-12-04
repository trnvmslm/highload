from dataclasses import dataclass

from bench.sis3.explain import Plan
from bench.sis3.runner import LatencyStats
from bench.sis3.stages import Stage

ARCHIVED_POLLS = 250
ARCHIVED_VOTES = 250_000


@dataclass(frozen=True)
class StageResult:
    stage: Stage
    stats: list[LatencyStats]
    plans: list[Plan]
    archive_ms: float | None


def latency_table(results: list[StageResult]) -> list[str]:
    lines = [
        "| Stage | Operation | p50 ms | p95 ms | p99 ms | Throughput rps | Errors |",
        "|---|---|---|---|---|---|---|",
    ]
    for result in results:
        for stats in result.stats:
            lines.append(
                f"| {result.stage.name} | {stats.operation} | {stats.p50_ms:.2f} | {stats.p95_ms:.2f} "
                f"| {stats.p99_ms:.2f} | {stats.throughput_rps:.0f} | {stats.errors} |"
            )
    return lines


def plan_table(results: list[StageResult]) -> list[str]:
    lines = [
        "| Stage | poll_options | my_vote | results | insert_vote |",
        "|---|---|---|---|---|",
    ]
    for result in results:
        cells = [f"{plan.execution_ms:.3f}" for plan in result.plans]
        row = " | ".join(cells)
        lines.append(f"| {result.stage.name} | {row} |")
    return lines


def archive_table(results: list[StageResult]) -> list[str]:
    lines = [
        "| Stage | Method | Time ms |",
        "|---|---|---|",
    ]
    for result in results:
        if result.archive_ms is not None:
            lines.append(f"| {result.stage.name} | {result.stage.archive_mode.value} | {result.archive_ms:.1f} |")
    return lines


def stage_table(results: list[StageResult]) -> list[str]:
    lines = [
        "| Stage | Change |",
        "|---|---|",
    ]
    for result in results:
        lines.append(f"| {result.stage.name} | {result.stage.change} |")
    return lines


def to_markdown(results: list[StageResult], requests: int, warmup: int, threads: int) -> str:
    lines = [
        "# Database tuning benchmark",
        "",
        f"Mixed workload: {requests} requests per stage after {warmup} warm-up requests, {threads} threads, "
        "GetPoll : GetResults : CastVote = 5 : 5 : 1.",
        "Data: 1,000 polls, 4,000 options, 1,000,000 votes (1,000 per poll).",
        "",
        "## Stages",
        "",
    ]
    stages = stage_table(results)
    latency = latency_table(results)
    plans = plan_table(results)
    archiving = archive_table(results)
    lines.extend(stages)
    lines.extend(["", "## Latency", ""])
    lines.extend(latency)
    lines.extend(["", "## EXPLAIN ANALYZE execution time, ms", ""])
    lines.extend(plans)
    lines.extend(["", f"## Archiving the oldest {ARCHIVED_POLLS} polls ({ARCHIVED_VOTES} votes)", ""])
    lines.extend(archiving)
    lines.append("")
    return "\n".join(lines)
