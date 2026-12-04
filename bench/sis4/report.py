import json
import os
import platform
from dataclasses import asdict
from datetime import datetime
from pathlib import Path

from bench.sis4.steps import Row

EXTRA_NAMES = {
    "db_queries_per_s": "DB queries/s",
    "db_queries_per_read": "DB queries per read",
    "drain_s": "all votes counted after load, s",
    "counter_updates_per_vote": "counter row updates per vote",
    "freshness_p50_ms": "vote visible in results, p50 ms",
    "freshness_max_ms": "vote visible in results, max ms",
    "peak_uncounted_votes": "peak uncounted votes",
    "caught_up_after_s": "caught up after recovery, s",
    "mean_ms_all_calls": "mean ms",
    "CastVote_ok_share": "CastVote OK share",
    "GetResults_ok_share": "GetResults OK share",
    "GetPoll_ok_share": "GetPoll OK share",
    "CastVote_ok_per_s": "CastVote OK/s",
    "GetResults_ok_per_s": "GetResults OK/s",
    "GetPoll_ok_per_s": "GetPoll OK/s",
    "refused_mean_ms": "refusal takes, ms",
}


def number(value: float) -> str:
    if value != value:
        return "n/a"
    if abs(value) >= 100:
        return f"{value:,.0f}"
    return f"{value:.2f}"


def errors_text(errors: dict[str, int]) -> str:
    if not errors:
        return "0"
    pairs = errors.items()
    items = sorted(pairs)
    parts = [f"{code} {count}" for code, count in items]
    return ", ".join(parts)


def extra_text(extra: dict[str, float]) -> str:
    parts = []
    for key, value in extra.items():
        label = EXTRA_NAMES.get(key, key)
        if key.endswith("_share"):
            percent = value * 100
            parts.append(f"{label} {percent:.1f} %")
        else:
            formatted = number(value)
            parts.append(f"{label} {formatted}")
    return "; ".join(parts)


def summary_table(rows: list[Row]) -> list[str]:
    lines = [
        "| Step | Variant | OK /s | p50 ms | p95 ms | p99 ms | Errors | Notes |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for row in rows:
        stats = row.stats
        throughput = number(stats.throughput_rps)
        p50 = number(stats.p50_ms)
        p95 = number(stats.p95_ms)
        p99 = number(stats.p99_ms)
        errors = errors_text(stats.errors)
        notes = extra_text(row.extra)
        lines.append(f"| {row.step} | {row.variant} | {throughput} | {p50} | {p95} | {p99} | {errors} | {notes} |")
    return lines


def timeline_tables(rows: list[Row]) -> list[str]:
    lines = []
    for row in rows:
        if not row.timeline:
            continue
        lines.extend(["", f"### {row.step}: {row.variant}", ""])
        has_backlog = "uncounted_votes" in row.timeline[0]
        header = "| t, s | OK /s | errors | p99 ms |"
        separator = "|---|---|---|---|"
        if has_backlog:
            header += " uncounted votes |"
            separator += "---|"
        lines.extend([header, separator])
        for point in row.timeline:
            start = int(point["from_s"])
            ok_rps = number(point["ok_rps"])
            p99 = number(point["p99_ms"])
            line = f"| {start}-{start + 5} | {ok_rps} | {point['errors']} | {p99} |"
            if has_backlog:
                line += f" {point['uncounted_votes']} |"
            lines.append(line)
    return lines


def to_markdown(rows: list[Row], duration_s: float) -> str:
    cpus = os.cpu_count()
    system = platform.system()
    python = platform.python_version()
    now = datetime.now()
    stamp = now.strftime("%Y-%m-%d %H:%M")
    lines = [
        "# SIS #4 local benchmark",
        "",
        f"- {stamp}, {system}, {cpus} CPUs, Python {python}",
        f"- {duration_s:.0f} s per measured run, closed loop over one gRPC channel",
        "- infrastructure: docker compose (PostgreSQL primary + replica, PgBouncer, Redis, Kafka, relay, aggregator)",
        "- outage steps report the frozen window after the first 2 s; timelines below show the whole run",
        "",
        "## Summary",
        "",
    ]
    summary = summary_table(rows)
    timelines = timeline_tables(rows)
    lines.extend(summary)
    lines.extend(["", "## Timelines"])
    lines.extend(timelines)
    lines.append("")
    return "\n".join(lines)


def write_files(output: Path, rows: list[Row], duration_s: float) -> str:
    output.mkdir(parents=True, exist_ok=True)
    markdown = to_markdown(rows, duration_s)
    report_path = output / "bench.md"
    report_path.write_text(markdown, encoding="utf-8")
    raw = [asdict(row) for row in rows]
    data = json.dumps(raw, indent=2)
    json_path = output / "bench.json"
    json_path.write_text(data, encoding="utf-8")
    return markdown
