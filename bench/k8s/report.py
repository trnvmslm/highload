import json
import math
from datetime import datetime
from pathlib import Path

PHASE_SECONDS = 15
STAGES = (
    (60, "base", "base"),
    (180, "base", "peak"),
    (120, "peak", "peak"),
    (60, "peak", "base"),
    (120, "base", "base"),
)
METHODS = ("CastVote", "GetResults", "GetPoll")
CPU_COLUMNS = ("polls-api", "postgres-primary", "postgres-replica", "pgbouncer", "kafka", "redis", "polls-aggregator")


def target_rate(elapsed_s: float, base: int, peak: int) -> float:
    rates = {"base": base, "peak": peak}
    start = 0.0
    for duration, first, last in STAGES:
        if elapsed_s < start + duration:
            share = (elapsed_s - start) / duration
            return rates[first] + (rates[last] - rates[first]) * share
        start += duration
    return float(base)


def values(metrics: dict, key: str) -> dict:
    metric = metrics.get(key, {})
    return metric.get("values", {})


def mean(numbers: list[float]) -> float:
    if not numbers:
        return math.nan
    return sum(numbers) / len(numbers)


def number(value: float, digits: int = 0) -> str:
    if value != value:
        return "–"
    return f"{value:,.{digits}f}"


def phase_row(phase: int, metrics: dict, samples: list[dict], started_ms: float, arguments) -> dict:
    tag = f"{phase:03d}"
    durations = values(metrics, f"grpc_req_duration{{phase:{tag}}}")
    successes = values(metrics, f"ok{{phase:{tag}}}")
    count = durations.get("count", 0)
    window_start = started_ms / 1000 + phase * PHASE_SECONDS
    window_end = window_start + PHASE_SECONDS
    inside = [sample for sample in samples if window_start <= sample["at"] < window_end]
    midpoint = phase * PHASE_SECONDS + PHASE_SECONDS / 2
    target = target_rate(midpoint, arguments.base_rps, arguments.peak_rps)
    row = {
        "t": phase * PHASE_SECONDS,
        "target_rps": target,
        "sent_rps": count / PHASE_SECONDS,
        "ok_share": successes.get("rate", math.nan),
        "p50": durations.get("p(50)", math.nan),
        "p95": durations.get("p(95)", math.nan),
        "p99": durations.get("p(99)", math.nan),
        "api_pods": mean([sample["ready_api_pods"] for sample in inside]),
        "hpa_desired": max((sample["hpa_desired"] for sample in inside), default=0),
        "hpa_utilization": mean([sample["hpa_utilization"] for sample in inside]),
        "backlog": max((sample["outbox_backlog"] for sample in inside), default=0),
        "lag": max((sample["consumer_lag"] for sample in inside), default=0),
    }
    for component in CPU_COLUMNS:
        used = [sample["cpu"].get(component, 0.0) for sample in inside]
        row[component] = mean(used)
    return row


def phase_table(rows: list[dict]) -> list[str]:
    cpu_header = " | ".join(f"CPU {component}, m" for component in CPU_COLUMNS)
    lines = [
        "| t, s | target req/s | sent req/s | OK % | p50 ms | p95 ms | p99 ms | API pods | HPA desired | HPA CPU % | "
        + cpu_header
        + " | outbox | lag |",
        "|" + "---|" * (12 + len(CPU_COLUMNS)),
    ]
    for row in rows:
        ok_percent = row["ok_share"] * 100
        cpu_cells = " | ".join(number(row[component]) for component in CPU_COLUMNS)
        line = (
            f"| {row['t']} | {number(row['target_rps'])} | {number(row['sent_rps'])} | {number(ok_percent, 1)} "
            f"| {number(row['p50'], 1)} | {number(row['p95'], 1)} | {number(row['p99'], 1)} "
            f"| {number(row['api_pods'], 1)} | {row['hpa_desired']} | {number(row['hpa_utilization'])} "
            f"| {cpu_cells} | {number(row['backlog'])} | {number(row['lag'])} |"
        )
        lines.append(line)
    return lines


def method_table(metrics: dict) -> list[str]:
    lines = ["| Method | calls | OK % | p50 ms | p95 ms | p99 ms |", "|---|---|---|---|---|---|"]
    for method in METHODS:
        durations = values(metrics, f"grpc_req_duration{{method:{method}}}")
        successes = values(metrics, f"ok{{method:{method}}}")
        ok_rate = successes.get("rate", math.nan)
        count = durations.get("count", 0)
        p50 = durations.get("p(50)", math.nan)
        p95 = durations.get("p(95)", math.nan)
        p99 = durations.get("p(99)", math.nan)
        line = (
            f"| {method} | {number(count)} | {number(ok_rate * 100, 1)} "
            f"| {number(p50, 1)} | {number(p95, 1)} | {number(p99, 1)} |"
        )
        lines.append(line)
    return lines


def write_report(arguments, summary: dict, samples: list[dict], started_at: float) -> str:
    metrics = summary["metrics"]
    setup = summary.get("setup") or {}
    started_ms = setup.get("startedAt", started_at * 1000)
    phases = sum(1 for key in metrics if key.startswith("grpc_req_duration{phase:"))
    rows = []
    for phase in range(phases):
        row = phase_row(phase, metrics, samples, started_ms, arguments)
        if row["sent_rps"] > 0:
            rows.append(row)
    dropped = values(metrics, "dropped_iterations").get("count", 0)
    restarts = max((sample["api_restarts"] for sample in samples), default=0)
    max_pods = max((sample["ready_api_pods"] for sample in samples), default=0)
    shed = max((sample["shed"] for sample in samples), default=0)
    stamp = datetime.fromtimestamp(started_at).strftime("%Y-%m-%d %H:%M")
    lines = [
        f"# Kubernetes load test ({arguments.name})",
        "",
        f"- {stamp}; k6 ramping-arrival-rate {arguments.base_rps} -> {arguments.peak_rps} req/s, "
        f"at most {arguments.max_vus} VUs; mix 45 % GetResults, 45 % GetPoll, 10 % CastVote, 30 % on one hot poll",
        f"- most ready API pods: {max_pods}; API pod restarts: {restarts}; "
        f"iterations k6 could not start (all VUs busy): {number(dropped)}; requests shed by the API: {number(shed)}",
        "",
        "## Per method",
        "",
    ]
    methods = method_table(metrics)
    table = phase_table(rows)
    lines.extend(methods)
    lines.extend(["", f"## Every {PHASE_SECONDS} s", ""])
    lines.extend(table)
    lines.append("")
    markdown = "\n".join(lines)
    output = Path(arguments.output)
    report_path = output / f"{arguments.name}.md"
    report_path.write_text(markdown, encoding="utf-8")
    raw = {"rows": rows, "samples": samples}
    data = json.dumps(raw, indent=1)
    raw_path = output / f"{arguments.name}-samples.json"
    raw_path.write_text(data, encoding="utf-8")
    return markdown
