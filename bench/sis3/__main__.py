import argparse
from functools import partial
from pathlib import Path

from bench.sis3 import archive, explain, setup, workload
from bench.sis3.connections import connect
from bench.sis3.report import StageResult, to_markdown
from bench.sis3.runner import run, summarize_by_operation
from bench.sis3.stages import POOLER_REPLICA_DSN, STAGES, Stage

MEASURED_SEED = 42
WARMUP_SEED = 7
FIRST_MEASURED_VOTER = 10000000
FIRST_WARMUP_VOTER = 20000000
DEFAULT_OUTPUT = Path("results/sis3")


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Before/after benchmark of PostgreSQL tuning steps")
    parser.add_argument("--requests", type=int, default=4000)
    parser.add_argument("--warmup", type=int, default=400)
    parser.add_argument("--threads", type=int, default=16)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    return parser.parse_args()


def run_stage(stage: Stage, arguments: argparse.Namespace) -> StageResult:
    print(f"[{stage.name}] preparing database", flush=True)
    setup.prepare_database(stage.schema_file)
    if stage.reader_dsn == POOLER_REPLICA_DSN:
        setup.wait_for_replica()

    database = connect(stage.pooled, stage.writer_dsn, stage.reader_dsn)
    action = partial(workload.execute, database, stage)
    warmup_requests = workload.build_requests(arguments.warmup, WARMUP_SEED, FIRST_WARMUP_VOTER)
    measured_requests = workload.build_requests(arguments.requests, MEASURED_SEED, FIRST_MEASURED_VOTER)

    print(f"[{stage.name}] warm-up", flush=True)
    run(warmup_requests, arguments.threads, action)
    plans = explain.capture_plans(database, stage)
    plans_directory = arguments.output / "plans" / stage.name
    explain.save_plans(plans, plans_directory)

    print(f"[{stage.name}] measuring", flush=True)
    samples, elapsed_s = run(measured_requests, arguments.threads, action)
    database.close()
    stats = summarize_by_operation(samples, elapsed_s)

    archive_ms = None
    if stage.archive_mode is not None:
        archive_ms = archive.archive_oldest_polls(stage.archive_mode)
    return StageResult(stage, stats, plans, archive_ms)


def main() -> None:
    arguments = parse_arguments()
    results = [run_stage(stage, arguments) for stage in STAGES]
    report = to_markdown(results, arguments.requests, arguments.warmup, arguments.threads)
    arguments.output.mkdir(parents=True, exist_ok=True)
    report_path = arguments.output / "report.md"
    report_path.write_text(report, encoding="utf-8")
    print(report)


if __name__ == "__main__":
    main()
