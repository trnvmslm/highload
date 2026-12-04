import argparse
import json
import subprocess
import threading
import time
from pathlib import Path

from bench.k8s.report import write_report
from bench.k8s.sampler import Sampler

SCRIPT = Path(__file__).parent / "loadtest.js"
DEFAULT_OUTPUT = Path("results/sis4")


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="k6 load test against the cluster with HPA and CPU sampling")
    parser.add_argument("--target", default="localhost:30051")
    parser.add_argument("--base-rps", type=int, default=200)
    parser.add_argument("--peak-rps", type=int, default=2000)
    parser.add_argument("--max-vus", type=int, default=200)
    parser.add_argument("--namespace", default="polls")
    parser.add_argument("--name", default="k8s-loadtest")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    return parser.parse_args()


def run_k6(arguments: argparse.Namespace, summary_path: Path) -> int:
    command = [
        "k6",
        "run",
        "--quiet",
        "-e",
        f"SUMMARY_PATH={summary_path}",
        "-e",
        f"TARGET={arguments.target}",
        "-e",
        f"BASE_RPS={arguments.base_rps}",
        "-e",
        f"PEAK_RPS={arguments.peak_rps}",
        "-e",
        f"MAX_VUS={arguments.max_vus}",
        str(SCRIPT),
    ]
    completed = subprocess.run(command, cwd=SCRIPT.parent)
    return completed.returncode


def main() -> None:
    arguments = parse_arguments()
    arguments.output.mkdir(parents=True, exist_ok=True)
    summary_path = arguments.output / f"{arguments.name}-k6.json"
    summary_path = summary_path.resolve()
    sampler = Sampler(arguments.namespace)
    stop = threading.Event()
    thread = threading.Thread(target=sampler.run, args=(stop,), daemon=True)
    started_at = time.time()
    thread.start()
    exit_code = run_k6(arguments, summary_path)
    stop.set()
    thread.join()
    summary_text = summary_path.read_text(encoding="utf-8")
    summary = json.loads(summary_text)
    markdown = write_report(arguments, summary, sampler.samples, started_at)
    print(markdown)
    print(f"k6 exit code {exit_code}")


if __name__ == "__main__":
    main()
