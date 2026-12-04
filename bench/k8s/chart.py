import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

BLUE = "#257de0"
ORANGE = "#f47230"
TEXT = "#191919"
MUTED = "#666666"
GRID = "#e6e6e6"
DEFAULT_SAMPLES = Path("results/sis4/k8s-loadtest-samples.json")
DEFAULT_CHART = Path("docs/images/sis4-k8s-loadtest.png")


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Chart of the Kubernetes load test: load, latency and API pods")
    parser.add_argument("--samples", type=Path, default=DEFAULT_SAMPLES)
    parser.add_argument("--output", type=Path, default=DEFAULT_CHART)
    return parser.parse_args()


def style(axis, title: str, unit: str) -> None:
    axis.set_title(title, loc="left", fontsize=11, color=TEXT)
    axis.set_ylabel(unit, color=MUTED)
    axis.grid(axis="y", color=GRID, linewidth=0.8)
    axis.tick_params(colors=MUTED, labelsize=9)
    for side in ("top", "right"):
        axis.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        axis.spines[side].set_color(GRID)


def draw(rows: list[dict], output: Path) -> None:
    seconds = [row["t"] for row in rows]
    target = [row["target_rps"] for row in rows]
    sent = [row["sent_rps"] for row in rows]
    p50 = [row["p50"] for row in rows]
    p99 = [row["p99"] for row in rows]
    pods = [row["api_pods"] for row in rows]
    figure, axes = plt.subplots(3, 1, figsize=(9, 8.5), sharex=True, height_ratios=[3, 3, 2])
    load_axis, latency_axis, pods_axis = axes
    load_axis.plot(seconds, target, color=ORANGE, linewidth=2, linestyle="--", label="target (k6 arrival rate)")
    load_axis.plot(seconds, sent, color=BLUE, linewidth=2, label="sent and answered")
    load_axis.legend(frameon=False, fontsize=9, loc="upper left")
    style(load_axis, "Load", "requests / s")
    latency_axis.plot(seconds, p50, color=BLUE, linewidth=2)
    latency_axis.plot(seconds, p99, color=ORANGE, linewidth=2)
    latency_axis.set_yscale("log")
    latency_axis.legend(["p50", "p99"], frameon=False, fontsize=9, loc="upper left")
    style(latency_axis, "Latency, all methods", "ms, log scale")
    pods_axis.step(seconds, pods, where="post", color=BLUE, linewidth=2)
    pods_axis.set_ylim(0, 7)
    style(pods_axis, "Ready polls-api pods (HPA 2-6, CPU target 60 %)", "pods")
    pods_axis.set_xlabel("time since start, s", color=MUTED)
    figure.tight_layout()
    output.parent.mkdir(parents=True, exist_ok=True)
    figure.savefig(output, dpi=130, facecolor="white")


def main() -> None:
    arguments = parse_arguments()
    text = arguments.samples.read_text(encoding="utf-8")
    data = json.loads(text)
    draw(data["rows"], arguments.output)
    print(arguments.output)


if __name__ == "__main__":
    main()
