import json
import subprocess
import threading
import time

SAMPLE_INTERVAL_S = 5.0
COMPONENTS = (
    "polls-api",
    "polls-relay",
    "polls-aggregator",
    "postgres-primary",
    "postgres-replica",
    "pgbouncer",
    "redis",
    "kafka",
)
METRICS_PORT = 9100


def kubectl_json(*arguments: str) -> dict:
    command = ["kubectl", *arguments, "-o", "json"]
    completed = subprocess.run(command, capture_output=True, text=True, timeout=20)
    if completed.returncode != 0:
        return {}
    return json.loads(completed.stdout)


def kubectl_raw(path: str) -> str:
    command = ["kubectl", "get", "--raw", path]
    completed = subprocess.run(command, capture_output=True, text=True, timeout=20)
    if completed.returncode != 0:
        return ""
    return completed.stdout


def millicores(quantity: str) -> float:
    if quantity.endswith("n"):
        nanos = float(quantity[:-1])
        return nanos / 1_000_000
    if quantity.endswith("u"):
        micros = float(quantity[:-1])
        return micros / 1_000
    if quantity.endswith("m"):
        return float(quantity[:-1])
    cores = float(quantity)
    return cores * 1000


def component_of(pod_name: str) -> str:
    for component in COMPONENTS:
        if pod_name.startswith(component):
            return component
    return "other"


def metric_sum(text: str, name: str) -> float:
    total = 0.0
    for line in text.splitlines():
        if line.startswith(name):
            value = line.rsplit(" ", 1)[1]
            total += float(value)
    return total


class Sampler:
    def __init__(self, namespace: str):
        self._namespace = namespace
        self.samples: list[dict] = []

    def run(self, stop: threading.Event) -> None:
        while not stop.is_set():
            started = time.time()
            sample = self.sample()
            sample["at"] = started
            self.samples.append(sample)
            elapsed = time.time() - started
            pause = max(SAMPLE_INTERVAL_S - elapsed, 0.0)
            stop.wait(pause)

    def sample(self) -> dict:
        hpa = kubectl_json("-n", self._namespace, "get", "hpa", "polls-api")
        status = hpa.get("status", {})
        pods = kubectl_json("-n", self._namespace, "get", "pods")
        usage_path = f"/apis/metrics.k8s.io/v1beta1/namespaces/{self._namespace}/pods"
        usage_text = kubectl_raw(usage_path)
        usage = json.loads(usage_text) if usage_text else {}
        sample = {
            "hpa_current": status.get("currentReplicas", 0),
            "hpa_desired": status.get("desiredReplicas", 0),
            "hpa_utilization": self._utilization(status),
            "ready_api_pods": 0,
            "api_restarts": 0,
            "cpu": {},
            "outbox_backlog": 0.0,
            "consumer_lag": 0.0,
            "shed": 0.0,
        }
        for pod in pods.get("items", []):
            self._add_pod(sample, pod)
        for item in usage.get("items", []):
            name = item["metadata"]["name"]
            component = component_of(name)
            for container in item.get("containers", []):
                quantity = container["usage"]["cpu"]
                used = millicores(quantity)
                sample["cpu"][component] = sample["cpu"].get(component, 0.0) + used
        return sample

    def _add_pod(self, sample: dict, pod: dict) -> None:
        name = pod["metadata"]["name"]
        component = component_of(name)
        statuses = pod.get("status", {}).get("containerStatuses", [])
        ready = all(status.get("ready") for status in statuses) and bool(statuses)
        if component == "polls-api":
            sample["api_restarts"] += sum(status.get("restartCount", 0) for status in statuses)
            if ready:
                sample["ready_api_pods"] += 1
                sample["shed"] += self._pod_metric(name, "polls_shed_requests_total")
        if component == "polls-relay" and ready:
            sample["outbox_backlog"] += self._pod_metric(name, "polls_outbox_backlog")
        if component == "polls-aggregator" and ready:
            sample["consumer_lag"] += self._pod_metric(name, "polls_consumer_lag")

    def _pod_metric(self, pod_name: str, metric: str) -> float:
        path = f"/api/v1/namespaces/{self._namespace}/pods/{pod_name}:{METRICS_PORT}/proxy/metrics"
        text = kubectl_raw(path)
        return metric_sum(text, metric)

    @staticmethod
    def _utilization(status: dict) -> int:
        for metric in status.get("currentMetrics", []) or []:
            resource = metric.get("resource", {})
            current = resource.get("current", {})
            if "averageUtilization" in current:
                return current["averageUtilization"]
        return 0
