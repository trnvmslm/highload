import os
from dataclasses import dataclass, fields

TRUE_VALUES = {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    storage: str = "postgres"
    grpc_port: int = 50051
    rest_port: int = 8080
    metrics_port: int = 9100
    primary_dsn: str = "host=localhost port=16432 dbname=polls user=polls password=polls"
    replica_dsn: str = "host=localhost port=16432 dbname=polls_replica user=polls password=polls"
    redis_url: str = "redis://localhost:16379/0"
    kafka_bootstrap: str = "localhost:19092"
    kafka_topic: str = "vote-events"
    kafka_partitions: int = 6
    db_pool_size: int = 10
    db_timeout_s: float = 0.5
    redis_timeout_s: float = 0.05
    request_budget_s: float = 1.0
    max_in_flight: int = 64
    votes_per_user_per_second: int = 5
    cache_enabled: bool = True
    local_cache_enabled: bool = True
    breakers_enabled: bool = True
    poll_cache_ttl_s: float = 60.0
    results_cache_ttl_s: float = 10.0
    local_poll_ttl_s: float = 2.0
    local_results_ttl_s: float = 1.0
    vote_counter_mode: str = "outbox"
    relay_batch_size: int = 500
    relay_idle_s: float = 0.05
    aggregator_batch_size: int = 1000
    aggregator_poll_ms: int = 200
    applied_events_retention_s: int = 3600
    max_connection_age_s: int = 30
    shutdown_drain_s: float = 5.0
    shutdown_grace_s: float = 5.0


def _convert(raw: str, default):
    if isinstance(default, bool):
        return raw.strip().lower() in TRUE_VALUES
    if isinstance(default, int):
        return int(raw)
    if isinstance(default, float):
        return float(raw)
    return raw


def load_settings(environ: dict[str, str] | None = None) -> Settings:
    source = os.environ if environ is None else environ
    defaults = Settings()
    values = {}
    for field in fields(Settings):
        variable = field.name.upper()
        raw = source.get(variable)
        if raw is not None:
            default = getattr(defaults, field.name)
            values[field.name] = _convert(raw, default)
    return Settings(**values)
