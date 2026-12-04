import logging

from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import KafkaError, TopicAlreadyExistsError

from polls import metrics
from polls.config import Settings
from polls.resilience import Backoff, retry_forever

log = logging.getLogger(__name__)

KAFKA_STARTUP_ERRORS = (KafkaError, OSError)
STARTUP_BACKOFF = Backoff(0.2, 5.0)


async def _create_topic(settings: Settings) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap)
    await admin.start()
    try:
        topic = NewTopic(settings.kafka_topic, num_partitions=settings.kafka_partitions, replication_factor=1)
        await admin.create_topics([topic])
        log.info("created topic %s with %s partitions", settings.kafka_topic, settings.kafka_partitions)
    except TopicAlreadyExistsError:
        pass
    finally:
        await admin.close()


async def ensure_topic(settings: Settings, worker: str) -> None:
    def report(error: BaseException) -> None:
        metrics.WORKER_ERRORS.labels(worker).inc()
        log.warning("waiting for Kafka: %s", error)

    await retry_forever(lambda: _create_topic(settings), KAFKA_STARTUP_ERRORS, STARTUP_BACKOFF, report)


def build_producer(settings: Settings) -> AIOKafkaProducer:
    return AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap,
        enable_idempotence=True,
        acks="all",
        linger_ms=5,
        request_timeout_ms=5000,
    )
