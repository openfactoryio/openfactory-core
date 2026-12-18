import json
import openfactory.config as config
from openfactory.kafka.ksql import KSQLDBClient
from openfactory.kafka import AssetProducer
from openfactory.schemas.apps import OpenFactoryAppSchema


def discover_prometheus_registry(ksqlClient: KSQLDBClient) -> str | None:
    """
    Discover the deployed Prometheus Metrics Registry.

    Returns:
        str | None: Asset UUID of the registry, or None if no registry
        is deployed.
    """
    query = "select ASSET_UUID from ASSETS_TYPE where TYPE='Prometheus.Registry';"
    registry = ksqlClient.query(query)
    return registry[0]['ASSET_UUID'] if registry else None


def register_prometheus_target(app: OpenFactoryAppSchema,
                               ksqlClient: KSQLDBClient, bootstrap_servers: str):
    """
    Register a new Prometheus target

    Args:
        app (OpenFactoryAppSchema): OpenFactory app to register.
        ksqlClient: (KSQLDBClient) KSQL client for executing queries.
        bootstrap_servers (str): Kafka bootstrap server address.
    """
    # only for docker deployment platform
    if not config.DEPLOYMENT_PLATFORM == 'docker':
        return

    topic = ksqlClient.get_kafka_topic('METRICS_TARGETS_SOURCE')
    producer = AssetProducer(ksqlClient=ksqlClient, bootstrap_servers=bootstrap_servers)
    for rep_uuid in app.replicas_uuid():
        producer.produce(
            topic=topic,
            key=rep_uuid,
            value=json.dumps({
                "HOST": rep_uuid.lower(),
                "PORT": str(app.metrics.port),
                "PATH": app.metrics.path
            })
        )
    producer.flush()


def deregister_prometheus_target(target_uuid: str,
                                 ksqlClient: KSQLDBClient, bootstrap_servers: str):
    """
    Deregister a new Prometheus target

    Args:
        target_uuid (str): OpenFactory UUID of target to deregister.
        ksqlClient: (KSQLDBClient) KSQL client for executing queries.
        bootstrap_servers (str): Kafka bootstrap server address.
    """
    topic = ksqlClient.get_kafka_topic('METRICS_TARGETS_SOURCE')
    producer = AssetProducer(ksqlClient=ksqlClient, bootstrap_servers=bootstrap_servers)
    producer.produce(
        topic=topic,
        key=target_uuid,
        value=None
    )
    producer.flush()
