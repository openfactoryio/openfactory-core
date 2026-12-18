import json
from unittest import TestCase
from unittest.mock import call, patch, MagicMock
from openfactory.monitoring.utils import discover_prometheus_registry, register_prometheus_target, deregister_prometheus_target
from openfactory.kafka.ksql import KSQLDBClientException


class TestUtils(TestCase):
    """
    Unit tests for Prometheus registry helper functions.
    """

    def test_discover_prometheus_registry(self):
        """ Should return the UUID of the deployed Prometheus registry. """

        ksql = MagicMock()
        ksql.query.return_value = [{"ASSET_UUID": "registry-1"}]

        result = discover_prometheus_registry(ksql)

        self.assertEqual(result, "registry-1")
        ksql.query.assert_called_once_with(
            "select ASSET_UUID from ASSETS_TYPE where TYPE='Prometheus.Registry';"
        )

    def test_discover_prometheus_registry_not_found(self):
        """ Should return None when no registry exists. """

        ksql = MagicMock()
        ksql.query.return_value = []

        result = discover_prometheus_registry(ksql)

        self.assertIsNone(result)
        ksql.query.assert_called_once_with(
            "select ASSET_UUID from ASSETS_TYPE where TYPE='Prometheus.Registry';"
        )

    def test_discover_prometheus_registry_query_failure(self):
        """ Should propagate ksqlDB query failures. """

        ksql = MagicMock()
        ksql.query.side_effect = KSQLDBClientException("Query failed")

        with self.assertRaises(KSQLDBClientException):
            discover_prometheus_registry(ksql)

    @patch("openfactory.monitoring.utils.AssetProducer")
    def test_register_prometheus_target(self, MockAssetProducer):
        """ Should publish one Prometheus target registration per replica. """

        app = MagicMock()
        app.replicas_uuid.return_value = ["APP-1", "APP-2"]
        app.metrics = MagicMock()
        app.metrics.port = 4000
        app.metrics.path = "/metrics"

        ksql = MagicMock()
        ksql.get_kafka_topic.return_value = "metrics-topic"
        producer = MockAssetProducer.return_value

        with patch("openfactory.monitoring.utils.config.DEPLOYMENT_PLATFORM", "docker"):
            register_prometheus_target(app, ksqlClient=ksql, bootstrap_servers="broker:9092")

        ksql.get_kafka_topic.assert_called_once_with("METRICS_TARGETS_SOURCE")
        MockAssetProducer.assert_called_once_with(ksqlClient=ksql, bootstrap_servers="broker:9092")

        producer.produce.assert_has_calls(
            [
                call(
                    topic="metrics-topic",
                    key="APP-1",
                    value=json.dumps(
                        {
                            "HOST": "app-1",
                            "PORT": "4000",
                            "PATH": "/metrics",
                        }
                    ),
                ),
                call(
                    topic="metrics-topic",
                    key="APP-2",
                    value=json.dumps(
                        {
                            "HOST": "app-2",
                            "PORT": "4000",
                            "PATH": "/metrics",
                        }
                    ),
                ),
            ]
        )
        self.assertEqual(producer.produce.call_count, 2)
        producer.flush.assert_called_once()

    @patch("openfactory.monitoring.utils.AssetProducer")
    def test_register_prometheus_target_non_docker(self, MockAssetProducer):
        """ Should do nothing when deployment platform is not Docker. """

        app = MagicMock()
        ksql = MagicMock()

        with patch("openfactory.monitoring.utils.config.DEPLOYMENT_PLATFORM", "not docker"):
            register_prometheus_target(
                app,
                ksqlClient=ksql,
                bootstrap_servers="broker:9092"
            )

        ksql.get_kafka_topic.assert_not_called()
        MockAssetProducer.assert_not_called()

    @patch("openfactory.monitoring.utils.AssetProducer")
    def test_deregister_prometheus_target(self, MockAssetProducer):
        """ Should publish tombstone message to deregister target. """

        ksql = MagicMock()
        ksql.get_kafka_topic.return_value = "metrics-topic"
        producer = MockAssetProducer.return_value

        deregister_prometheus_target(target_uuid="APP1", ksqlClient=ksql, bootstrap_servers="broker:9092")

        ksql.get_kafka_topic.assert_called_once_with("METRICS_TARGETS_SOURCE")
        MockAssetProducer.assert_called_once_with(ksqlClient=ksql, bootstrap_servers="broker:9092")
        producer.produce.assert_called_once_with(
            topic="metrics-topic",
            key="APP1",
            value=None
        )
        producer.flush.assert_called_once()
