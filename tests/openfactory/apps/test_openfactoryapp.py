import unittest
from unittest.mock import patch, MagicMock, AsyncMock, call
import signal
import os
import json
from datetime import datetime
from openfactory import __version__
from openfactory.exceptions import OFAException
from openfactory.kafka.ksql import KSQLDBClientException
from openfactory.apps import OpenFactoryApp
from openfactory.assets import AssetAttribute
from openfactory.filelayer.backend import FileBackend


class TestOpenFactoryApp(unittest.TestCase):
    """
    Tests for class OpenFactoryApp
    """

    def setUp(self):
        self.ksql_mock = MagicMock()

        # Patch AssetProducer
        self.asset_producer_patcher = patch("openfactory.assets.asset_base.AssetProducer")
        self.MockAssetProducer = self.asset_producer_patcher.start()
        self.addCleanup(self.asset_producer_patcher.stop)

        # Patch wait_until
        self.wait_until_patcher = patch("openfactory.assets.asset_base.BaseAsset.wait_until", return_value=True)
        self.mock_wait_until = self.wait_until_patcher.start()
        self.addCleanup(self.wait_until_patcher.stop)

        # Patch get_nats_cluster_url
        self.get_nats_cluster_url_patcher = patch(
            "openfactory.assets.asset_base.get_nats_cluster_url",
            return_value="nats://mock"
        )
        self.mock_get_nats_cluster_url = self.get_nats_cluster_url_patcher.start()
        self.addCleanup(self.get_nats_cluster_url_patcher.stop)

        # Patch NATSSubscriber
        self.nats_subscriber_patcher = patch("openfactory.assets.asset_base.NATSSubscriber")
        self.mock_nats_subscriber = self.nats_subscriber_patcher.start()
        self.addCleanup(self.nats_subscriber_patcher.stop)

        # Patch deregister_asset
        self.deregister_patcher = patch('openfactory.apps.ofaapp.deregister_asset')
        self.mock_deregister = self.deregister_patcher.start()
        self.addCleanup(self.deregister_patcher.stop)

        # Freeze datetime for deterministic AssetAttribute.timestamp
        self.fixed_ts = datetime(2023, 1, 1, 12, 0, 0)
        datetime_patcher = patch("openfactory.assets.utils.time_methods.datetime")
        self.mock_datetime = datetime_patcher.start()
        self.addCleanup(datetime_patcher.stop)

        # Make datetime.now() return fixed timestamp
        self.mock_datetime.now.return_value = self.fixed_ts
        # Allow datetime(...) constructor to still work
        self.mock_datetime.side_effect = lambda *a, **kw: datetime(*a, **kw)

    def test_inheritance(self):
        """ Test if OpenFactoryApp derives from Asset """
        from openfactory.assets import Asset
        self.assertTrue(issubclass(OpenFactoryApp, Asset), "OpenFactoryApp should derive from Asset")

    def test_initialization_with_replicated_swarm_service(self):
        """ App UUID is enriched with the swarm task slot for replicated services. """

        with patch.dict(os.environ, {
            "APP_UUID": "env-uuid",
            "SWARM_REPLICAS": "2",
            "SWARM_TASK_SLOT": "3",
        }):
            app = OpenFactoryApp(
                ksqlClient=self.ksql_mock,
                bootstrap_servers="mocked_broker",
                asset_router_url="mocked_asset_url",
                test_mode=True,
            )

        self.assertEqual(app.asset_uuid, "env-uuid-3")

    def test_initialization_with_single_replica_keeps_uuid(self):
        """ App UUID is unchanged for a single replica. """

        with patch.dict(os.environ, {
            "APP_UUID": "env-uuid",
            "SWARM_REPLICAS": "1",
            "SWARM_TASK_SLOT": "3",
        }):
            app = OpenFactoryApp(
                ksqlClient=self.ksql_mock,
                bootstrap_servers="mocked_broker",
                asset_router_url="mocked_asset_url",
                test_mode=True,
            )

        self.assertEqual(app.asset_uuid, "env-uuid")

    def test_initialization_with_env_vars(self):
        """ Test initialization with external environment variables set """

        with patch.dict(os.environ, {
            'APPLICATION_VERSION': '1.0.0',
            'APPLICATION_MANUFACTURER': 'TestFactory',
            'APPLICATION_LICENSE': 'MIT',
            'APP_UUID': 'env-uuid',
            'ASSET_ROUTER_URL': 'http://mocked.router.test'
        }, clear=True):
            import importlib
            import openfactory.apps.ofaapp as openfactoryapp
            importlib.reload(openfactoryapp)
            OpenFactoryApp = openfactoryapp.OpenFactoryApp

            app = OpenFactoryApp(bootstrap_servers='mocked_broker', ksqlClient=self.ksql_mock, test_mode=True)

            self.assertEqual(app.application_version.value, '1.0.0')
            self.assertEqual(app.application_manufacturer.value, 'TestFactory')
            self.assertEqual(app.application_license.value, 'MIT')
            self.assertEqual(app.asset_uuid, 'env-uuid')

    def test_missing_asset_router_url_raises(self):
        """ Initialization should fail if ASSET_ROUTER_URL is missing """

        with patch.dict(os.environ, {
            'APPLICATION_VERSION': '1.0.0',
            'APPLICATION_MANUFACTURER': 'TestFactory',
            'APPLICATION_LICENSE': 'MIT',
            'APP_UUID': 'env-uuid'
            # ASSET_ROUTER_URL intentionally missing
        }, clear=True):

            import importlib
            import openfactory.apps.ofaapp as openfactoryapp
            importlib.reload(openfactoryapp)
            OpenFactoryApp = openfactoryapp.OpenFactoryApp

            with self.assertRaises(OFAException) as ctx:
                OpenFactoryApp(
                    bootstrap_servers='mocked_broker',
                    ksqlClient=self.ksql_mock
                )

            self.assertIn("ASSET_ROUTER_URL", str(ctx.exception))

    @patch("openfactory.apps.ofaapp.StorageBackendSchema")
    def test_storage_initialization(self, MockStorageSchema):
        """ Test that storage JSON is parsed and runtime backend instances are created """

        # Mock backend instance
        mock_backend_instance = MagicMock(spec=FileBackend)
        mock_backend_instance.config = MagicMock()
        mock_backend_instance.config.type = "nfs"
        mock_backend_instance.get_mount_spec.return_value = {}

        # Mock schema instance
        mock_schema_instance = MagicMock()
        mock_schema_instance.storage.create_backend_instance.return_value = mock_backend_instance

        # Every StorageBackendSchema(...) returns same mock schema
        MockStorageSchema.return_value = mock_schema_instance

        # Example storage JSON
        storage_json = json.dumps({
            "data": {
                "type": "nfs",
                "server": "10.0.5.2",
                "remote_path": "/nfs/data",
                "mount_point": "/mnt",
                "mount_options": ["rw", "noatime"]
            }
        })

        with patch.dict("os.environ", {"STORAGE": storage_json}):
            app = OpenFactoryApp(
                bootstrap_servers='mocked_broker',
                asset_router_url='mocked_asset_url',
                ksqlClient=self.ksql_mock
            )

        # Assert StorageBackendSchema called correctly
        MockStorageSchema.assert_called_once_with(storage=json.loads(storage_json)["data"])

        # Assert backend instance creation
        mock_schema_instance.storage.create_backend_instance.assert_called_once()

        # Assert storage dictionary exists
        self.assertIn("data", app.storage)

        # Assert backend stored correctly
        self.assertIs(app.storage["data"], mock_backend_instance)

    @patch("openfactory.apps.ofaapp.StorageBackendSchema")
    def test_multiple_storage_initialization(self, MockStorageSchema):
        """ Multiple storage backends are initialized correctly """

        # Backend mocks
        mock_data_backend = MagicMock(spec=FileBackend)
        mock_data_backend.config = MagicMock()
        mock_data_backend.config.type = "nfs"
        mock_data_backend.get_mount_spec.return_value = {}

        mock_cache_backend = MagicMock(spec=FileBackend)
        mock_cache_backend.config = MagicMock()
        mock_cache_backend.config.type = "local"
        mock_cache_backend.get_mount_spec.return_value = {}

        # Schema mocks
        mock_schema_1 = MagicMock()
        mock_schema_1.storage.create_backend_instance.return_value = mock_data_backend

        mock_schema_2 = MagicMock()
        mock_schema_2.storage.create_backend_instance.return_value = mock_cache_backend

        MockStorageSchema.side_effect = [
            mock_schema_1,
            mock_schema_2
        ]

        storage_json = json.dumps({
            "data": {
                "type": "nfs",
                "server": "10.0.5.2",
                "remote_path": "/nfs/data",
                "mount_point": "/mnt"
            },
            "cache": {
                "type": "local",
                "local_path": "/tmp/cache",
                "mount_point": "/cache"
            }
        })

        with patch.dict("os.environ", {"STORAGE": storage_json}):

            app = OpenFactoryApp(
                bootstrap_servers='mocked_broker',
                asset_router_url='mocked_asset_url',
                ksqlClient=self.ksql_mock
            )

        self.assertIn("data", app.storage)
        self.assertIn("cache", app.storage)

        self.assertIs(app.storage["data"], mock_data_backend)
        self.assertIs(app.storage["cache"], mock_cache_backend)

    def test_attributes_added(self):
        """ Test if attributes are added correctly to the app """
        # Instead of patching globally, we wrap add_attribute to spy calls while calling real method
        original_add_attribute = OpenFactoryApp.add_attribute

        call_args_list = []

        def spy_add_attribute(self_obj, *args, **kwargs):
            call_args_list.append((args, kwargs))
            return original_add_attribute(self_obj, *args, **kwargs)

        with patch.object(OpenFactoryApp, 'add_attribute', new=spy_add_attribute):
            OpenFactoryApp(ksqlClient=self.ksql_mock,
                           bootstrap_servers='mock_bootstrap', asset_router_url='mocked_asset_url')

        # Check that the expected attribute_ids were added
        expected_ids = ['application_version', 'application_manufacturer', 'application_license']
        actual_ids = [kwargs['asset_attribute'].id for args, kwargs in call_args_list]
        for attr_id in expected_ids:
            self.assertIn(attr_id, actual_ids, f"{attr_id} not added via add_attribute")

        # Check that each attribute was created with correct values, type, and tag
        for args, kwargs in call_args_list:
            attr: AssetAttribute = kwargs['asset_attribute']
            if attr.id == 'application_version':
                self.assertEqual(attr.value, 'latest', "Value mismatch for application_version")
                self.assertEqual(attr.type, 'Events', "Type mismatch for application_version")
                self.assertEqual(attr.tag, 'Application.Version', "Tag mismatch for application_version")
            elif attr.id == 'application_manufacturer':
                self.assertEqual(attr.value, 'OpenFactoryIO', "Value mismatch for application_manufacturer")
                self.assertEqual(attr.type, 'Events', "Type mismatch for application_manufacturer")
                self.assertEqual(attr.tag, 'Application.Manufacturer', "Tag mismatch for application_manufacturer")
            elif attr.id == 'application_license':
                self.assertEqual(attr.value, 'Polyform Noncommercial License 1.0.0', "Value mismatch for application_license")
                self.assertEqual(attr.type, 'Events', "Type mismatch for application_license")
                self.assertEqual(attr.tag, 'Application.License', "Tag mismatch for application_license")
            elif attr.id == 'openfactory_manufacturer':
                self.assertEqual(attr.value, 'OpenFactoryIO', "Value mismatch for openfactory_manufacturer")
                self.assertEqual(attr.type, 'Events', "Type mismatch for openfactory_manufacturer")
                self.assertEqual(attr.tag, 'Library.Manufacturer', "Tag mismatch for openfactory_manufacturer")
            elif attr.id == 'openfactory_license':
                self.assertEqual(attr.value, 'Polyform Noncommercial License 1.0.0', "Value mismatch for openfactory_license")
                self.assertEqual(attr.type, 'Events', "Type mismatch for openfactory_license")
                self.assertEqual(attr.tag, 'Library.License', "Tag mismatch for openfactory_license")
            elif attr.id == 'openfactory_version':
                self.assertEqual(attr.value, __version__, "Value mismatch for openfactory_version")
                self.assertEqual(attr.type, 'Events', "Type mismatch for openfactory_version")
                self.assertEqual(attr.tag, 'Library.Version', "Tag mismatch for openfactory_version")

    @patch('openfactory.apps.ofaapp.configure_logger')
    def test_logger_is_configured_correctly(self, mock_configure_logger):
        """ Test that logger is configured with correct prefix and level. """
        mock_logger = MagicMock()
        mock_configure_logger.return_value = mock_logger

        app = OpenFactoryApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers='mock-bootstrap',
            asset_router_url='mocked_asset_url',
            loglevel='DEBUG'
        )

        mock_configure_logger.assert_called_once_with(
            'DEV-UUID',
            prefix='DEV-UUID',
            level='DEBUG'
        )
        self.assertIs(app.logger, mock_logger)
        calls = [call.args[0] for call in mock_logger.debug.call_args_list]
        self.assertIn("Setup OpenFactory App DEV-UUID", calls)

    def test_signal_sigint(self):
        """ Verify SIGINT delegates to shutdown. """
        app = OpenFactoryApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers="mock_bootstrap",
            asset_router_url="mocked_asset_url"
        )

        app.shutdown = MagicMock()

        with patch("openfactory.apps.ofaapp.signal.Signals") as mock_signals:
            mock_signals.return_value.name = "SIGINT"
            with self.assertRaises(SystemExit):
                app.signal_handler(signal.SIGINT, None)

        app.shutdown.assert_called_once()

    def test_signal_sigterm(self):
        """ Verify SIGTERM delegates to shutdown. """
        app = OpenFactoryApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers="mock_bootstrap",
            asset_router_url="mocked_asset_url"
        )

        app.shutdown = MagicMock()

        with patch("openfactory.apps.ofaapp.signal.Signals") as mock_signals:
            mock_signals.return_value.name = "SIGTERM"
            with self.assertRaises(SystemExit):
                app.signal_handler(signal.SIGTERM, None)

        app.shutdown.assert_called_once()

    def test_main_loop_not_implemented(self):
        """ Test call to main_loop raise NotImplementedError """
        app = OpenFactoryApp(ksqlClient=self.ksql_mock,
                             bootstrap_servers='mock_bootstrap', asset_router_url='mocked_asset_url')
        with self.assertRaises(NotImplementedError):
            app.main_loop()

    def test_run_invokes_main_loop(self):
        """ Test run method invokes main_loop """
        app = OpenFactoryApp(ksqlClient=self.ksql_mock, bootstrap_servers='mock_bootstrap',
                             asset_router_url='mocked_asset_url', test_mode=True)
        app.main_loop = MagicMock()
        app.run()
        app.main_loop.assert_called_once()

    def test_run_handles_main_loop_exception(self):
        """ Verify run() invokes shutdown on main loop failure. """
        app = OpenFactoryApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers="mock_bootstrap",
            asset_router_url="mocked_asset_url",
            test_mode=True
        )

        app.main_loop = MagicMock(side_effect=Exception("Boom"))
        app.shutdown = MagicMock()

        app.run()

        app.shutdown.assert_called_once()

    def test_shutdown_is_idempotent(self):
        """ Verify shutdown() executes cleanup only once. """
        app = OpenFactoryApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers="mock_bootstrap",
            asset_router_url="mocked_asset_url"
        )

        app.app_event_loop_stopped = MagicMock()

        app.shutdown()
        app.shutdown()
        app.shutdown()

        self.mock_deregister.assert_called_once_with(
            "DEV-UUID",
            ksqlClient=self.ksql_mock,
            bootstrap_servers="mock_bootstrap"
        )
        app.app_event_loop_stopped.assert_called_once()
        self.assertTrue(app._shutdown_completed)

    def test_shutdown_sets_availability_to_unavailable(self):
        """ Test shutdown() marks the app as unavailable """
        app = OpenFactoryApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers="mock_bootstrap",
            asset_router_url="mocked_asset_url"
        )
        app.shutdown()
        self.assertEqual(app.avail.value, "UNAVAILABLE")

    def test_shutdown_after_signal_handler_is_noop(self):
        """ Verify shutdown() becomes a no-op after signal_handler already performed cleanup. """
        app = OpenFactoryApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers="mock_bootstrap",
            asset_router_url="mocked_asset_url"
        )

        app.app_event_loop_stopped = MagicMock()

        with patch("openfactory.apps.ofaapp.signal.Signals") as mock_signals:
            mock_signals.return_value.name = "SIGINT"
            with self.assertRaises(SystemExit):
                app.signal_handler(signal.SIGINT, None)

        # Simulate a second shutdown path (e.g. FastAPI/Flask runtime cleanup)
        app.shutdown()

        # Cleanup should only have happened once
        self.mock_deregister.assert_called_once_with(
            "DEV-UUID",
            ksqlClient=self.ksql_mock,
            bootstrap_servers="mock_bootstrap"
        )
        app.app_event_loop_stopped.assert_called_once()
        self.assertTrue(app._shutdown_completed)

    def test_signal_handler_calls_shutdown(self):
        """ Signal handler should delegate cleanup to shutdown(). """
        app = OpenFactoryApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers="mock_bootstrap",
            asset_router_url="mocked_asset_url"
        )

        app.shutdown = MagicMock()

        with patch("openfactory.apps.ofaapp.signal.Signals") as mock_signals:
            mock_signals.return_value.name = "SIGINT"
            with self.assertRaises(SystemExit):
                app.signal_handler(signal.SIGINT, None)

        app.shutdown.assert_called_once()


class TestOpenFactoryAppAsync(unittest.IsolatedAsyncioTestCase):
    """
    Test async methods of OpenFactoryApp
    """

    def setUp(self):
        self.ksql_mock = MagicMock()

        # Freeze datetime for deterministic AssetAttribute.timestamp
        self.fixed_ts = datetime(2023, 1, 1, 12, 0, 0)
        datetime_patcher = patch("openfactory.assets.utils.time_methods.datetime")
        self.mock_datetime = datetime_patcher.start()
        self.addCleanup(datetime_patcher.stop)

        # Make datetime.now() return fixed timestamp
        self.mock_datetime.now.return_value = self.fixed_ts
        # Allow datetime(...) constructor to still work
        self.mock_datetime.side_effect = lambda *a, **kw: datetime(*a, **kw)

    async def test_async_main_loop_not_implemented(self):
        """ Verify async_main_loop raises NotImplementedError by default. """
        app = OpenFactoryApp(bootstrap_servers='mocked_broker', asset_router_url='mocked_asset_url',
                             ksqlClient=self.ksql_mock, test_mode=True)
        with self.assertRaises(NotImplementedError):
            await app.async_main_loop()

    async def test_async_run_calls_welcome_and_adds_avail(self):
        """ Ensure async_run calls welcome_banner, adds 'avail' attribute, and runs async_main_loop. """
        app = OpenFactoryApp(bootstrap_servers='mocked_broker', asset_router_url='mocked_asset_url',
                             ksqlClient=self.ksql_mock, test_mode=True)

        # Mock async_main_loop
        app.async_main_loop = AsyncMock()

        # Patch welcome_banner
        with patch.object(app, "welcome_banner", return_value=None) as mock_banner:
            await app.async_run()

        # Check welcome banner called
        mock_banner.assert_called_once()

        # Check async_main_loop executed
        app.async_main_loop.assert_awaited_once()

    async def test_async_run_handles_exception(self):
        """ async_run() should shutdown on async main loop failure. """

        app = OpenFactoryApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers="mocked_broker",
            asset_router_url="mocked_asset_url",
            test_mode=True
        )

        app.async_main_loop = AsyncMock(side_effect=Exception("Boom"))
        app.shutdown = MagicMock()

        await app.async_run()

        app.shutdown.assert_called_once()

    def _create_metrics_app(self, app_uuid="DEV-UUID"):
        """ Create a test app with a predictable asset UUID and mocked producer/logger. """

        with patch.dict(os.environ, {"APP_UUID": app_uuid, "SWARM_REPLICAS": "1"}):
            app = OpenFactoryApp(
                ksqlClient=self.ksql_mock,
                bootstrap_servers="mock_bootstrap",
                asset_router_url="mocked_asset_url",
                test_mode=True
            )

        app.producer = MagicMock()
        app.logger = MagicMock()
        self.ksql_mock.get_kafka_topic.return_value = "metrics-topic"
        return app

    def _assert_metrics_registered(self, app):
        """ Verify the metrics registration key, endpoint and Kafka publication. """

        self.ksql_mock.get_kafka_topic.assert_called_once_with("METRICS_TARGETS_SOURCE")
        app.producer.produce.assert_called_once_with(
            topic="metrics-topic",
            key="DEV-UUID",
            value=json.dumps({
                "HOST": "dev-uuid",
                "PORT": "8000",
                "PATH": "/metrics"
            })
        )
        app.producer.flush.assert_called_once()

    @patch("openfactory.apps.ofaapp.discover_prometheus_registry")
    def test_register_prometheus_metrics_success(self, mock_discover_registry):
        """ Metrics registry is discovered and target registration message is sent. """

        mock_discover_registry.return_value = "PROM-UUID"
        app = self._create_metrics_app()

        with patch.dict(os.environ, {"DEPLOYMENT_PLATFORM": "docker"}):
            app.register_prometheus_metrics(metrics_port=8000, metrics_path="/metrics")

        mock_discover_registry.assert_called_once_with(self.ksql_mock)
        self._assert_metrics_registered(app)
        app.logger.info.assert_called_once_with(
            "Registering metrics for OpenFactory Prometheus Metrics Registry PROM-UUID"
        )
        app.logger.warning.assert_not_called()

    @patch("openfactory.apps.ofaapp.discover_prometheus_registry")
    def test_register_prometheus_metrics_no_registry(self, mock_discover_registry):
        """ Metrics registration succeeds even when no registry is deployed. """

        mock_discover_registry.return_value = None
        app = self._create_metrics_app()

        with patch.dict(os.environ, {"DEPLOYMENT_PLATFORM": "docker"}):
            app.register_prometheus_metrics(metrics_port=8000, metrics_path="/metrics")

        mock_discover_registry.assert_called_once_with(self.ksql_mock)
        self._assert_metrics_registered(app)
        app.logger.info.assert_called_once_with(
            "No Prometheus Metrics Registry deployed. "
            "Registering metrics for future discovery."
        )
        app.logger.warning.assert_not_called()

    def test_register_prometheus_metrics_replicas_without_registry(self):
        """ Each Docker replica registers its own endpoint even without a Metrics Registry. """

        self.ksql_mock.query.return_value = []
        producer = MagicMock()

        with patch.dict(os.environ, {"DEPLOYMENT_PLATFORM": "docker"}):
            for replica_uuid in ("DEV-UUID-1", "DEV-UUID-2"):
                app = self._create_metrics_app(app_uuid=replica_uuid)
                app.producer = producer
                app.register_prometheus_metrics(metrics_port=4000, metrics_path="/prometheus")
                app.logger.warning.assert_not_called()

        query = "select ASSET_UUID from ASSETS_TYPE where TYPE='Prometheus.Registry';"
        self.assertEqual(self.ksql_mock.query.call_args_list, [call(query), call(query)])
        self.assertEqual(
            self.ksql_mock.get_kafka_topic.call_args_list,
            [call("METRICS_TARGETS_SOURCE"), call("METRICS_TARGETS_SOURCE")]
        )
        self.assertEqual(
            producer.produce.call_args_list,
            [
                call(
                    topic="metrics-topic",
                    key="DEV-UUID-1",
                    value=json.dumps({
                        "HOST": "dev-uuid-1",
                        "PORT": "4000",
                        "PATH": "/prometheus"
                    })
                ),
                call(
                    topic="metrics-topic",
                    key="DEV-UUID-2",
                    value=json.dumps({
                        "HOST": "dev-uuid-2",
                        "PORT": "4000",
                        "PATH": "/prometheus"
                    })
                )
            ]
        )
        self.assertEqual(producer.flush.call_count, 2)

    @patch("openfactory.apps.ofaapp.discover_prometheus_registry")
    def test_register_prometheus_metrics_discovery_failure(self, mock_discover_registry):
        """ A registry discovery failure is logged without preventing registration. """

        failure = KSQLDBClientException("Query failed")
        mock_discover_registry.side_effect = failure
        app = self._create_metrics_app()

        with patch.dict(os.environ, {"DEPLOYMENT_PLATFORM": "docker"}):
            app.register_prometheus_metrics(metrics_port=8000, metrics_path="/metrics")

        mock_discover_registry.assert_called_once_with(self.ksql_mock)
        self._assert_metrics_registered(app)
        app.logger.warning.assert_called_once_with(
            "Could not discover Prometheus Metrics Registry: %s. "
            "Continuing with metrics registration.",
            failure
        )
        app.logger.info.assert_not_called()

    @patch("openfactory.apps.ofaapp.discover_prometheus_registry")
    def test_register_prometheus_metrics_topic_lookup_failure(self, mock_discover_registry):
        """ A Kafka topic lookup failure must not be swallowed as a discovery failure. """

        mock_discover_registry.return_value = None
        app = self._create_metrics_app()
        failure = KSQLDBClientException("Topic lookup failed")
        self.ksql_mock.get_kafka_topic.side_effect = failure

        with patch.dict(os.environ, {"DEPLOYMENT_PLATFORM": "docker"}):
            with self.assertRaises(KSQLDBClientException) as ctx:
                app.register_prometheus_metrics(metrics_port=8000, metrics_path="/metrics")

        self.assertIs(ctx.exception, failure)
        mock_discover_registry.assert_called_once_with(self.ksql_mock)
        self.ksql_mock.get_kafka_topic.assert_called_once_with("METRICS_TARGETS_SOURCE")
        app.producer.produce.assert_not_called()
        app.producer.flush.assert_not_called()
        app.logger.warning.assert_not_called()

    @patch("openfactory.apps.ofaapp.discover_prometheus_registry")
    def test_register_prometheus_metrics_produce_failure(self, mock_discover_registry):
        """ A Kafka publication failure must propagate to the caller. """

        mock_discover_registry.return_value = None
        app = self._create_metrics_app()
        failure = RuntimeError("Kafka publication failed")
        app.producer.produce.side_effect = failure

        with patch.dict(os.environ, {"DEPLOYMENT_PLATFORM": "docker"}):
            with self.assertRaises(RuntimeError) as ctx:
                app.register_prometheus_metrics(metrics_port=8000, metrics_path="/metrics")

        self.assertIs(ctx.exception, failure)
        mock_discover_registry.assert_called_once_with(self.ksql_mock)
        self.ksql_mock.get_kafka_topic.assert_called_once_with("METRICS_TARGETS_SOURCE")
        app.producer.produce.assert_called_once()
        app.producer.flush.assert_not_called()
        app.logger.warning.assert_not_called()

    @patch("openfactory.apps.ofaapp.discover_prometheus_registry")
    def test_register_prometheus_metrics_skipped_for_swarm(self, mock_discover_registry):
        """ Metrics target registration is skipped for Docker Swarm deployments. """

        app = self._create_metrics_app()

        with patch.dict(os.environ, {"DEPLOYMENT_PLATFORM": "swarm"}):
            app.register_prometheus_metrics(metrics_port=8000, metrics_path="/metrics")

        mock_discover_registry.assert_not_called()
        self.ksql_mock.get_kafka_topic.assert_not_called()
        app.producer.produce.assert_not_called()
        app.producer.flush.assert_not_called()
        app.logger.info.assert_not_called()
        app.logger.warning.assert_not_called()
