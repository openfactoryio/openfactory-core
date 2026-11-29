import unittest
import docker
import re
from unittest.mock import patch, MagicMock, call
from openfactory.schemas.common import Deploy, Resources, ResourcesDefinition, Placement
from openfactory.schemas.apps import OpenFactoryAppSchema
from openfactory.schemas.filelayer.nfs_backend import NFSBackendConfig
from openfactory.schemas.filelayer.local_backend import LocalBackendConfig
from openfactory.openfactory_manager import OpenFactoryManager
from openfactory.openfactory_deploy_strategy import OpenFactoryServiceDeploymentStrategy, SwarmDeploymentStrategy
from openfactory.exceptions import OFAException


class DummyDeploymentStrategy(OpenFactoryServiceDeploymentStrategy):

    def __init__(self):
        super().__init__()

    def deploy(self, *args, **kwargs):
        pass

    def remove(self, *args, **kwargs):
        pass


def create_mock_device(uuid="device-uuid-1", uns=None, connector_type="mocked_connector"):
    """ Mock a Device """
    device = MagicMock()
    device.uuid = uuid
    device.uns = uns or {}

    connector = MagicMock()
    connector.type = connector_type
    device.connector = connector

    return device


class TestOpenFactoryManager(unittest.TestCase):
    """
    Tests for class OpenFactoryManager
    """

    def setUp(self):
        self.manager = OpenFactoryManager.__new__(OpenFactoryManager)
        self.manager.ksql = MagicMock()
        self.manager.ksql.ksqldb_url = "http://mocked_ksql:8088"
        self.manager.bootstrap_servers = "mocked_bootstrap_servers"
        self.manager.deployment_strategy = MagicMock()

        self.asset_url_patcher = patch(
            "openfactory.openfactory.config.ASSET_ROUTER_URL",
            "http://mocked-asset-router"
        )
        self.asset_url_patcher.start()
        self.addCleanup(self.asset_url_patcher.stop)

    @patch("openfactory.openfactory_manager.load_plugin")
    @patch("openfactory.openfactory_manager.config")
    def test_init_success(self, mock_config, mock_load_plugin):
        """ Test construction of OpenFactoryManager instance """
        # Setup config mock
        mock_config.DEPLOYMENT_PLATFORM = "dummy_platform"

        # Make load_plugin return our dummy class
        mock_load_plugin.return_value = DummyDeploymentStrategy

        # Create a mock KSQLDBClient
        mock_ksql = MagicMock()

        # Instantiate OpenFactoryManager
        manager = OpenFactoryManager(mock_ksql, "mocked_broker")

        # Assertions
        self.assertIsInstance(manager.deployment_strategy, DummyDeploymentStrategy)
        self.assertIsNotNone(manager.bootstrap_servers)
        self.assertEqual(manager.bootstrap_servers, "mocked_broker")
        self.assertIs(manager.ksql, mock_ksql)

        # deployment_strategy should be constructed twice (per current code)
        self.assertEqual(mock_load_plugin.call_count, 1)

    @patch("openfactory.openfactory_manager.load_plugin")
    @patch("openfactory.openfactory_manager.config")
    def test_init_invalid_plugin(self, mock_config, mock_load_plugin):
        """ Test construction of OpenFactoryManager instance raises TypeError when invalid deployment platform """
        # Setup config mock
        mock_config.DEPLOYMENT_PLATFORM = "bad_platform"

        # Plugin that does NOT inherit from OpenFactoryServiceDeploymentStrategy
        class NotADeploymentStrategy:
            pass

        mock_load_plugin.return_value = NotADeploymentStrategy

        with self.assertRaises(TypeError) as ctx:
            OpenFactoryManager(ksqlClient=MagicMock(), bootstrap_servers="mocked_broker")

        self.assertIn("must inherit from OpenFactoryServiceDeploymentStrategy", str(ctx.exception))

    def test_build_traefik_labels_no_routing(self):
        """ No routing defined should return empty labels """
        app = OpenFactoryAppSchema(
            uuid="APP123",
            image="demo",
            routing=None
        )

        labels = self.manager._build_traefik_labels(app)
        self.assertEqual(labels, {})

    def test_build_traefik_labels_not_exposed(self):
        """ Routing not exposed should return empty labels """
        app = OpenFactoryAppSchema(
            uuid="APP123",
            image="demo",
            routing={"expose": False}
        )

        labels = self.manager._build_traefik_labels(app)
        self.assertEqual(labels, {})

    def test_build_traefik_labels_canonical_only(self):
        """ Canonical hostname should generate correct labels """
        app = OpenFactoryAppSchema(
            uuid="APP123",
            image="demo",
            routing={
                "expose": True,
                "port": 8000,
                "canonical_hostname": "app123.example.com"
            }
        )

        labels = self.manager._build_traefik_labels(app)

        expected_name = "ofa-app123"

        self.assertEqual(labels["traefik.enable"], "true")
        self.assertEqual(
            labels[f"traefik.http.routers.{expected_name}.rule"],
            "Host(`app123.example.com`)"
        )
        self.assertEqual(
            labels[f"traefik.http.routers.{expected_name}.service"],
            expected_name
        )
        self.assertEqual(
            labels[f"traefik.http.services.{expected_name}.loadbalancer.server.port"],
            "8000"
        )

    def test_build_traefik_labels_with_alias(self):
        """ Alias hostname should be included in rule """
        app = OpenFactoryAppSchema(
            uuid="APP123",
            image="demo",
            routing={
                "expose": True,
                "port": 8000,
                "canonical_hostname": "app123.example.com",
                "alias_hostname": "dashboard.example.com"
            }
        )

        labels = self.manager._build_traefik_labels(app)
        expected_rule = (
            "Host(`app123.example.com`) || Host(`dashboard.example.com`)"
        )
        rule = labels["traefik.http.routers.ofa-app123.rule"]
        self.assertEqual(rule, expected_rule)

        # ensure no duplicate host rules are generated
        self.assertEqual(rule.count("Host("), 2)

    def test_build_traefik_labels_uuid_normalization(self):
        """ UUID should be normalized in router/service name """
        app = OpenFactoryAppSchema(
            uuid="My_App_123",
            image="demo",
            routing={
                "expose": True,
                "port": 8000,
                "canonical_hostname": "my-app.example.com"
            }
        )

        labels = self.manager._build_traefik_labels(app)

        # normalize_name("My_App_123") -> "my-app-123"
        expected_name = "ofa-my-app-123"

        self.assertIn(f"traefik.http.routers.{expected_name}.rule", labels)
        self.assertIn(f"traefik.http.services.{expected_name}.loadbalancer.server.port", labels)

    def test_build_traefik_labels_with_same_alias_as_canonical(self):
        """ Alias identical to canonical hostname should not duplicate Host rule """
        app = OpenFactoryAppSchema(
            uuid="APP123",
            image="demo",
            routing={
                "expose": True,
                "port": 8000,
                "canonical_hostname": "app123.example.com",
                "alias_hostname": "app123.example.com"
            }
        )

        labels = self.manager._build_traefik_labels(app)
        expected_rule = "Host(`app123.example.com`)"

        self.assertEqual(
            labels["traefik.http.routers.ofa-app123.rule"],
            expected_rule
        )

    @patch.dict("os.environ", {"OPENFACTORY_ENV": "dev"})
    def test_build_traefik_labels_dev_mode_adds_path_prefix(self):
        """ Test that _build_traefik_labels adds path prefixes in dev environment """
        app = OpenFactoryAppSchema(
            uuid="APP123",
            image="demo",
            routing={
                "expose": True,
                "port": 8000,
                "canonical_hostname": "app.example.com"
            }
        )

        labels = self.manager._build_traefik_labels(app)

        name = "ofa-app123"
        path_prefix = "/app123"

        # external router exists
        self.assertIn(f"traefik.http.routers.{name}-external.rule", labels)

        self.assertEqual(
            labels[f"traefik.http.routers.{name}-external.rule"],
            f"Host(`localhost`) && PathPrefix(`{path_prefix}`)"
        )

        # Redirect middleware must execute before StripPrefix
        self.assertEqual(
            labels[f"traefik.http.routers.{name}-external.middlewares"],
            f"{name}-slash,{name}-strip"
        )

        # strip prefix middleware
        self.assertEqual(
            labels[f"traefik.http.middlewares.{name}-strip.stripprefix.prefixes"],
            path_prefix
        )

    @patch.dict("os.environ", {"OPENFACTORY_ENV": "dev"})
    def test_build_traefik_labels_trailing_slash_redirect(self):
        """ Should redirect application root URLs without a trailing slash. """

        app = OpenFactoryAppSchema(
            uuid="APP123",
            image="demo",
            routing={
                "expose": True,
                "port": 8000,
                "canonical_hostname": "app.example.com"
            }
        )

        labels = self.manager._build_traefik_labels(app)

        name = "ofa-app123"

        regex = labels[
            f"traefik.http.middlewares.{name}-slash.redirectregex.regex"
        ]

        replacement = labels[
            f"traefik.http.middlewares.{name}-slash.redirectregex.replacement"
        ]

        self.assertEqual(replacement, "${1}/${2}")

        # URLs requiring a trailing slash redirect
        matching_urls = [
            "http://localhost/app123",
            "http://localhost/app123?x=1",
            "http://localhost:8080/app123",
            "https://localhost/app123",
        ]

        for url in matching_urls:
            with self.subTest(url=url):
                self.assertIsNotNone(re.fullmatch(regex, url))

        # URLs that must not be redirected
        non_matching_urls = [
            "http://localhost/app123/",
            "http://localhost/app123/?x=1",
            "http://localhost/app123/docs",
            "http://localhost/app123/api/assets",
            "http://localhost/app123/api/assets/",
            "http://localhost/app123-other",
        ]

        for url in non_matching_urls:
            with self.subTest(url=url):
                self.assertIsNone(re.fullmatch(regex, url))

        # Verify capture groups used by the Traefik replacement
        match = re.fullmatch(
            regex,
            "http://localhost/app123?x=1&y=2"
        )

        self.assertIsNotNone(match)
        self.assertEqual(match.group(1), "http://localhost/app123")
        self.assertEqual(match.group(2), "?x=1&y=2")

    @patch.dict("os.environ", {}, clear=True)
    def test_build_traefik_labels_no_dev_mode_no_path_prefix(self):
        """ Test that _build_traefik_labels does not add path prefixes when not in dev environment """
        app = OpenFactoryAppSchema(
            uuid="APP123",
            image="demo",
            routing={
                "expose": True,
                "port": 8000,
                "canonical_hostname": "app.example.com"
            }
        )

        labels = self.manager._build_traefik_labels(app)

        # external router must NOT exist
        self.assertNotIn(
            "traefik.http.routers.ofa-app123-external.rule",
            labels
        )

    @patch("openfactory.openfactory_manager.register_prometheus_target")
    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_with_metrics(
        self,
        mock_user_notify,
        mock_register_asset,
        mock_register_prometheus_target
    ):
        """ Metrics configuration should be passed to the deployed application. """

        app = OpenFactoryAppSchema(
            uuid="APP123",
            image="app_image",
            metrics={
                "port": 5000,
                "path": "/prometheus"
            }
        )

        self.manager.deploy_openfactory_application(app)

        deploy_call = self.manager.deployment_strategy.deploy.call_args
        kwargs = deploy_call.kwargs

        self.assertIn("PORT=5000", kwargs["env"])
        self.assertIn("METRICS_ENDPOINT=/prometheus", kwargs["env"])

        self.assertEqual(
            kwargs["labels"],
            {
                "prometheus.scrape": "true",
                "prometheus.job": "openfactory-application",
                "prometheus.path": "/prometheus",
                "prometheus.port": "5000",
            }
        )

    @patch("openfactory.openfactory_manager.register_prometheus_target")
    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_registers_prometheus_target(
        self,
        mock_user_notify,
        mock_register_asset,
        mock_register_prometheus_target
    ):
        """ Applications exposing metrics should be registered with the Metrics Registry """

        app = OpenFactoryAppSchema(
            uuid="APP123",
            image="app_image",
            metrics={
                "port": 4000,
                "path": "/metrics"
            }
        )

        self.manager.deploy_openfactory_application(app)

        mock_register_prometheus_target.assert_called_once_with(
            app,
            ksqlClient=self.manager.ksql,
            bootstrap_servers=self.manager.bootstrap_servers
        )

    @patch("openfactory.openfactory_manager.register_prometheus_target")
    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_without_metrics_does_not_register_prometheus_target(
        self,
        mock_user_notify,
        mock_register_asset,
        mock_register_prometheus_target
    ):
        """ Applications without metrics should not be registered with the Metrics Registry """

        app = OpenFactoryAppSchema(
            uuid="APP123",
            image="app_image"
        )

        self.manager.deploy_openfactory_application(app)

        mock_register_prometheus_target.assert_not_called()

    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_sets_port_from_routing(self, mock_user_notify, mock_register_asset):
        """ PORT should be injected when routing is enabled """

        app = OpenFactoryAppSchema(
            uuid="APP_PORT",
            image="app_image",
            environment=["FOO=bar"],
            routing={
                "expose": True,
                "port": 8123,
                "canonical_hostname": "app.example.com"
            }
        )

        self.manager.deploy_openfactory_application(app)

        deploy_call = self.manager.deployment_strategy.deploy.call_args
        env = deploy_call.kwargs["env"]

        self.assertIn("PORT=8123", env)

    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_port_conflict(self, mock_user_notify):
        """ User-defined PORT should cause deployment to fail when routing is enabled """

        app = OpenFactoryAppSchema(
            uuid="APP_PORT_CONFLICT",
            image="app_image",
            environment=["PORT=9999"],
            routing={
                "expose": True,
                "port": 8123
            }
        )

        self.manager.deploy_openfactory_application(app)

        # deployment should NOT happen
        self.manager.deployment_strategy.deploy.assert_not_called()

        # failure must be reported
        mock_user_notify.fail.assert_called_once()
        msg = mock_user_notify.fail.call_args[0][0]

        self.assertIn("PORT must not be defined", msg)

    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_sets_port_when_routing_not_exposed(self, mock_user_notify, mock_register_asset):
        """ PORT must be set from routing even if expose=False """

        app = OpenFactoryAppSchema(
            uuid="APP_PORT_NO_EXPOSE",
            image="app_image",
            environment=["FOO=bar"],
            routing={
                "expose": False,
                "port": 8123
            }
        )

        self.manager.deploy_openfactory_application(app)

        # ensure deployment happened
        self.manager.deployment_strategy.deploy.assert_called_once()

        deploy_call = self.manager.deployment_strategy.deploy.call_args
        env = deploy_call.kwargs["env"]

        self.assertIn("PORT=8123", env)
        self.assertIn("FOO=bar", env)

    @patch.dict("os.environ", {"OPENFACTORY_ENV": "dev"})
    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_sets_openfactory_root_path_in_dev(self, mock_user_notify, mock_register_asset):
        """ Test that deploy_openfactory_application sets OPENFACTORY_ROOT_PATH in dev environment """
        app = OpenFactoryAppSchema(
            uuid="APP123",
            image="app_image",
            routing={
                "expose": True,
                "port": 8000,
                "canonical_hostname": "app.example.com"
            }
        )

        self.manager.deploy_openfactory_application(app)

        deploy_call = self.manager.deployment_strategy.deploy.call_args
        env = deploy_call.kwargs["env"]

        self.assertIn("OPENFACTORY_ROOT_PATH=/app123", env)

    @patch.dict("os.environ", {}, clear=True)
    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_does_not_set_openfactory_root_path_outside_dev(self, mock_user_notify, mock_register_asset):
        """ Test that deploy_openfactory_application does not set OPENFACTORY_ROOT_PATH when not in dev environment """
        app = OpenFactoryAppSchema(
            uuid="APP123",
            image="app_image",
            routing={
                "expose": True,
                "port": 8000,
                "canonical_hostname": "app.example.com"
            }
        )

        self.manager.deploy_openfactory_application(app)

        deploy_call = self.manager.deployment_strategy.deploy.call_args
        env = deploy_call.kwargs["env"]

        self.assertFalse(
            any(e.startswith("OPENFACTORY_ROOT_PATH=") for e in env)
        )

    @patch("openfactory.openfactory_manager.config")
    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_success(self, mock_user_notify, mock_register_asset, mock_config):
        """ Test deploy_openfactory_application """

        # Setup config constants
        mock_config.KSQLDB_LOG_LEVEL = "INFO"
        mock_config.ASSET_ROUTER_URL = "mocker_asset_router_url"
        mock_config.OPENFACTORY_LOG_BACKEND = None
        mock_config.OPENFACTORY_TEXT_LOG_DIRECTORY = None

        # Application dict without explicit KSQLDB_LOG_LEVEL in environment
        app = OpenFactoryAppSchema(
            uuid="APP123",
            image="app_image",
            environment=["FOO=bar", "BAZ=qux"],
            uns={"some": "metadata"},
        )

        self.manager.deploy_openfactory_application(app)

        expected_env = [
            "APP_UUID=APP123",
            f"KAFKA_BROKER={self.manager.bootstrap_servers}",
            f"KSQLDB_URL={self.manager.ksql.ksqldb_url}",
            f"ASSET_ROUTER_URL={mock_config.ASSET_ROUTER_URL}",
            "DOCKER_SERVICE=app123",
            "FOO=bar",
            "BAZ=qux",
            "KSQLDB_LOG_LEVEL=INFO"
        ]

        # extract call
        deploy_call = self.manager.deployment_strategy.deploy.call_args
        kwargs = deploy_call.kwargs

        self.assertEqual(kwargs["image"], "app_image")
        self.assertEqual(kwargs["name"], "app123")
        self.assertEqual(kwargs["mode"], {"Replicated": {"Replicas": 1}})
        self.assertEqual(kwargs["env"], expected_env)
        self.assertIsNone(kwargs["resources"])
        self.assertIsNone(kwargs["constraints"])
        self.assertIsNone(kwargs["networks"])
        self.assertEqual(kwargs["mounts"], [])
        self.assertIn("open_files", kwargs)
        self.assertIsNone(kwargs["open_files"])

        # Prometheus scraping should be explicitly disabled when metrics are not configured
        self.assertIn("labels", kwargs)
        self.assertEqual(
            kwargs["labels"],
            {"prometheus.scrape": "false"}
        )

        # register_asset call check
        mock_register_asset.assert_called_once_with(
            "APP123",
            uns={"some": "metadata"},
            asset_type="OpenFactoryApp",
            ksqlClient=self.manager.ksql,
            bootstrap_servers=self.manager.bootstrap_servers,
            docker_service="app123"
        )

        # user_notify.success called
        mock_user_notify.success.assert_called_once_with("Application APP123 deployed successfully")

    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_passes_image_pull_policy(self, mock_user_notify, mock_register_asset):
        """ image_pull_policy should be passed to deployment strategy """

        app = OpenFactoryAppSchema(
            uuid="APP_PULL_POLICY",
            image="app_image",
            image_pull_policy="always"
        )

        self.manager.deploy_openfactory_application(app)

        deploy_call = self.manager.deployment_strategy.deploy.call_args
        kwargs = deploy_call.kwargs

        self.assertIn("image_pull_policy", kwargs)
        self.assertEqual(kwargs["image_pull_policy"], "always")

    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_passes_replicas(self, mock_user_notify, mock_register_asset):
        """ Configured replica count should be forwarded to the deployment strategy. """

        app = OpenFactoryAppSchema(
            uuid="APP_REPLICAS",
            image="app_image",
            deploy=Deploy(replicas=3)
        )

        self.manager.deploy_openfactory_application(app)

        deploy_call = self.manager.deployment_strategy.deploy.call_args
        kwargs = deploy_call.kwargs

        self.assertEqual(kwargs["mode"], {"Replicated": {"Replicas": 3}})

    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_runtime_user(self, mock_user_notify, mock_register_asset):
        """ runtime UID/GID should be passed to deployment strategy """
        app = OpenFactoryAppSchema(
            uuid="APP_RUNTIME_USER",
            image="app_image",
            runtime_uid=1234,
            runtime_gid=5678
        )

        self.manager.deploy_openfactory_application(app)

        deploy_call = self.manager.deployment_strategy.deploy.call_args
        kwargs = deploy_call.kwargs

        self.assertIn("user", kwargs)
        self.assertEqual(kwargs["user"], "1234:5678")

    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_no_runtime_user(self, mock_user_notify, mock_register_asset):
        """ user should be None when runtime UID/GID are omitted """
        app = OpenFactoryAppSchema(
            uuid="APP_NO_RUNTIME_USER",
            image="app_image"
        )

        self.manager.deploy_openfactory_application(app)

        deploy_call = self.manager.deployment_strategy.deploy.call_args
        kwargs = deploy_call.kwargs

        self.assertIn("user", kwargs)
        self.assertIsNone(kwargs["user"])

    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_includes_resources(self, mock_user_notify, mock_register_asset):
        """ Test that resources() result is passed to deploy when Deploy has limits and reservations. """
        res = Resources(
            limits=ResourcesDefinition(cpus=1.0, memory="1Gi"),
            reservations=ResourcesDefinition(cpus=0.5, memory="512Mi")
        )
        deploy_cfg = Deploy(resources=res)

        app = OpenFactoryAppSchema(
            uuid="APP_RESOURCES",
            image="app_image",
            deploy=deploy_cfg
        )

        self.manager.deploy_openfactory_application(app)

        deploy_call = self.manager.deployment_strategy.deploy.call_args
        passed_resources = deploy_call.kwargs["resources"]

        expected = {
            "Limits": {"NanoCPUs": 1000000000, "MemoryBytes": 1024**3},
            "Reservations": {"NanoCPUs": 500000000, "MemoryBytes": 512*1024**2}
        }

        self.assertEqual(passed_resources, expected)

    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_includes_constraints(self, mock_user_notify, mock_register_asset):
        """ Test that constraints() result is passed to deploy from Deploy.placement. """
        placement = Placement(constraints=["node.labels.zone==eu-west"])
        deploy_cfg = Deploy(resources=None, placement=placement)

        app = OpenFactoryAppSchema(
            uuid="APP_CONSTRAINTS",
            image="app_image",
            deploy=deploy_cfg
        )

        self.manager.deploy_openfactory_application(app)

        deploy_call = self.manager.deployment_strategy.deploy.call_args
        passed_constraints = deploy_call.kwargs["constraints"]

        # constraints() helper replaces '=' with ' == '
        expected = ["node.labels.zone == eu-west"]
        self.assertEqual(passed_constraints, expected)

    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_none_resources_constraints(self, mock_user_notify, mock_register_asset):
        """ Test deploy works when deploy.resources and deploy.placement are None. """
        deploy_cfg = Deploy(resources=None, placement=None)

        app = OpenFactoryAppSchema(
            uuid="APP_NONE",
            image="app_image",
            deploy=deploy_cfg
        )

        self.manager.deploy_openfactory_application(app)

        deploy_call = self.manager.deployment_strategy.deploy.call_args
        self.assertIsNone(deploy_call.kwargs["resources"])
        self.assertIsNone(deploy_call.kwargs["constraints"])

    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_passes_open_files_limit(self, mock_user_notify, mock_register_asset):
        """ open_files limit should be passed to deployment strategy """

        app = OpenFactoryAppSchema(
            uuid="APP_OPEN_FILES",
            image="app_image",
            deploy=Deploy(
                resources=Resources(
                    limits=ResourcesDefinition(
                        open_files=5000
                    )
                )
            )
        )

        self.manager.deploy_openfactory_application(app)

        deploy_call = self.manager.deployment_strategy.deploy.call_args
        kwargs = deploy_call.kwargs

        self.assertIn("open_files", kwargs)
        self.assertEqual(kwargs["open_files"], 5000)

    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_without_open_files_limit(self, mock_user_notify, mock_register_asset):
        """ open_files should be None when not configured """

        app = OpenFactoryAppSchema(
            uuid="APP_NO_OPEN_FILES",
            image="app_image"
        )

        self.manager.deploy_openfactory_application(app)

        deploy_call = self.manager.deployment_strategy.deploy.call_args
        kwargs = deploy_call.kwargs

        self.assertIn("open_files", kwargs)
        self.assertIsNone(kwargs["open_files"])

    @patch("openfactory.openfactory_manager.config")
    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_adds_logging_configuration(self, mock_user_notify, mock_register_asset, mock_config):
        """ Configured logging environment variables should be forwarded. """

        mock_config.KSQLDB_LOG_LEVEL = "INFO"
        mock_config.ASSET_ROUTER_URL = "mock_asset_router_url"
        mock_config.OPENFACTORY_LOG_BACKEND = "loki"
        mock_config.OPENFACTORY_TEXT_LOG_DIRECTORY = "/var/log/openfactory"

        app = OpenFactoryAppSchema(uuid="APP123", image="app_image")

        self.manager.deploy_openfactory_application(app)

        deploy_call = self.manager.deployment_strategy.deploy.call_args
        env = deploy_call.kwargs["env"]

        self.assertIn("OPENFACTORY_LOG_BACKEND=loki", env)
        self.assertIn("OPENFACTORY_TEXT_LOG_DIRECTORY=/var/log/openfactory", env)

    @patch("openfactory.openfactory_manager.config")
    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_does_not_inject_logging_configuration(self, mock_user_notify, mock_register_asset, mock_config):
        """Logging environment variables should not be injected when not configured."""

        mock_config.KSQLDB_LOG_LEVEL = "INFO"
        mock_config.ASSET_ROUTER_URL = "mock_asset_router_url"
        mock_config.OPENFACTORY_LOG_BACKEND = None
        mock_config.OPENFACTORY_TEXT_LOG_DIRECTORY = None

        app = OpenFactoryAppSchema(uuid="APP123", image="app_image")

        self.manager.deploy_openfactory_application(app)

        env = self.manager.deployment_strategy.deploy.call_args.kwargs["env"]

        self.assertFalse(any(var.startswith("OPENFACTORY_LOG_BACKEND=") for var in env))
        self.assertFalse(any(var.startswith("OPENFACTORY_TEXT_LOG_DIRECTORY=") for var in env))

    @patch("openfactory.openfactory_manager.user_notify")
    @patch("openfactory.openfactory_manager.register_asset")
    def test_deploy_openfactory_application_includes_storage_env(self, mock_register_asset, mock_user_notify):
        """ STORAGE environment variable should contain serialized storage backends """

        nfs_config = NFSBackendConfig(
            type="nfs",
            server="nfs.example.com",
            remote_path="/data/share",
            mount_point="/mnt/data",
            mount_options=["rw"]
        )

        app = OpenFactoryAppSchema(
            uuid="APP_WITH_STORAGE",
            image="app_image",
            environment=["FOO=bar"],
            uns=None,
            storage={"data": nfs_config}
        )

        with patch("openfactory.filelayer.nfs_backend.NFSBackend") as MockBackend:
            backend_instance = MockBackend.return_value
            backend_instance.get_mount_spec.return_value = {
                "source": "nfs.example.com:/data/share",
                "target": "/mnt/data",
                "type": "volume"
            }

            self.manager.deploy_openfactory_application(app)

        # Extract env passed to deploy()
        deploy_call = self.manager.deployment_strategy.deploy.call_args
        env_list = deploy_call.kwargs["env"]

        # STORAGE env variable exists
        storage_env = next(
            (e for e in env_list if e.startswith("STORAGE=")),
            None
        )

        self.assertIsNotNone(storage_env, "Expected STORAGE environment variable")

        # Serialized storage dict content
        self.assertIn('"data"', storage_env)
        self.assertIn('"type": "nfs"', storage_env)
        self.assertIn('"server": "nfs.example.com"', storage_env)
        self.assertIn('"/mnt/data"', storage_env)

        # Normal env vars still present
        self.assertIn("APP_UUID=APP_WITH_STORAGE", env_list)
        self.assertIn("FOO=bar", env_list)

        mock_user_notify.success.assert_called_once_with(
            "Application APP_WITH_STORAGE deployed successfully"
        )

    @patch("openfactory.openfactory_manager.register_asset")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_includes_traefik_labels(self, mock_user_notify, mock_register_asset):
        """ Test that Traefik labels are generated and passed to deploy when routing is enabled """

        app = OpenFactoryAppSchema(
            uuid="APP123",
            image="app_image",
            routing={
                "expose": True,
                "port": 8000,
                "hostname": "dashboard"
            }
        )

        # simulate enrichment step (normally done in get_apps_from_config_file)
        app.routing.build_hostnames(
            app_uuid=app.uuid,
            base_domain="example.com"
        )

        self.manager.deploy_openfactory_application(app)

        deploy_call = self.manager.deployment_strategy.deploy.call_args
        labels = deploy_call.kwargs["labels"]

        expected_name = "ofa-app123"

        self.assertEqual(labels["traefik.enable"], "true")
        self.assertEqual(
            labels[f"traefik.http.routers.{expected_name}.service"],
            expected_name
        )
        self.assertEqual(
            labels[f"traefik.http.routers.{expected_name}.entrypoints"],
            "web"
        )
        self.assertEqual(
            labels[f"traefik.http.services.{expected_name}.loadbalancer.server.port"],
            "8000"
        )

        # rule should include BOTH canonical and alias
        canonical = app.routing.canonical_hostname
        alias = app.routing.alias_hostname

        expected_rule = f"Host(`{canonical}`)"
        if alias:
            expected_rule += f" || Host(`{alias}`)"

        self.assertEqual(
            labels[f"traefik.http.routers.{expected_name}.rule"],
            expected_rule
        )

    @patch("openfactory.openfactory_manager.user_notify")
    @patch("openfactory.openfactory_manager.register_asset")
    def test_deploy_openfactory_application_with_networks(self, mock_register_asset, mock_user_notify):
        """ Test that deploy_openfactory_application passes networks correctly """

        app = OpenFactoryAppSchema(
            uuid="APP_NET",
            image="app_image",
            environment=["FOO=bar"],
            uns=None,
            networks=["net1", "net2"]
        )

        self.manager.deploy_openfactory_application(app)

        # Extract the call arguments for deploy
        deploy_call = self.manager.deployment_strategy.deploy.call_args
        deploy_kwargs = deploy_call.kwargs

        # Networks should be passed through
        self.assertIn("networks", deploy_kwargs)
        self.assertEqual(deploy_kwargs["networks"], ["net1", "net2"])

        # Env still contains mandatory variables
        env_vars = deploy_kwargs["env"]
        self.assertIn("APP_UUID=APP_NET", env_vars)
        self.assertIn("FOO=bar", env_vars)

        # Register_asset and success notify called
        mock_register_asset.assert_called_once_with(
            "APP_NET",
            uns=None,
            asset_type="OpenFactoryApp",
            ksqlClient=self.manager.ksql,
            bootstrap_servers=self.manager.bootstrap_servers,
            docker_service="app_net"
        )
        mock_user_notify.success.assert_called_once_with("Application APP_NET deployed successfully")

    @patch("openfactory.openfactory_manager.config")
    @patch("openfactory.openfactory_manager.user_notify")
    def test_deploy_openfactory_application_deploy_fails(self, mock_user_notify, mock_config):
        """ Test deploy_openfactory_application raises on Docker APIError """
        mock_config.KSQLDB_LOG_LEVEL = "INFO"
        mock_config.OPENFACTORY_NETWORK = "openfactory_net"

        # Simulate deployment_strategy.deploy raising docker.errors.APIError
        class DummyAPIError(docker.errors.APIError):
            pass

        self.manager.deployment_strategy.deploy.side_effect = DummyAPIError("deployment failed")

        app = OpenFactoryAppSchema(
            uuid="APP123",
            image="app_image",
            environment=None,
            uns=None,
            storage=None
        )

        self.manager.deploy_openfactory_application(app)

        # Check user_notify.fail called with correct message
        mock_user_notify.fail.assert_called_once()
        args, _ = mock_user_notify.fail.call_args
        self.assertIn("Application APP123 could not be deployed", args[0])

    @patch("os.path.exists", return_value=True)
    @patch("os.path.isdir", return_value=True)
    def test_local_backend_cannot_be_used_with_swarm(self, mock_isdir, mock_exists):
        """ LocalBackend should raise an error when deployed with SwarmDeploymentStrategy """

        # Create a mocked OpenFactoryApp with aLocalBackendConfig
        app = MagicMock()
        app.uuid = "APP1"
        app.environment = []
        app.storage = {
            "data": LocalBackendConfig(
                type="local",
                local_path="/tmp/host",
                mount_point="/mnt/data"
            )
        }

        # Assign a SwarmDeploymentStrategy instance to the manager
        self.manager.deployment_strategy = SwarmDeploymentStrategy()

        # Expect ValueError because LocalBackend is incompatible with Swarm
        with self.assertRaises(ValueError) as cm:
            self.manager.deploy_openfactory_application(app)

        self.assertIn("LocalBackend cannot be used with SwarmDeploymentStrategy", str(cm.exception))

    @patch("os.path.exists", return_value=True)
    @patch("os.path.isdir", return_value=True)
    def test_mixed_storage_backends_fail_with_swarm(self, mock_isdir, mock_exists):
        """ Deployment should fail if any configured storage backend is incompatible with SwarmDeploymentStrategy. """

        app = MagicMock()
        app.uuid = "APP1"
        app.environment = []
        app.storage = {
            "data": NFSBackendConfig(
                type="nfs",
                server="nfs.example.com",
                remote_path="/exports/data",
                mount_point="/data"
            ),
            "cache": LocalBackendConfig(
                type="local",
                local_path="/tmp/cache",
                mount_point="/cache"
            )
        }

        # Use Swarm deployment strategy
        self.manager.deployment_strategy = SwarmDeploymentStrategy()

        # Deployment must fail because LocalBackend is incompatible
        with self.assertRaises(ValueError) as cm:
            self.manager.deploy_openfactory_application(app)

        self.assertIn(
            "LocalBackend cannot be used with SwarmDeploymentStrategy",
            str(cm.exception)
        )

    @patch('openfactory.openfactory_manager.get_apps_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_deploy_apps_from_config_file(self, mock_uns_schema_class, mock_user_notify, mock_get_apps_from_config_file):
        """ Test deploy_apps_from_config_file """
        # Mock UNS schema
        mock_uns_instance = MagicMock()
        mock_uns_schema_class.return_value = mock_uns_instance

        # Mock the OpenFactoryManager instance
        manager = OpenFactoryManager(ksqlClient=MagicMock(), bootstrap_servers='mocked_bootstrap_servers')
        manager.applications_uuid = MagicMock(return_value=['existing-app-uuid'])
        manager.deploy_openfactory_application = MagicMock()

        mock_get_apps_from_config_file.return_value = {
            'App1': OpenFactoryAppSchema(uuid='new-app-uuid', image='app1-image', environment=None, uns=None),
            'App2': OpenFactoryAppSchema(uuid='existing-app-uuid', image='app2-image', environment=None, uns=None)
        }

        # Call the method to test
        manager.deploy_apps_from_config_file('dummy_config.yaml')

        # Assertions
        mock_get_apps_from_config_file.assert_called_once_with('dummy_config.yaml', mock_uns_instance)
        mock_user_notify.info.assert_any_call('App1:')
        mock_user_notify.info.assert_any_call('App2:')
        mock_user_notify.info.assert_any_call('Application existing-app-uuid exists already and was not deployed')
        manager.deploy_openfactory_application.assert_called_once_with(
            mock_get_apps_from_config_file.return_value['App1']
        )

    @patch('openfactory.openfactory_manager.get_apps_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_deploy_apps_from_config_file_uns_schema_value_error(
        self, mock_uns_schema_class, mock_user_notify, mock_get_apps_from_config_file
    ):
        """ Test that a ValueError during UNSSchema initialization triggers user_notify.fail and aborts """

        # Cause constructor to raise ValueError
        mock_uns_schema_class.side_effect = ValueError("schema invalid")

        manager = OpenFactoryManager(ksqlClient=MagicMock(), bootstrap_servers='mocked')
        manager.deploy_apps_from_config_file("dummy.yaml")

        # Expected: user_notify.fail called with the error
        assert mock_user_notify.fail.call_count == 1
        assert "schema invalid" in mock_user_notify.fail.call_args[0][0]

        # Ensure we aborted early: no calls to get_apps_from_config_file
        mock_get_apps_from_config_file.assert_not_called()

    @patch('openfactory.openfactory_manager.get_apps_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_deploy_apps_from_config_file_uns_schema_file_not_found(
        self, mock_uns_schema_class, mock_user_notify, mock_get_apps_from_config_file
    ):
        """ Test that a FileNotFoundError during UNSSchema initialization triggers user_notify.fail and aborts """

        # Cause constructor to raise FileNotFoundError
        mock_uns_schema_class.side_effect = FileNotFoundError()

        manager = OpenFactoryManager(ksqlClient=MagicMock(), bootstrap_servers='mocked')

        manager.deploy_apps_from_config_file("dummy.yaml")

        # Expected: user_notify.fail is called with correct message
        assert mock_user_notify.fail.call_count == 1
        msg = mock_user_notify.fail.call_args[0][0]
        assert "could not be found" in msg

        # Should *not* load apps
        mock_get_apps_from_config_file.assert_not_called()

    @patch('openfactory.openfactory_manager.get_devices_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_deploy_devices_connector_type_unknown(self, mock_uns_schema_class, mock_user_notify, mock_get_devices_from_config_file):
        """ Test deploy_apps_from_config_file with an unknown connector """

        # Mock UNS schema
        mock_uns_instance = MagicMock()
        mock_uns_schema_class.return_value = mock_uns_instance

        # Configure OpenFactoryManager instance
        self.manager.connectors = {
            "known_connector": MagicMock()
        }
        self.manager.devices_uuid = MagicMock(return_value=[])  # no devices deployed yet

        # Mock device with unknown connector type
        device_mock = MagicMock()
        device_mock.uuid = "dev001"
        device_mock.connector.type = "unknown_connector"

        mock_get_devices_from_config_file.return_value = {
            "Device1": device_mock
        }

        # Call the method under test
        self.manager.deploy_devices_from_config_file("dummy_devices.yaml")

        # Check that warning is raised for unknown connector type
        mock_user_notify.warning.assert_called_once_with(
            "Device dev001 has an unknown connector unknown_connector"
        )

        # Ensure that no deployment deploy is called
        self.manager.connectors["known_connector"].deploy.assert_not_called()
        mock_user_notify.success.assert_not_called()

    @patch('openfactory.openfactory_manager.register_device_connector')
    @patch('openfactory.openfactory_manager.build_connector')
    @patch('openfactory.openfactory_manager.config')
    @patch('openfactory.openfactory_manager.get_devices_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_deploy_devices_from_config_file_success(
        self,
        mock_uns_schema_class,
        mock_user_notify,
        mock_get_devices,
        mock_config,
        mock_build_connector,
        mock_register_device_connector
    ):
        """ Test deploy_devices_from_config_file """

        mock_config.OPENFACTORY_UNS_SCHEMA = "mocked_schema"
        mock_uns_instance = MagicMock()
        mock_uns_schema_class.return_value = mock_uns_instance

        # Mock devices
        devices_dict = {
            "Device1": create_mock_device(
                uuid="device-uuid-1",
                connector_type="mocked_connector",
                uns={"uns_id": "some/mocked/path"}),
            "Device2": create_mock_device(
                uuid="device-uuid-2",
                connector_type="mocked_connector",
                uns={"uns_id": "some/other/path"})
        }
        mock_get_devices.return_value = devices_dict

        # Mock build_connector to return a connector with a deploy method
        mock_connector_instance = MagicMock()
        mock_build_connector.return_value = mock_connector_instance

        self.manager.devices_uuid = MagicMock(return_value=[])

        # Call method under test
        self.manager.deploy_devices_from_config_file("mock_devices.yaml")

        # Check UNS schema created correctly
        mock_uns_schema_class.assert_called_once_with(schema_yaml_file="mocked_schema")
        mock_get_devices.assert_called_once_with("mock_devices.yaml", mock_uns_instance)

        # Check each device deployment
        for device_key, device_obj in devices_dict.items():
            mock_user_notify.info.assert_any_call(f"{device_key} - {device_obj.uuid}:")
            mock_connector_instance.deploy.assert_any_call(device_obj, "mock_devices.yaml")
            mock_register_device_connector.assert_any_call(device_obj, self.manager.ksql)
            mock_user_notify.success.assert_any_call(f"Device {device_obj.uuid} deployed successfully")

    @patch('openfactory.openfactory_manager.get_devices_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_deploy_devices_from_config_file_uns_schema_value_error(
        self, mock_uns_schema_class, mock_user_notify, mock_get_devices_from_config_file
    ):
        """ Test that a ValueError during UNSSchema initialization triggers user_notify.fail and aborts early. """

        # Cause constructor to throw ValueError
        mock_uns_schema_class.side_effect = ValueError("broken schema")

        manager = OpenFactoryManager(ksqlClient=MagicMock(), bootstrap_servers="mocked")
        manager.deploy_devices_from_config_file("dummy_devices.yaml")

        # user_notify.fail should be called exactly once, containing the error message
        assert mock_user_notify.fail.call_count == 1
        msg = mock_user_notify.fail.call_args[0][0]
        assert "broken schema" in msg

        # Should NOT attempt to load or deploy devices
        mock_get_devices_from_config_file.assert_not_called()

    @patch("openfactory.openfactory_manager.get_devices_from_config_file")
    @patch("openfactory.openfactory_manager.user_notify")
    @patch("openfactory.openfactory_manager.UNSSchema")
    def test_deploy_devices_from_config_file_uns_schema_ofa_exception(
        self,
        mock_uns_schema_class,
        mock_user_notify,
        mock_get_devices_from_config_file
    ):
        """ Test that an OFAException while loading the UNS schema aborts deployment. """
        mock_uns_schema_class.side_effect = OFAException("mocked error")
        manager = OpenFactoryManager(ksqlClient=MagicMock(), bootstrap_servers="mocked")
        manager.deploy_devices_from_config_file("dummy.yaml")

        mock_user_notify.fail.assert_called_once_with("OpenFactory configuration error: mocked error")
        mock_get_devices_from_config_file.assert_not_called()

    @patch('openfactory.openfactory_manager.get_devices_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_deploy_devices_from_config_file_uns_schema_file_not_found(
        self, mock_uns_schema_class, mock_user_notify, mock_get_devices_from_config_file
    ):
        """ Test that a FileNotFoundError during UNSSchema initialization triggers user_notify.fail and aborts early. """

        # Simulate missing schema file
        mock_uns_schema_class.side_effect = FileNotFoundError()

        manager = OpenFactoryManager(ksqlClient=MagicMock(), bootstrap_servers="mocked")
        manager.deploy_devices_from_config_file("dummy_devices.yaml")

        # Should call user_notify.fail once with the 'could not be found' message
        assert mock_user_notify.fail.call_count == 1
        msg = mock_user_notify.fail.call_args[0][0]
        assert "could not be found" in msg

        # No further processing should occur
        mock_get_devices_from_config_file.assert_not_called()

    @patch('openfactory.openfactory_manager.get_devices_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_deploy_devices_from_config_file_no_devices(self, mock_uns_schema_class, mock_user_notify, mock_get_devices):
        """ Test deploy_devices_from_config_file when no devices are found in the config file """
        # Mock dependencies
        mock_get_devices.return_value = None
        mock_uns_instance = MagicMock()
        mock_uns_schema_class.return_value = mock_uns_instance

        # Call the method
        self.manager.deploy_devices_from_config_file("mock_config.yaml")

        # Assertions
        mock_get_devices.assert_called_once_with("mock_config.yaml", mock_uns_instance)
        mock_user_notify.info.assert_not_called()

    @patch('openfactory.openfactory_manager.get_devices_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_deploy_devices_from_config_file_device_exists(self, mock_uns_schema_class, mock_user_notify, mock_get_devices):
        """ Test deploy_devices_from_config_file when device already exists """

        mock_uns_instance = MagicMock()
        mock_uns_schema_class.return_value = mock_uns_instance
        device_mock = create_mock_device(uuid="device-uuid-1")
        mock_get_devices.return_value = {"Device1": device_mock}
        self.manager.assets_uuid = MagicMock(return_value=["device-uuid-1"])

        # Call the method
        self.manager.deploy_devices_from_config_file("mock_config.yaml")

        # Assertions
        mock_get_devices.assert_called_once_with("mock_config.yaml", mock_uns_instance)
        mock_user_notify.info.assert_any_call("Device device-uuid-1 exists already and was not deployed")

    @patch('openfactory.openfactory_manager.register_device_connector')
    @patch('openfactory.openfactory_manager.build_connector')
    @patch('openfactory.openfactory_manager.config')
    @patch('openfactory.openfactory_manager.get_devices_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_deploy_devices_from_config_file_with_ofa_exception(
        self,
        mock_uns_schema_class,
        mock_user_notify,
        mock_get_devices,
        mock_config,
        mock_build_connector,
        mock_register_device_connector
    ):
        """ Test deploy_devices_from_config_file when connector.deploy raises OFAException """
        mock_config.OPENFACTORY_UNS_SCHEMA = "mocked_schema"
        mock_uns_instance = MagicMock()
        mock_uns_schema_class.return_value = mock_uns_instance

        # Create a device mock
        device = create_mock_device(uuid="device-uuid-err", connector_type="mocked_connector")
        mock_get_devices.return_value = {"DeviceErr": device}

        # Mock connector instance that raises OFAException
        mock_connector_instance = MagicMock()
        mock_connector_instance.deploy.side_effect = OFAException("Simulated deployment failure")
        mock_build_connector.return_value = mock_connector_instance

        self.manager.devices_uuid = MagicMock(return_value=[])

        # Run method
        self.manager.deploy_devices_from_config_file("mock_devices.yaml")

        # Ensure connector.deploy was attempted
        mock_connector_instance.deploy.assert_called_once_with(device, "mock_devices.yaml")

        # Ensure user_notify.fail was called with OFAException message
        mock_user_notify.fail.assert_called_once()
        fail_msg = mock_user_notify.fail.call_args[0][0]
        self.assertIn("Device device-uuid-err not deployed", fail_msg)
        self.assertIn("Simulated deployment failure", fail_msg)

        # Ensure no success message
        mock_user_notify.success.assert_not_called()
        mock_register_device_connector.assert_not_called()

    @patch('openfactory.openfactory_manager.get_apps_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_deploy_apps_from_config_file_no_apps(self, mock_uns_schema_class, mock_user_notify, mock_get_apps_from_config_file):
        """ Test deploy_apps_from_config_file when no apps are found in the config file """
        # Mock UNS schema
        mock_uns_instance = MagicMock()
        mock_uns_schema_class.return_value = mock_uns_instance

        # Mock the YAML configuration file loading to return None
        mock_get_apps_from_config_file.return_value = None

        # Call the method to test
        self.manager.deploy_apps_from_config_file('dummy_config.yaml')

        # Assertions
        mock_get_apps_from_config_file.assert_called_once_with('dummy_config.yaml', mock_uns_instance)
        mock_user_notify.info.assert_not_called()

    @patch("openfactory.openfactory_manager.get_apps_from_config_file")
    @patch("openfactory.openfactory_manager.user_notify")
    @patch("openfactory.openfactory_manager.UNSSchema")
    def test_deploy_apps_from_config_file_uns_schema_ofa_exception(
        self,
        mock_uns_schema_class,
        mock_user_notify,
        mock_get_apps_from_config_file
    ):
        """ Test that an OFAException while loading the UNS schema aborts deployment. """
        mock_uns_schema_class.side_effect = OFAException("mocked error")
        manager = OpenFactoryManager(ksqlClient=MagicMock(), bootstrap_servers="mocked")
        manager.deploy_apps_from_config_file("dummy.yaml")

        mock_user_notify.fail.assert_called_once_with("OpenFactory configuration error: mocked error")
        mock_get_apps_from_config_file.assert_not_called()

    @patch('openfactory.openfactory_manager.deregister_device_connector')
    @patch('openfactory.openfactory_manager.build_connector')
    @patch('openfactory.openfactory_manager.deregister_asset')
    @patch('openfactory.openfactory_manager.get_devices_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_shut_down_devices_from_config_file(
        self,
        mock_uns_schema_class, mock_user_notify,
        mock_get_devices_from_config_file,
        mock_deregister_asset,
        mock_build_connector,
        mock_deregister_device_connector
    ):
        """ Test shut_down_devices_from_config_file """

        # Mock UNSSchema
        mock_uns_instance = MagicMock()
        mock_uns_schema_class.return_value = mock_uns_instance

        # Mock devices returned by config file
        devices_dict = {
            "Device1": create_mock_device(uuid="device-uuid-1", connector_type="mocked_connector"),
            "Device2": create_mock_device(uuid="device-uuid-3", connector_type="mocked_connector")
        }
        mock_get_devices_from_config_file.return_value = devices_dict

        # Mock build_connector to return a connector with a tear_down method
        mock_connector_instance = MagicMock()
        mock_build_connector.return_value = mock_connector_instance

        # Mock devices already deployed in manager
        deployed_devices = ["device-uuid-1", "device-uuid-2"]
        self.manager.devices_uuid = MagicMock(return_value=deployed_devices)

        # Call method under test
        self.manager.shut_down_devices_from_config_file("dummy_config.yaml")

        # Config was loaded
        mock_get_devices_from_config_file.assert_called_once_with("dummy_config.yaml", uns_schema=mock_uns_instance)

        # Info messages
        mock_user_notify.info.assert_any_call("Device1:")
        mock_user_notify.info.assert_any_call("Device2:")
        mock_user_notify.info.assert_any_call("No device device-uuid-3 deployed in OpenFactory")

        # Connector teardown called for deployed device only
        mock_connector_instance.tear_down.assert_called_once_with("device-uuid-1")

        # Check deregister_device_connector
        expected_calls = [
            call("device-uuid-1",
                 bootstrap_servers=self.manager.bootstrap_servers),
        ]
        mock_deregister_device_connector.assert_has_calls(expected_calls, any_order=True)
        assert mock_deregister_device_connector.call_count == 1

        # Success message
        mock_user_notify.success.assert_any_call("Device device-uuid-1 shut down successfully")

    @patch('openfactory.openfactory_manager.get_devices_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_shut_down_devices_from_config_file_uns_schema_value_error(
        self, mock_uns_schema_class, mock_user_notify, mock_get_devices_from_config_file
    ):
        """ Test that a ValueError during UNSSchema initialization triggers user_notify.fail and aborts. """

        # Force UNSSchema constructor to fail
        mock_uns_schema_class.side_effect = ValueError("invalid schema")

        manager = OpenFactoryManager(ksqlClient=MagicMock(), bootstrap_servers="mocked")
        manager.shut_down_devices_from_config_file("dummy.yaml")

        # Check that failure notification was sent
        assert mock_user_notify.fail.call_count == 1
        msg = mock_user_notify.fail.call_args[0][0]
        assert "invalid schema" in msg

        # Ensure shutdown is aborted immediately
        mock_get_devices_from_config_file.assert_not_called()

    @patch('openfactory.openfactory_manager.get_devices_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_shut_down_devices_from_config_file_uns_schema_file_not_found(
        self, mock_uns_schema_class, mock_user_notify, mock_get_devices_from_config_file
    ):
        """ Test that a FileNotFoundError during UNSSchema initialization is reported and aborts shutdown. """

        # Simulate missing schema file
        mock_uns_schema_class.side_effect = FileNotFoundError()

        manager = OpenFactoryManager(ksqlClient=MagicMock(), bootstrap_servers="mocked")
        manager.shut_down_devices_from_config_file("dummy.yaml")

        # Check proper error notification
        assert mock_user_notify.fail.call_count == 1
        msg = mock_user_notify.fail.call_args[0][0]
        assert "could not be found" in msg

        # Should not attempt to load devices
        mock_get_devices_from_config_file.assert_not_called()

    @patch('openfactory.openfactory_manager.get_devices_from_config_file')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_shut_down_devices_from_config_file_no_devices(self, mock_uns_schema_class, mock_get_devices_from_config_file):
        """ Test shut_down_devices_from_config_file when no devices are found in the config file """
        # Mock UNSSchema
        mock_uns_instance = MagicMock()
        mock_uns_schema_class.return_value = mock_uns_instance

        # Configure the OpenFactoryManager instance
        self.manager.devices = MagicMock(return_value=[])
        self.manager.tear_down_device = MagicMock()

        # Mock the devices returned by the config file
        mock_get_devices_from_config_file.return_value = None

        # Call the method
        self.manager.shut_down_devices_from_config_file("dummy_config.yaml")

        # Assertions
        mock_get_devices_from_config_file.assert_called_once_with("dummy_config.yaml", uns_schema=mock_uns_instance)
        self.manager.tear_down_device.assert_not_called()

    @patch("openfactory.openfactory_manager.get_devices_from_config_file")
    @patch("openfactory.openfactory_manager.user_notify")
    @patch("openfactory.openfactory_manager.UNSSchema")
    def test_shut_down_devices_from_config_file_uns_schema_ofa_exception(
        self,
        mock_uns_schema_class,
        mock_user_notify,
        mock_get_devices_from_config_file
    ):
        """ Test that an OFAException while loading the UNS schema aborts shutdown. """
        mock_uns_schema_class.side_effect = OFAException("mocked error")
        manager = OpenFactoryManager(ksqlClient=MagicMock(), bootstrap_servers="mocked")
        manager.shut_down_devices_from_config_file("dummy.yaml")

        mock_user_notify.fail.assert_called_once_with("OpenFactory configuration error: mocked error")
        mock_get_devices_from_config_file.assert_not_called()

    @patch('openfactory.openfactory_manager.deregister_device_connector')
    @patch('openfactory.openfactory_manager.build_connector')
    @patch('openfactory.openfactory_manager.deregister_asset')
    @patch('openfactory.openfactory_manager.get_devices_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_shut_down_devices_from_config_file_connector_teardown_failure(
        self,
        mock_uns_schema_class,
        mock_user_notify,
        mock_get_devices_from_config_file,
        mock_deregister_asset,
        mock_build_connector,
        mock_deregister_device_connector
    ):
        """ Test shut_down_devices_from_config_file when connector.tear_down raises OFAException """

        # Mock device from config
        device = create_mock_device(uuid="device-fail-1", connector_type="mocked_connector")
        mock_get_devices_from_config_file.return_value = {"DeviceFail": device}

        # Mock connector with failing tear_down
        mock_connector_instance = MagicMock()
        mock_connector_instance.tear_down.side_effect = OFAException("Mocked teardown failure")
        mock_build_connector.return_value = mock_connector_instance

        # Mock deployed devices
        self.manager.devices_uuid = MagicMock(return_value=["device-fail-1"])

        # Run method
        self.manager.shut_down_devices_from_config_file("dummy_config.yaml")

        # Connector teardown attempted and failed
        mock_connector_instance.tear_down.assert_called_once_with("device-fail-1")

        # Failure notification was sent
        mock_user_notify.fail.assert_called_once()
        fail_msg = mock_user_notify.fail.call_args[0][0]
        assert "Device device-fail-1 could not be torn down" in fail_msg
        assert "Mocked teardown failure" in fail_msg

    @patch("openfactory.openfactory_manager.user_notify")
    @patch("openfactory.openfactory_manager.deregister_prometheus_target")
    @patch("openfactory.openfactory_manager.deregister_asset")
    def test_tear_down_application(self, mock_deregister_asset, mock_deregister_prometheus_target, mock_user_notify):
        """ Test tear_down_application """

        app = MagicMock()
        app.uuid = "APP123"
        app.replicas_uuid.return_value = ["APP123-1", "APP123-2"]

        self.manager.tear_down_application(app)

        self.manager.deployment_strategy.remove.assert_called_once_with(app)

        mock_deregister_asset.assert_has_calls([
            call(
                "APP123-1",
                ksqlClient=self.manager.ksql,
                bootstrap_servers=self.manager.bootstrap_servers
            ),
            call(
                "APP123-2",
                ksqlClient=self.manager.ksql,
                bootstrap_servers=self.manager.bootstrap_servers
            ),
        ])

        mock_deregister_prometheus_target.assert_has_calls([
            call(
                "APP123-1",
                ksqlClient=self.manager.ksql,
                bootstrap_servers=self.manager.bootstrap_servers
            ),
            call(
                "APP123-2",
                ksqlClient=self.manager.ksql,
                bootstrap_servers=self.manager.bootstrap_servers
            ),
        ])

        self.assertEqual(mock_deregister_asset.call_count, 2)
        self.assertEqual(mock_deregister_prometheus_target.call_count, 2)

        mock_user_notify.success.assert_called_once_with("OpenFactory application APP123 shut down successfully")

    @patch("openfactory.openfactory_manager.user_notify")
    @patch("openfactory.openfactory_manager.deregister_prometheus_target")
    @patch("openfactory.openfactory_manager.deregister_asset")
    def test_tear_down_application_service_not_found(
        self,
        mock_deregister_asset,
        mock_deregister_prometheus_target,
        mock_user_notify
    ):
        """ Test tear_down_application when the Docker service no longer exists """

        app = MagicMock()
        app.uuid = "APP123"
        app.replicas_uuid.return_value = ["APP123-1", "APP123-2"]

        self.manager.deployment_strategy.remove.side_effect = (
            docker.errors.NotFound("Service not found")
        )

        self.manager.tear_down_application(app)

        self.manager.deployment_strategy.remove.assert_called_once_with(app)

        mock_deregister_asset.assert_has_calls([
            call(
                "APP123-1",
                ksqlClient=self.manager.ksql,
                bootstrap_servers=self.manager.bootstrap_servers
            ),
            call(
                "APP123-2",
                ksqlClient=self.manager.ksql,
                bootstrap_servers=self.manager.bootstrap_servers
            ),
        ])

        mock_deregister_prometheus_target.assert_has_calls([
            call(
                "APP123-1",
                ksqlClient=self.manager.ksql,
                bootstrap_servers=self.manager.bootstrap_servers
            ),
            call(
                "APP123-2",
                ksqlClient=self.manager.ksql,
                bootstrap_servers=self.manager.bootstrap_servers
            ),
        ])

        self.assertEqual(mock_deregister_asset.call_count, 2)
        self.assertEqual(mock_deregister_prometheus_target.call_count, 2)

        mock_user_notify.success.assert_called_once_with("OpenFactory application APP123 shut down successfully")

    @patch('openfactory.openfactory_manager.get_apps_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_shut_down_apps_from_config_file_uns_schema_value_error(
        self, mock_uns_schema_class, mock_user_notify, mock_get_apps_from_config_file
    ):
        """ Test that a ValueError during UNSSchema initialization triggers user_notify.fail and aborts. """

        # Cause UNSSchema constructor to raise ValueError
        mock_uns_schema_class.side_effect = ValueError("bad schema")

        manager = OpenFactoryManager(ksqlClient=MagicMock(), bootstrap_servers="mocked")
        manager.shut_down_apps_from_config_file("dummy_apps.yaml")

        # Expect failure notification
        assert mock_user_notify.fail.call_count == 1
        message = mock_user_notify.fail.call_args[0][0]
        assert "bad schema" in message

        # Should stop immediately, no app loading
        mock_get_apps_from_config_file.assert_not_called()

    @patch('openfactory.openfactory_manager.get_apps_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_shut_down_apps_from_config_file_uns_schema_file_not_found(
        self, mock_uns_schema_class, mock_user_notify, mock_get_apps_from_config_file
    ):
        """ Test that a FileNotFoundError during UNSSchema initialization triggers user_notify.fail and aborts. """

        # Simulate missing schema file
        mock_uns_schema_class.side_effect = FileNotFoundError()

        manager = OpenFactoryManager(ksqlClient=MagicMock(), bootstrap_servers="mocked")

        manager.shut_down_apps_from_config_file("dummy_apps.yaml")

        # Expect the correct failure message
        assert mock_user_notify.fail.call_count == 1
        message = mock_user_notify.fail.call_args[0][0]
        assert "could not be found" in message

        # Should not continue to loading apps
        mock_get_apps_from_config_file.assert_not_called()

    @patch("openfactory.openfactory_manager.user_notify")
    @patch("openfactory.openfactory_manager.deregister_prometheus_target")
    @patch("openfactory.openfactory_manager.deregister_asset")
    def test_tear_down_application_docker_api_error(
        self,
        mock_deregister_asset,
        mock_deregister_prometheus_target,
        mock_user_notify
    ):
        """ Test tear_down_application handles Docker API errors """

        app = MagicMock()
        app.uuid = "APP123"
        app.replicas_uuid.return_value = ["APP123-1", "APP123-2"]

        # Setup deployment_strategy.remove to raise APIError
        self.manager.deployment_strategy.remove.side_effect = (
            docker.errors.APIError("Docker error")
        )

        # Call the method to test
        with self.assertRaises(OFAException):
            self.manager.tear_down_application(app)

        self.manager.deployment_strategy.remove.assert_called_once_with(app)

        # Ensure cleanup was not performed
        mock_deregister_asset.assert_not_called()
        mock_deregister_prometheus_target.assert_not_called()

        # No success message
        mock_user_notify.success.assert_not_called()

    @patch("openfactory.openfactory_manager.get_apps_from_config_file")
    @patch("openfactory.openfactory_manager.user_notify")
    @patch("openfactory.openfactory_manager.UNSSchema")
    def test_shut_down_apps_from_config_file_uns_schema_ofa_exception(
        self,
        mock_uns_schema_class,
        mock_user_notify,
        mock_get_apps_from_config_file,
    ):
        """ Test that an OFAException while loading the UNS schema aborts shutdown. """
        mock_uns_schema_class.side_effect = OFAException("mocked error")
        manager = OpenFactoryManager(ksqlClient=MagicMock(), bootstrap_servers="mocked")
        manager.shut_down_apps_from_config_file("dummy.yaml")

        mock_user_notify.fail.assert_called_once_with("OpenFactory configuration error: mocked error")
        mock_get_apps_from_config_file.assert_not_called()

    @patch('openfactory.openfactory_manager.get_apps_from_config_file')
    @patch('openfactory.openfactory_manager.user_notify')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_shut_down_apps_from_config_file(self, mock_uns_schema_class, mock_user_notify, mock_get_apps_from_config_file):
        """ Test shut_down_apps_from_config_file """
        # Mock UNS schema
        mock_uns_instance = MagicMock()
        mock_uns_schema_class.return_value = mock_uns_instance

        # Mock the OpenFactoryManager instance
        ksqlMock = MagicMock()
        ksqlMock.ksqldb_url = "mock_ksqldb_url"
        manager = OpenFactoryManager(ksqlClient=ksqlMock, bootstrap_servers='mokded_bootstrap_servers')
        manager.assets_uuid = MagicMock(return_value=['app-uuid-1', 'app-uuid-2'])
        manager.tear_down_application = MagicMock()

        # Mock the YAML config file content
        app1 = OpenFactoryAppSchema(uuid='app-uuid-1', image='app1-image', environment=None, uns=None)
        app2 = OpenFactoryAppSchema(uuid='app-uuid-3', image='app2-image', environment=None, uns=None)

        mock_get_apps_from_config_file.return_value = {
            'App1': app1,
            'App2': app2
        }

        # Call the method
        manager.shut_down_apps_from_config_file('dummy_config.yaml')

        # Assertions
        mock_get_apps_from_config_file.assert_called_once_with('dummy_config.yaml', mock_uns_instance)
        mock_user_notify.info.assert_any_call('App1:')
        mock_user_notify.info.assert_any_call('App2:')
        mock_user_notify.info.assert_any_call('No application app-uuid-3 deployed in OpenFactory')
        manager.tear_down_application.assert_called_once_with(app1)

    @patch('openfactory.openfactory_manager.get_apps_from_config_file')
    @patch('openfactory.openfactory_manager.UNSSchema')
    def test_shut_down_apps_from_config_file_no_apps(self, mock_uns_schema_class, mock_get_apps_from_config_file):
        """ Test shut_down_apps_from_config_file when no apps are found in the config file """
        # Mocke UNS schema
        mock_uns_instance = MagicMock()
        mock_uns_schema_class.return_value = mock_uns_instance

        # Mock the OpenFactoryManager instance
        ksqlMock = MagicMock()
        ksqlMock.ksqldb_url = "mock_ksqldb_url"
        manager = OpenFactoryManager(ksqlClient=ksqlMock, bootstrap_servers='mokded_bootstrap_servers')

        # Mock the YAML config file returning None
        mock_get_apps_from_config_file.return_value = None

        # Call the method
        manager.shut_down_apps_from_config_file('dummy_config.yaml')

        # Assertions
        mock_get_apps_from_config_file.assert_called_once_with('dummy_config.yaml', mock_uns_instance)
