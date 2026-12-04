import unittest
from unittest.mock import patch, MagicMock, AsyncMock
import asyncio
import warnings
from fastapi import FastAPI
from openfactory.apps import OpenFactoryFastAPIApp


class _TestApp(OpenFactoryFastAPIApp):
    async def async_main_loop(self):
        await asyncio.sleep(0.01)


class TestOpenFactoryFastAPIApp(unittest.TestCase):
    """
    Tests for class OpenFactoryFastAPIApp
    """

    def setUp(self):
        self.ksql_mock = MagicMock()

    def test_initialization_creates_fastapi(self):
        """" Test initialization creates FastAPI app """
        app = OpenFactoryFastAPIApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers='mock',
            asset_router_url='mock',
            test_mode=True
        )

        self.assertIsInstance(app.api, FastAPI)

    def test_initial_metrics_state(self):
        """ Metrics should not be configured during initialization. """

        app = OpenFactoryFastAPIApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers="mock",
            asset_router_url="mock",
            test_mode=True
        )

        self.assertIsNone(app._metrics_path)

    def test_configure_routes_called(self):
        """ Test initialization calls configure_routes """
        class App(OpenFactoryFastAPIApp):
            def configure_routes(self):
                self.called = True

        app = App(
            ksqlClient=self.ksql_mock,
            bootstrap_servers='mock',
            asset_router_url='mock',
            test_mode=True
        )

        self.assertTrue(hasattr(app, "called"))

    @patch.object(OpenFactoryFastAPIApp, "register_prometheus_metrics")
    def test_expose_metrics_registers_route(self, mock_register):
        """ Should register the default Prometheus metrics endpoint. """

        with patch.dict("os.environ", {}, clear=True):

            app = OpenFactoryFastAPIApp(
                ksqlClient=self.ksql_mock,
                bootstrap_servers="mock",
                asset_router_url="mock",
                test_mode=True
            )

            app.expose_metrics()

        paths = [route.path for route in app.api.routes]

        self.assertIn("/metrics", paths)
        self.assertEqual(app._metrics_path, "/metrics")

        mock_register.assert_called_once_with(
            metrics_port=4000,
            metrics_path="/metrics"
        )

    @patch.object(OpenFactoryFastAPIApp, "register_prometheus_metrics")
    def test_expose_metrics_is_idempotent(self, mock_register):
        """ Calling expose_metrics twice should have no effect. """

        app = OpenFactoryFastAPIApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers="mock",
            asset_router_url="mock",
            test_mode=True
        )

        app.expose_metrics()
        app.expose_metrics()

        paths = [
            route.path
            for route in app.api.routes
            if route.path == "/metrics"
        ]

        self.assertEqual(len(paths), 1)
        mock_register.assert_called_once()

    @patch.object(OpenFactoryFastAPIApp, "register_prometheus_metrics")
    def test_expose_metrics_rejects_existing_route(self, mock_register):
        """ Should reject exposing metrics on an existing route. """

        app = OpenFactoryFastAPIApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers="mock",
            asset_router_url="mock",
            test_mode=True
        )

        @app.api.get("/metrics")
        async def metrics():
            return {}

        with self.assertRaisesRegex(ValueError, "A route is already registered"):
            app.expose_metrics()

        mock_register.assert_not_called()

    @patch.object(OpenFactoryFastAPIApp, "register_prometheus_metrics")
    def test_expose_metrics_uses_environment_configuration(self, mock_register):
        """ Should use the metrics endpoint and port from environment variables. """

        with patch.dict(
            "os.environ",
            {
                "METRICS_ENDPOINT": "/prometheus",
                "PORT": "5000"
            }
        ):
            app = OpenFactoryFastAPIApp(
                ksqlClient=self.ksql_mock,
                bootstrap_servers="mock",
                asset_router_url="mock",
                test_mode=True
            )

            app.expose_metrics()

        paths = [route.path for route in app.api.routes]

        self.assertIn("/prometheus", paths)
        self.assertNotIn("/metrics", paths)
        self.assertEqual(app._metrics_path, "/prometheus")

        mock_register.assert_called_once_with(
            metrics_port=5000,
            metrics_path="/prometheus"
        )

    def test_initialization_without_deprecated_root_path(self):
        """ Should initialize without using the deprecated root_path parameter. """

        with patch.dict(
            "os.environ",
            {"OPENFACTORY_ROOT_PATH": "/demo-fastapi-app"}
        ):
            with patch(
                "openfactory.apps.ofa_fastapi_app.FastAPI",
                wraps=FastAPI
            ) as mock_fastapi:
                with warnings.catch_warnings():
                    warnings.filterwarnings(
                        "error",
                        message=r".*root_path.*deprecated.*"
                    )

                    OpenFactoryFastAPIApp(
                        ksqlClient=self.ksql_mock,
                        bootstrap_servers="mock",
                        asset_router_url="mock",
                        test_mode=True
                    )

                mock_fastapi.assert_called_once()
                self.assertNotIn(
                    "root_path",
                    mock_fastapi.call_args.kwargs
                )


class TestOpenFactoryFastAPIAppAsync(unittest.IsolatedAsyncioTestCase):
    """
    Tests for class OpenFactoryFastAPIApp
    """

    def setUp(self):
        self.ksql_mock = MagicMock()

    async def test_run_openfactory_calls_async_main_loop(self):
        """ Should call async_main_loop when user overrides it """

        class App(OpenFactoryFastAPIApp):
            async def async_main_loop(self):
                self.called = True

        app = App(
            ksqlClient=self.ksql_mock,
            bootstrap_servers='mock',
            asset_router_url='mock',
            test_mode=True
        )

        await app._run_openfactory()

        self.assertTrue(hasattr(app, "called"))

    async def test_run_openfactory_waits_when_no_async_main_loop(self):
        """ Should block when no async_main_loop defined """

        app = OpenFactoryFastAPIApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers='mock',
            asset_router_url='mock',
            test_mode=True
        )

        task = asyncio.create_task(app._run_openfactory())

        await asyncio.sleep(0.01)
        self.assertFalse(task.done())

        # cancel instead of relying on event
        task.cancel()

        with self.assertRaises(asyncio.CancelledError):
            await task

    async def test_run_openfactory_rejects_sync_main_loop(self):
        """ Should raise if main_loop is defined """

        class App(OpenFactoryFastAPIApp):
            def main_loop(self):
                pass

        app = App(
            ksqlClient=self.ksql_mock,
            bootstrap_servers='mock',
            asset_router_url='mock',
            test_mode=True
        )

        with self.assertRaises(RuntimeError):
            await app._run_openfactory()

    def test_run_invokes_async_run(self):
        """ Test run invokes async_run """
        app = OpenFactoryFastAPIApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers='mock',
            asset_router_url='mock',
            test_mode=True
        )

        app.async_run = AsyncMock()

        with patch("asyncio.run") as mock_run:
            app.run()

            mock_run.assert_called_once()
            # check that asyncio.run was called with the coroutine from async_run
            coro = mock_run.call_args[0][0]
            self.assertTrue(asyncio.iscoroutine(coro))

    async def test_async_run_invokes_run_fastapi(self):
        """ Test async_run invokes _run_fastapi """
        app = _TestApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers='mock',
            asset_router_url='mock',
            test_mode=True
        )

        app._run_fastapi = AsyncMock()

        await app.async_run()

        app._run_fastapi.assert_awaited_once()

    async def test_async_run_failure_triggers_shutdown(self):
        """ Verify async_run invokes shutdown when FastAPI task crashes. """
        app = _TestApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers='mock',
            asset_router_url='mock',
            test_mode=True
        )

        async def failing_fastapi():
            raise RuntimeError("boom")

        app._run_fastapi = failing_fastapi
        app.shutdown = MagicMock()

        await app.async_run()

        app.shutdown.assert_called_once()

    async def test_uvicorn_shutdown_flag(self):
        """ Test uvicorn shutdown flag """
        app = _TestApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers='mock',
            asset_router_url='mock',
            test_mode=True
        )

        class FakeServer:
            def __init__(self):
                self.should_exit = False

        app._uvicorn_server = FakeServer()
        app._run_fastapi = AsyncMock()

        await app.async_run()

        self.assertTrue(app._uvicorn_server.should_exit)

    async def test_default_async_main_loop_cancel(self):
        """ Ensure default async_main_loop is cancellable """
        app = OpenFactoryFastAPIApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers='mock',
            asset_router_url='mock',
            test_mode=True
        )

        task = asyncio.create_task(app.async_main_loop())

        await asyncio.sleep(0.01)
        task.cancel()

        with self.assertRaises(asyncio.CancelledError):
            await task

    @patch("openfactory.apps.ofa_fastapi_app.uvicorn.Server")
    @patch("openfactory.apps.ofa_fastapi_app.uvicorn.Config")
    async def test_run_fastapi_default_port(self, mock_config, mock_server):
        """ Should use default port 4000 if PORT not set """

        with patch.dict("os.environ", {}, clear=True):
            app = OpenFactoryFastAPIApp(
                ksqlClient=self.ksql_mock,
                bootstrap_servers='mock',
                asset_router_url='mock',
                test_mode=True
            )

            # avoid real serve loop
            mock_server.return_value.serve = AsyncMock()

            await app._run_fastapi()

            _, kwargs = mock_config.call_args
            self.assertEqual(kwargs["port"], 4000)

    @patch("openfactory.apps.ofa_fastapi_app.uvicorn.Server")
    @patch("openfactory.apps.ofa_fastapi_app.uvicorn.Config")
    async def test_run_fastapi_env_port(self, mock_config, mock_server):
        """ Should use PORT environment variable """

        with patch.dict("os.environ", {"PORT": "5555"}):
            app = OpenFactoryFastAPIApp(
                ksqlClient=self.ksql_mock,
                bootstrap_servers='mock',
                asset_router_url='mock',
                test_mode=True
            )

            mock_server.return_value.serve = AsyncMock()

            await app._run_fastapi()

            _, kwargs = mock_config.call_args
            self.assertEqual(kwargs["port"], 5555)

    @patch("openfactory.apps.ofa_fastapi_app.uvicorn.Server")
    @patch("openfactory.apps.ofa_fastapi_app.uvicorn.Config")
    async def test_run_fastapi_logs_http_requests_by_default(self, mock_config, mock_server):
        """ Should enable HTTP request logging by default. """

        app = OpenFactoryFastAPIApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers="mock",
            asset_router_url="mock",
            test_mode=True
        )

        mock_server.return_value.serve = AsyncMock()

        await app._run_fastapi()

        _, kwargs = mock_config.call_args
        self.assertTrue(kwargs["access_log"])

    @patch("openfactory.apps.ofa_fastapi_app.uvicorn.Server")
    @patch("openfactory.apps.ofa_fastapi_app.uvicorn.Config")
    async def test_run_fastapi_disables_http_request_logs(self, mock_config, mock_server):
        """ Should disable HTTP request logging when requested. """

        app = OpenFactoryFastAPIApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers="mock",
            asset_router_url="mock",
            log_http_requests=False,
            test_mode=True
        )

        mock_server.return_value.serve = AsyncMock()

        await app._run_fastapi()

        _, kwargs = mock_config.call_args
        self.assertFalse(kwargs["access_log"])
