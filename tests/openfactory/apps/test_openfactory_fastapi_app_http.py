import unittest
import os
from unittest.mock import patch, MagicMock
from fastapi import Request
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry, Counter, CONTENT_TYPE_LATEST
from openfactory.apps import OpenFactoryFastAPIApp


class _HTTPTestApp(OpenFactoryFastAPIApp):
    """
    Test OpenFactoryFastAPIApp class with some endpoints
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        # expose OFA app for router-style access if needed
        self.api.state.ofa_app = self

        @self.api.get("/")
        async def root():
            return {"status": "ok"}

        @self.api.post("/move")
        async def move(x: float, y: float):
            return {"x": x, "y": y}

        @self.api.get("/url")
        async def generate_url(request: Request):
            return {"url": str(request.url_for("move"))}


class _FastAPIAppHTTPTestBase(unittest.TestCase):
    """ Shared setup for FastAPI HTTP tests. """

    def setUp(self):
        self.ksql_mock = MagicMock()

        self.asset_producer_patcher = patch("openfactory.assets.asset_base.AssetProducer")
        self.asset_producer_patcher.start()
        self.addCleanup(self.asset_producer_patcher.stop)

        self.deregister_patcher = patch("openfactory.apps.ofaapp.deregister_asset")
        self.deregister_patcher.start()
        self.addCleanup(self.deregister_patcher.stop)

        self.register_metrics_patcher = patch.object(OpenFactoryFastAPIApp, "register_prometheus_metrics")
        self.mock_register_metrics = self.register_metrics_patcher.start()
        self.addCleanup(self.register_metrics_patcher.stop)

    def create_app(self):
        """ Create the FastAPI application and its HTTP test client. """
        self.app = _HTTPTestApp(
            ksqlClient=self.ksql_mock,
            bootstrap_servers="mock",
            asset_router_url="mock",
            test_mode=True
        )

        self.client = TestClient(self.app.api)


class TestOpenFactoryFastAPIAppHTTP(_FastAPIAppHTTPTestBase):
    """
    Test if FastAPI app in the OpenFactoryFastAPIApp indeed talks with the endpoints
    """

    def setUp(self):
        super().setUp()
        # Ensure regular HTTP tests run without a development path prefix.
        self.root_path_patcher = patch.dict("os.environ")
        self.root_path_patcher.start()
        self.addCleanup(self.root_path_patcher.stop)
        os.environ.pop("OPENFACTORY_ROOT_PATH", None)
        self.create_app()

    def test_get_root(self):
        response = self.client.get("/")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"status": "ok"})

    def test_post_move(self):
        response = self.client.post("/move", params={"x": 1.5, "y": 2.5})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"x": 1.5, "y": 2.5})

    def test_invalid_route(self):
        response = self.client.get("/unknown")
        self.assertEqual(response.status_code, 404)

    def test_get_metrics(self):
        """ Should expose Prometheus metrics at the default endpoint. """

        registry = CollectorRegistry()

        counter = Counter(
            "test_requests_total",
            "Number of test requests",
            registry=registry
        )
        counter.inc()

        self.app.expose_metrics(registry=registry)

        response = self.client.get("/metrics")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["content-type"], CONTENT_TYPE_LATEST)
        self.assertIn(b"test_requests_total 1.0", response.content)

    def test_get_metrics_custom_endpoint(self):
        """ Should expose metrics at the configured endpoint. """

        registry = CollectorRegistry()

        with patch.dict("os.environ", {"METRICS_ENDPOINT": "/custom-metrics"}):
            self.app.expose_metrics(registry=registry)

        response = self.client.get("/custom-metrics")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["content-type"], CONTENT_TYPE_LATEST)

        # Default endpoint should not exist.
        response = self.client.get("/metrics")
        self.assertEqual(response.status_code, 404)

    def test_metrics_not_exposed_by_default(self):
        """ Metrics endpoint should not exist unless explicitly enabled. """

        response = self.client.get("/metrics")

        self.assertEqual(response.status_code, 404)


class TestOpenFactoryFastAPIAppHTTPDevRouting(_FastAPIAppHTTPTestBase):
    """ Test FastAPI HTTP routing in OpenFactory development environments. """

    def setUp(self):
        super().setUp()
        # Simulate an OpenFactory development environment with path-based routing.
        self.root_path_patcher = patch.dict(
            "os.environ",
            {"OPENFACTORY_ROOT_PATH": "/demo-fastapi-app"}
        )
        self.root_path_patcher.start()
        self.addCleanup(self.root_path_patcher.stop)
        self.create_app()

    def test_trailing_slash_redirect_with_forwarded_prefix(self):
        """ Trailing-slash redirect should preserve the application prefix. """

        response = self.client.post(
            "/move/",
            headers={"X-Forwarded-Prefix": "/demo-fastapi-app"},
            follow_redirects=False
        )

        self.assertEqual(response.status_code, 307)
        self.assertEqual(
            response.headers["location"],
            "http://testserver/demo-fastapi-app/move"
        )

    def test_trailing_slash_redirect_without_forwarded_prefix(self):
        """ Hostname-based redirects should not include the application prefix. """

        response = self.client.post(
            "/move/",
            follow_redirects=False
        )

        self.assertEqual(response.status_code, 307)
        self.assertEqual(
            response.headers["location"],
            "http://testserver/move"
        )

    def test_trailing_slash_redirect_with_invalid_forwarded_prefix(self):
        """ An unexpected forwarded prefix should be ignored. """

        response = self.client.post(
            "/move/",
            headers={"X-Forwarded-Prefix": "/invalid-prefix"},
            follow_redirects=False
        )

        self.assertEqual(response.status_code, 307)
        self.assertEqual(
            response.headers["location"],
            "http://testserver/move"
        )

    def test_swagger_ui_with_forwarded_prefix(self):
        """ Swagger UI should use the application path prefix. """

        response = self.client.get(
            "/docs",
            headers={"X-Forwarded-Prefix": "/demo-fastapi-app"}
        )

        self.assertEqual(response.status_code, 200)
        self.assertIn(
            "url: '/demo-fastapi-app/openapi.json'",
            response.text
        )

    def test_swagger_ui_without_forwarded_prefix(self):
        """ Swagger UI should work with hostname-based routing. """

        response = self.client.get("/docs")

        self.assertEqual(response.status_code, 200)
        self.assertIn(
            "url: '/openapi.json'",
            response.text
        )

    def test_swagger_ui_with_invalid_forwarded_prefix(self):
        """ Swagger UI should ignore an unexpected forwarded prefix. """

        response = self.client.get(
            "/docs",
            headers={"X-Forwarded-Prefix": "/invalid-prefix"}
        )

        self.assertEqual(response.status_code, 200)
        self.assertIn(
            "url: '/openapi.json'",
            response.text
        )

    def test_openapi_with_forwarded_prefix(self):
        """ OpenAPI schema should include the application path prefix. """

        response = self.client.get(
            "/openapi.json",
            headers={"X-Forwarded-Prefix": "/demo-fastapi-app"}
        )

        self.assertEqual(response.status_code, 200)

        schema = response.json()

        self.assertEqual(
            schema["servers"],
            [{"url": "/demo-fastapi-app"}]
        )
        self.assertIn("/move", schema["paths"])

    def test_openapi_without_forwarded_prefix(self):
        """ OpenAPI schema should work with hostname-based routing. """

        response = self.client.get("/openapi.json")

        self.assertEqual(response.status_code, 200)

        schema = response.json()

        self.assertNotIn("servers", schema)
        self.assertIn("/move", schema["paths"])

    def test_openapi_with_invalid_forwarded_prefix(self):
        """ OpenAPI schema should ignore an unexpected forwarded prefix. """

        response = self.client.get(
            "/openapi.json",
            headers={"X-Forwarded-Prefix": "/invalid-prefix"}
        )

        self.assertEqual(response.status_code, 200)
        self.assertNotIn("servers", response.json())

    def test_openapi_alternating_routing_modes(self):
        """ OpenAPI schema should remain independent of previous requests. """

        for prefix in ("", "/demo-fastapi-app", "", "/demo-fastapi-app", ""):
            with self.subTest(prefix=prefix):
                headers = {"X-Forwarded-Prefix": prefix} if prefix else {}

                response = self.client.get(
                    "/openapi.json",
                    headers=headers
                )

                self.assertEqual(response.status_code, 200)

                schema = response.json()

                if prefix:
                    self.assertEqual(schema["servers"], [{"url": prefix}])
                else:
                    self.assertNotIn("servers", schema)

                self.assertIn("/move", schema["paths"])

    def test_url_generation_with_forwarded_prefix(self):
        """ Generated URLs should include the application path prefix. """

        response = self.client.get(
            "/url",
            headers={"X-Forwarded-Prefix": "/demo-fastapi-app"}
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json()["url"],
            "http://testserver/demo-fastapi-app/move"
        )

    def test_url_generation_without_forwarded_prefix(self):
        """ Hostname-based URLs should not include the application prefix. """

        response = self.client.get("/url")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json()["url"],
            "http://testserver/move"
        )

    def test_url_generation_with_invalid_forwarded_prefix(self):
        """ URL generation should ignore an unexpected forwarded prefix. """

        response = self.client.get(
            "/url",
            headers={"X-Forwarded-Prefix": "/invalid-prefix"}
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json()["url"],
            "http://testserver/move"
        )
