import unittest
from unittest.mock import patch, Mock
import requests
from openfactory.assets.utils import get_nats_cluster_url
from openfactory.exceptions import OFANATSDiscoveryException


class TestGetNATSClusterURL(unittest.TestCase):
    """
    Unit tests for get_nats_cluster_url function.
    """

    def setUp(self):
        self.asset_uuid = "sensor-123"
        self.router_url = "http://mock-router"

    @patch("openfactory.assets.utils.get_nats_cluster.requests.get")
    def test_returns_nats_url_when_valid_response(self, mock_get):
        """ Test successful NATS cluster discovery. """
        mock_response = Mock()
        mock_response.raise_for_status.return_value = None
        mock_response.json.return_value = {
            "nats_url": "nats://localhost:4222"
        }
        mock_get.return_value = mock_response

        result = get_nats_cluster_url(
            self.asset_uuid, self.router_url
        )

        mock_get.assert_called_once_with(
            f"{self.router_url}/asset/{self.asset_uuid}",
            timeout=5,
        )
        self.assertEqual(result, "nats://localhost:4222")

    @patch("openfactory.assets.utils.get_nats_cluster.requests.get")
    def test_router_url_with_trailing_slash(self, mock_get):
        """ Test normalization of the Asset Router URL. """
        mock_response = Mock()
        mock_response.json.return_value = {
            "nats_url": "nats://localhost:4222"
        }
        mock_get.return_value = mock_response

        get_nats_cluster_url(
            self.asset_uuid, self.router_url + "/"
        )

        mock_get.assert_called_once_with(
            f"{self.router_url}/asset/{self.asset_uuid}",
            timeout=5,
        )

    @patch("openfactory.assets.utils.get_nats_cluster.requests.get")
    def test_connection_failure(self, mock_get):
        """ Test actionable diagnostics for connection failures. """
        error = requests.exceptions.ConnectionError(
            "Connection refused"
        )
        mock_get.side_effect = error

        with self.assertRaises(OFANATSDiscoveryException) as ctx:
            get_nats_cluster_url(self.asset_uuid, self.router_url)

        message = str(ctx.exception)
        self.assertIn("Failed to discover NATS cluster", message)
        self.assertIn(self.asset_uuid, message)
        self.assertIn(self.router_url, message)
        self.assertIn("Could not connect to Asset Router", message)
        self.assertIn("ASSET_ROUTER_URL", message)
        self.assertIs(ctx.exception.__cause__, error)

    @patch("openfactory.assets.utils.get_nats_cluster.requests.get")
    def test_request_timeout(self, mock_get):
        """ Test actionable diagnostics for request timeouts. """
        error = requests.exceptions.Timeout("Request timed out")
        mock_get.side_effect = error

        with self.assertRaises(OFANATSDiscoveryException) as ctx:
            get_nats_cluster_url(self.asset_uuid, self.router_url)

        self.assertIn("Request timed out", str(ctx.exception))
        self.assertIs(ctx.exception.__cause__, error)

    @patch("openfactory.assets.utils.get_nats_cluster.requests.get")
    def test_http_errors(self, mock_get):
        """ Test diagnostics for HTTP client and server errors. """
        for status, reason in [
            (404, "Not Found"),
            (500, "Internal Server Error"),
            (503, "Service Unavailable"),
        ]:
            with self.subTest(status=status):
                response = requests.Response()
                response.status_code = status
                response.reason = reason
                response.url = (
                    f"{self.router_url}/asset/{self.asset_uuid}"
                )
                response._content = b"Asset Router error details"
                mock_get.return_value = response

                with self.assertRaises(
                    OFANATSDiscoveryException
                ) as ctx:
                    get_nats_cluster_url(
                        self.asset_uuid, self.router_url
                    )

                message = str(ctx.exception)
                self.assertIn(f"HTTP {status} {reason}", message)
                self.assertIn("Asset Router error details", message)
                self.assertIn("Check Asset Router service logs", message)
                self.assertIn(self.asset_uuid, message)
                self.assertIn(self.router_url, message)
                self.assertIsInstance(
                    ctx.exception.__cause__,
                    requests.exceptions.HTTPError,
                )

    @patch("openfactory.assets.utils.get_nats_cluster.requests.get")
    def test_generic_request_error(self, mock_get):
        """ Test handling of other HTTP request failures. """
        error = requests.exceptions.RequestException(
            "Unexpected request failure"
        )
        mock_get.side_effect = error

        with self.assertRaises(OFANATSDiscoveryException) as ctx:
            get_nats_cluster_url(self.asset_uuid, self.router_url)

        self.assertIn("HTTP request failed", str(ctx.exception))
        self.assertIs(ctx.exception.__cause__, error)

    @patch("openfactory.assets.utils.get_nats_cluster.requests.get")
    def test_invalid_json(self, mock_get):
        """ Test handling of invalid JSON responses. """
        error = ValueError("Invalid JSON")
        mock_response = Mock()
        mock_response.json.side_effect = error
        mock_get.return_value = mock_response

        with self.assertRaises(OFANATSDiscoveryException) as ctx:
            get_nats_cluster_url(self.asset_uuid, self.router_url)

        self.assertIn("invalid JSON", str(ctx.exception))
        self.assertIs(ctx.exception.__cause__, error)

    @patch("openfactory.assets.utils.get_nats_cluster.requests.get")
    def test_invalid_response_structure(self, mock_get):
        """ Test responses that are not JSON objects. """
        mock_response = Mock()
        mock_get.return_value = mock_response

        for data in [None, [], "invalid", 123]:
            with self.subTest(data=data):
                mock_response.json.return_value = data

                with self.assertRaises(
                    OFANATSDiscoveryException
                ) as ctx:
                    get_nats_cluster_url(
                        self.asset_uuid, self.router_url
                    )

                self.assertIn(
                    "Expected a JSON object",
                    str(ctx.exception),
                )

    @patch("openfactory.assets.utils.get_nats_cluster.requests.get")
    def test_missing_or_invalid_nats_url(self, mock_get):
        """ Test missing, empty or invalid NATS URL values. """
        mock_response = Mock()
        mock_get.return_value = mock_response

        for data in [
            {},
            {"nats_url": None},
            {"nats_url": ""},
            {"nats_url": "   "},
            {"nats_url": 123},
            {"nats_url": []},
            {"nats_url": {}},
        ]:
            with self.subTest(data=data):
                mock_response.json.return_value = data

                with self.assertRaises(
                    OFANATSDiscoveryException
                ) as ctx:
                    get_nats_cluster_url(
                        self.asset_uuid, self.router_url
                    )

                self.assertIn(
                    "Missing or invalid 'nats_url'",
                    str(ctx.exception),
                )

    @patch("openfactory.assets.utils.get_nats_cluster.requests.get")
    def test_http_response_body_is_truncated(self, mock_get):
        """ Test that large HTTP response bodies are truncated. """
        response = requests.Response()
        response.status_code = 500
        response.reason = "Internal Server Error"
        response.url = f"{self.router_url}/asset/{self.asset_uuid}"
        response._content = b"x" * 500 + b"TRUNCATED_CONTENT"
        mock_get.return_value = response

        with self.assertRaises(OFANATSDiscoveryException) as ctx:
            get_nats_cluster_url(self.asset_uuid, self.router_url)

        self.assertIn("x" * 500, str(ctx.exception))
        self.assertNotIn("TRUNCATED_CONTENT", str(ctx.exception))
