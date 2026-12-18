import unittest
from pydantic import ValidationError
from openfactory.schemas.devices import Device
from openfactory.schemas.connectors.types import MTConnectConnectorSchema


class TestDevice(unittest.TestCase):
    """
    Unit tests for class Device
    """

    def setUp(self):
        # Minimal valid MTConnectConnector with required 'type' and 'agent' (external agent)
        self.valid_connector_data = {
            "type": "mtconnect",
            "agent": {
                "ip": "10.0.0.1",
                "port": 5000
            }
        }
        self.valid_connector = MTConnectConnectorSchema(**self.valid_connector_data)

    def test_device_valid_minimal(self):
        """ Minimal Device with connector only. """
        device = Device(
            uuid="device-123",
            connector=self.valid_connector
        )
        self.assertEqual(device.uuid, "device-123")
        self.assertIsNone(device.uns)
        self.assertIsNotNone(device.connector.agent.deploy)
        self.assertEqual(device.connector.agent.deploy.replicas, 1)

    def test_device_valid_full(self):
        """ Full Device with connector and UNS metadata. """
        device = Device(
            uuid="device-123",
            connector=self.valid_connector,
            uns={"some": "metadata"}
        )
        self.assertEqual(device.uns, {"some": "metadata"})
        self.assertIsNotNone(device.connector.agent.deploy)
        self.assertEqual(device.connector.agent.deploy.replicas, 1)

    def test_obsolete_ksql_tables_forbidden(self):
        """ The obsolete field is rejected even with previously valid values. """
        for value in (["device", "agent"], [], None):
            with self.subTest(value=value):
                with self.assertRaises(ValidationError) as cm:
                    Device(
                        uuid="device-789",
                        connector=self.valid_connector,
                        ksql_tables=value
                    )
                errors = cm.exception.errors()
                self.assertEqual(len(errors), 1)
                self.assertEqual(errors[0]["loc"], ("ksql_tables",))
                self.assertEqual(errors[0]["type"], "extra_forbidden")

    def test_extra_fields_forbidden(self):
        """ Providing extra undefined fields should raise ValidationError. """
        with self.assertRaises(ValidationError) as cm:
            Device(
                uuid="device-123",
                connector=self.valid_connector,
                foo="bar"
            )
        self.assertIn("extra", str(cm.exception).lower())
        self.assertIn("permitted", str(cm.exception).lower())
