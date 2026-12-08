"""Authentication/transport boundaries for native Databricks ingestion."""

import unittest
from types import SimpleNamespace

from retail.databricks_bronze import kafka_options
from retail.validation import ContractError


class DatabricksBronzeTests(unittest.TestCase):
    def test_kafka_uses_managed_identity_without_connection_string_or_sasl_override(self):
        args = SimpleNamespace(
            kafka_bootstrap="test.servicebus.windows.net:9093",
            kafka_topic="pos-dev",
            service_credential="retail_eventhubs_dev",
        )
        options = kafka_options(args)
        self.assertEqual(options["databricks.serviceCredential"], "retail_eventhubs_dev")
        self.assertFalse(any("sasl" in name or "secret" in name for name in options))
        self.assertNotIn("kafka.security.protocol", options)

    def test_missing_managed_identity_is_rejected_before_connecting(self):
        args = SimpleNamespace(
            kafka_bootstrap="test:9093", kafka_topic="pos-dev", service_credential=""
        )
        with self.assertRaises(ContractError):
            kafka_options(args)
