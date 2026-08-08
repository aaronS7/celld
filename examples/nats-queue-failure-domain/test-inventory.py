#!/usr/bin/env python3
import copy
import importlib.util
import json
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("run_inventory", HERE / "run-inventory.py")
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


class InventoryTest(unittest.TestCase):
    def setUp(self):
        self.inventory = json.loads((HERE / "inventory.example.json").read_text())

    def test_example_is_structurally_valid(self):
        errors, warnings = RUNNER.validate_inventory(self.inventory)
        self.assertEqual(errors, [])
        self.assertEqual(warnings, ["inventory still contains example placeholders"])

    def test_failure_domains_must_be_unique(self):
        value = copy.deepcopy(self.inventory)
        value["nodes"][1]["failureDomain"] = value["nodes"][0]["failureDomain"]
        errors, _ = RUNNER.validate_inventory(value)
        self.assertIn("node failureDomain values must be unique", errors)

    def test_release_execution_rejects_placeholders(self):
        errors, _ = RUNNER.validate_inventory(self.inventory, executable=True)
        self.assertIn("inventory still contains example placeholders", errors)

    def test_nats_transport_requires_tls(self):
        value = copy.deepcopy(self.inventory)
        value["nodes"][0]["endpoints"]["natsClient"] = "nats://queue-a:4222"
        errors, _ = RUNNER.validate_inventory(value)
        self.assertTrue(any("natsClient must use tls://" in error for error in errors))


if __name__ == "__main__":
    unittest.main()
