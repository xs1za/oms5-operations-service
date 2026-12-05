import unittest
from pathlib import Path

import yaml

SPEC_PATH = Path(__file__).resolve().parents[1] / "api" / "openapi.yaml"
FAMILIES = {"performers", "scheduling", "clients", "timesheets", "operations"}


class OperationsOpenApiContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spec = yaml.safe_load(SPEC_PATH.read_text(encoding="utf-8"))
        cls.operations = {
            (method, path): operation
            for path, item in cls.spec["paths"].items()
            for method, operation in item.items()
        }

    def test_document_is_openapi_31_yaml(self):
        self.assertEqual(self.spec["openapi"], "3.1.0")
        self.assertNotIn("servers", self.spec)
        self.assertEqual(self.spec["x-oms-service"], "OMS5")

    def test_public_families_are_present(self):
        paths = set(self.spec["paths"])
        expected = {
            "/v1/performers/sync",
            "/v1/performers/by-person/{personId}",
            "/v1/performers/{performerId}",
            "/v1/shifts",
            "/v1/shifts/{shiftId}/transition",
            "/v1/shifts/{shiftId}/history",
            "/v1/shifts/{shiftId}/offer-campaigns",
            "/v1/shift-offers/{token}",
            "/v1/shift-offers/{token}/viewed",
            "/v1/shift-offers/{token}/accept",
            "/v1/shift-offers/{token}/decline",
            "/v1/clients",
            "/v1/timesheets",
        }
        self.assertTrue(expected.issubset(paths))
        self.assertEqual(
            paths - expected,
            {"/v1/operations/summary"},
        )

    def test_internal_and_external_paths_are_excluded(self):
        for path in self.spec["paths"]:
            self.assertNotIn("/internal/", path)
            self.assertNotIn("/external/", path)
            self.assertNotIn("/public/", path)
        serialized = SPEC_PATH.read_text(encoding="utf-8")
        self.assertNotIn("internal/shifts", serialized)
        self.assertNotIn("assignment-stats", serialized)

    def test_operation_metadata_matches_registry(self):
        operation_ids = set()
        for (method, path), operation in self.operations.items():
            self.assertEqual(operation["x-oms-owner"], "OMS5", path)
            self.assertIn(operation["x-oms-api-family"], FAMILIES, path)
            self.assertIn(operation["x-oms-plane"], {"public", "ops"}, path)
            operation_id = operation["operationId"]
            self.assertTrue(operation_id.startswith("oms5"), operation_id)
            self.assertNotIn(operation_id, operation_ids, operation_id)
            operation_ids.add(operation_id)

    def test_operations_summary_is_ops_with_bearer(self):
        operation = self.operations[("get", "/v1/operations/summary")]
        self.assertEqual(operation["x-oms-plane"], "ops")
        self.assertEqual(operation["x-oms-api-family"], "operations")
        self.assertEqual(operation["security"], [{"bearerAuth": []}])

    def test_shift_offers_use_capability_token_without_bearer(self):
        for (method, path), operation in self.operations.items():
            if not path.startswith("/v1/shift-offers/"):
                continue
            self.assertEqual(operation["security"], [], path)
            self.assertEqual(operation["x-auth-mode"], "capability_token", path)
            parameters = operation.get("parameters", [])
            token = next((item for item in parameters if item["name"] == "token"), None)
            self.assertIsNotNone(token, path)
            self.assertEqual(token["in"], "path")
            self.assertTrue(token["required"])

    def test_operator_operations_declare_roles(self):
        for (method, path), operation in self.operations.items():
            if operation.get("x-auth-mode") != "operator_jwt":
                continue
            self.assertIn("bearerAuth", operation["security"][0], path)
            self.assertTrue(operation.get("x-required-roles"), path)

    def test_refs_are_local_and_resolvable(self):
        refs = []

        def walk(node):
            if isinstance(node, dict):
                for key, value in node.items():
                    if key == "$ref" and isinstance(value, str):
                        refs.append(value)
                    else:
                        walk(value)
            elif isinstance(node, list):
                for item in node:
                    walk(item)

        walk(self.spec)
        self.assertTrue(refs)
        for ref in refs:
            self.assertTrue(ref.startswith("#/components/"), ref)
            node = self.spec
            for part in ref[2:].split("/"):
                node = node[part]
            self.assertIsInstance(node, dict, ref)

    def test_service_token_routes_remain_service_only(self):
        for (method, path), operation in self.operations.items():
            if not path.startswith("/v1/performers/"):
                continue
            self.assertEqual(operation["x-auth-mode"], "service_only", path)
            self.assertEqual(operation["security"], [{"serviceTokenAuth": []}])


if __name__ == "__main__":
    unittest.main()
