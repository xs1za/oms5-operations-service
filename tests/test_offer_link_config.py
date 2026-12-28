import unittest
from pathlib import Path
from urllib.parse import urlsplit

import yaml


ROOT = Path(__file__).resolve().parents[1]
K8S_DIR = ROOT / "k8s"

EXPECTED_BASE_URLS = {
    "kind": "https://pwa.oms.test/shift-offers#",
    "staging": "https://pwa.stg.oms.it-spectr.com/shift-offers#",
    "production": "https://pwa.oms.it-spectr.com/shift-offers#",
}
CONFIGMAP_PATHS = {
    "kind": K8S_DIR / "configmap.yaml",
    "staging": K8S_DIR / "overlays" / "staging" / "configmap.yaml",
    "production": K8S_DIR / "overlays" / "production" / "configmap.yaml",
}


def load_yaml(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def configmap(path: Path) -> dict:
    resource = load_yaml(path)
    assert resource["apiVersion"] == "v1"
    assert resource["kind"] == "ConfigMap"
    assert resource["metadata"] == {"name": "oms5-config", "namespace": "oms"}
    return resource


class OfferLinkConfigTest(unittest.TestCase):
    def test_environment_configmaps_set_expected_pwa_offer_base_urls(self):
        for environment, path in CONFIGMAP_PATHS.items():
            with self.subTest(environment=environment):
                self.assertEqual(configmap(path)["data"]["OFFER_LINK_BASE_URL"], EXPECTED_BASE_URLS[environment])

    def test_overlays_change_only_offer_link_base_url(self):
        base_data = configmap(CONFIGMAP_PATHS["kind"])["data"]
        for environment in ("staging", "production"):
            with self.subTest(environment=environment):
                overlay_data = configmap(CONFIGMAP_PATHS[environment])["data"]
                self.assertEqual(set(overlay_data), set(base_data))
                differences = {
                    key: (base_data[key], overlay_data[key])
                    for key in base_data
                    if overlay_data[key] != base_data[key]
                }
                self.assertEqual(
                    differences,
                    {
                        "OFFER_LINK_BASE_URL": (
                            EXPECTED_BASE_URLS["kind"],
                            EXPECTED_BASE_URLS[environment],
                        )
                    },
                )

    def test_configured_bases_build_fragment_capability_urls(self):
        token = "test-capability-token"
        for environment, base_url in EXPECTED_BASE_URLS.items():
            with self.subTest(environment=environment):
                self.assertEqual(base_url.count("#"), 1)
                self.assertTrue(base_url.endswith("/shift-offers#"))
                self.assertNotIn("/shift-offers#/", base_url)

                # OMS5 keeps the original builder: base.rstrip("/") + "/v1/shift-offers/{token}".
                generated = f"{base_url.rstrip('/')}/v1/shift-offers/{token}"
                parts = urlsplit(generated)
                self.assertEqual(parts.scheme, "https")
                self.assertEqual(parts.hostname, urlsplit(base_url).hostname)
                self.assertEqual(parts.path, "/shift-offers")
                self.assertEqual(parts.query, "")
                self.assertEqual(parts.fragment, f"/v1/shift-offers/{token}")
                self.assertEqual(generated.count("#"), 1)


if __name__ == "__main__":
    unittest.main()
