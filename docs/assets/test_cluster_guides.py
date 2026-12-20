"""Focused documentation contract checks; run with Python's unittest runner."""
from pathlib import Path
import unittest
import xml.etree.ElementTree as ET


DOCS = Path(__file__).resolve().parents[1]


class ClusterGuideContract(unittest.TestCase):
    def test_operator_contract_and_safety_guidance(self):
        guide = (DOCS / "guides/cluster-operations.md").read_text()
        for required in (
            "--cluster", "--node", "--haproxy", "--ssh-key", "--non-interactive",
            "RT_AUTO_BALANCE=1", "RT_INGRESS_CONFIG", "rt_nodes", "rt_http",
            "GET /v1/cluster/ingress", "PUT /v1/cluster/ingress",
            "GET /v1/cluster/performance", "GET /v1/services/{id}/performance",
            "applied_generation", "409", "400", "403", "503", "allowlist",
            "fencing", "rollback", "pressure redacted",
        ):
            with self.subTest(required=required):
                self.assertIn(required, guide)

    def test_diagrams_remain_accessible_without_motion(self):
        ns = {"s": "http://www.w3.org/2000/svg"}
        for name in ("cluster-flow.svg", "cluster-data.svg"):
            path = DOCS / "assets/images" / name
            root = ET.parse(path).getroot()
            with self.subTest(diagram=name):
                self.assertEqual(root.attrib.get("role"), "img")
                self.assertIsNotNone(root.find("s:title", ns))
                self.assertIsNotNone(root.find("s:desc", ns))
                source = path.read_text()
                self.assertIn("prefers-reduced-motion: reduce", source)
                self.assertIn("animation: none", source)
                self.assertNotIn("<script", source)


if __name__ == "__main__":
    unittest.main()
