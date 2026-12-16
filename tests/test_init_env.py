import base64
import os
from pathlib import Path
import stat
import tempfile
import unittest

from scripts.init_env import initialize

TEMPLATE = Path(__file__).resolve().parents[1] / ".env.example"


class EnvironmentTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / ".env.example").write_text(TEMPLATE.read_text(encoding="utf-8"), encoding="utf-8")

    def test_generated_credentials_and_cluster_id(self):
        self.assertTrue(initialize(self.root))
        target = self.root / ".env"
        values = dict(
            line.split("=", 1)
            for line in target.read_text(encoding="utf-8").splitlines()
            if line and not line.startswith("#")
        )
        self.assertNotIn("GENERATE_ME", values.values())
        self.assertEqual(len(base64.urlsafe_b64decode(values["KAFKA_CLUSTER_ID"] + "==")), 16)
        self.assertGreaterEqual(len(values["AWS_ACCESS_KEY_ID"]), 16)
        self.assertGreaterEqual(len(values["AWS_SECRET_ACCESS_KEY"]), 32)
        self.assertGreaterEqual(len(values["POSTGRES_PASSWORD"]), 32)
        self.assertNotEqual(values["POSTGRES_PASSWORD"], values["AWS_SECRET_ACCESS_KEY"])
        if os.name == "posix":
            self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o600)

    def test_existing_environment_not_replaced(self):
        self.assertTrue(initialize(self.root))
        original = (self.root / ".env").read_bytes()
        self.assertFalse(initialize(self.root))
        self.assertEqual((self.root / ".env").read_bytes(), original)

    def test_copied_example_rejected(self):
        (self.root / ".env").write_text(TEMPLATE.read_text(encoding="utf-8"), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "placeholders"):
            initialize(self.root)

    def test_phase_zero_env_is_extended_without_changing_secrets(self):
        target = self.root / ".env"
        original = "POSTGRES_PASSWORD=old-password\nKAFKA_CLUSTER_ID=old-cluster\n"
        target.write_text(original)
        self.assertFalse(initialize(self.root))
        updated = target.read_text()
        self.assertTrue(updated.startswith(original))
        self.assertIn("SUPERSET_SECRET_KEY=", updated)
        self.assertNotIn("GENERATE_ME", updated)

    def test_bad_template_rejected_without_creating_env(self):
        (self.root / ".env.example").write_text("POSTGRES_PASSWORD=GENERATE_ME\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "template entry"):
            initialize(self.root)
        self.assertFalse((self.root / ".env").exists())


if __name__ == "__main__":
    unittest.main()
