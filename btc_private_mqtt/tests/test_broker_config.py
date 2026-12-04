import json
import os
import tempfile
import unittest
from pathlib import Path

from argon2 import PasswordHasher

from app.broker import (DEVICE_USER, PUBLISHER_USER, build_broker_config,
                        load_or_create_credentials, write_hashed_password_file)


class TestEmbeddedBrokerSettings(unittest.TestCase):
    def test_credentials_persist_with_private_permissions(self):
        with tempfile.TemporaryDirectory() as directory:
            p = Path(directory) / "credentials.json"
            first = load_or_create_credentials(p)
            self.assertGreaterEqual(len(first.publisher_password), 16)
            self.assertNotEqual(first.publisher_password, first.device_password)
            self.assertEqual(load_or_create_credentials(p), first)
            if os.name == "posix":
                self.assertEqual(p.stat().st_mode & 0o777, 0o600)

    def test_argon2_password_file(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            creds = load_or_create_credentials(root / "credentials.json")
            path = root / "auth.txt"
            write_hashed_password_file(path, creds)
            hashes = dict(line.split(":", 1) for line in path.read_text().strip().splitlines())
            self.assertTrue(PasswordHasher().verify(hashes[PUBLISHER_USER], creds.publisher_password))
            self.assertTrue(PasswordHasher().verify(hashes[DEVICE_USER], creds.device_password))
            self.assertNotIn(creds.publisher_password, path.read_text())
            if os.name == "posix":
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_explicit_acl_deny_anonymous_and_device_publishing(self):
        config = build_broker_config("127.0.0.1", 1883, "private/btc/1m/latest", Path("auth.txt"))
        plugin = config["plugins"]["amqtt.plugins.topic_checking.TopicAccessControlListPlugin"]
        self.assertNotIn("amqtt.plugins.authentication.AnonymousAuthPlugin", config["plugins"])
        self.assertEqual(set(plugin), {"acl", "publish_acl"})
        self.assertEqual(plugin["publish_acl"][DEVICE_USER], [])
        self.assertEqual(plugin["acl"][PUBLISHER_USER], [])
        self.assertEqual(plugin["publish_acl"][PUBLISHER_USER], ["private/btc/1m/latest"])
        self.assertEqual(plugin["acl"][DEVICE_USER], ["private/btc/1m/latest"])

    def test_invalid_settings_rejected(self):
        for args in [('', 1883, 'topic'), ('127.0.0.1', 0, 'topic'), ('127.0.0.1', 1883, '#')]:
            with self.subTest(args=args), self.assertRaises(ValueError):
                build_broker_config(*args, Path("x.txt"))


if __name__ == "__main__":
    unittest.main()
