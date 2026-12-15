"""Fast safety checks; no Docker, Kubernetes or provider credentials required."""
import os
from pathlib import Path
import socket
import socketserver
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from real_s3_acceptance import Commands, OutageProxy, credentials, local_docker_host, prefix_for, redact, snapshot, test_environment


def configuration():
    return {
        "PRIMARY_S3_ENDPOINT": "https://primary.example.test",
        "PRIMARY_S3_REGION": "nbg1",
        "PRIMARY_S3_BUCKET": "private-primary",
        "PRIMARY_S3_KEY": "example-access",
        "PRIMARY_S3_SECRET": "example-secret",
        "FALLBACK_S3_ENDPOINT": "http://localhost:7070",
        "FALLBACK_S3_REGION": "us-east-1",
        "FALLBACK_S3_BUCKET": "private-fallback",
        "FALLBACK_S3_KEY": "example-fallback-access",
        "FALLBACK_S3_SECRET": "example-fallback-secret",
    }


class SafetyTests(unittest.TestCase):
    def test_rejects_effective_remote_docker_despite_conflicting_local_host(self):
        with self.assertRaises(ValueError):
            local_docker_host({"DOCKER_CONTEXT": "remote", "DOCKER_HOST": "unix:///local.sock"}, "ssh://remote")
        with self.assertRaises(ValueError):
            local_docker_host({"DOCKER_HOST": "tcp://remote:2375"}, "unix:///local.sock")
        self.assertEqual(local_docker_host({}, "unix:///local.sock"), "unix:///local.sock")
        self.assertEqual(local_docker_host({"DOCKER_CONTEXT": "local", "DOCKER_HOST": "ssh://remote"},
                                         "unix:///local.sock"), "unix:///local.sock")

    def test_requires_both_complete_connections(self):
        with self.assertRaises(ValueError):
            credentials({})

    def test_accepts_https_and_loopback_http_fallback(self):
        self.assertEqual(credentials(configuration()), configuration())

    def test_rejects_unsafe_targets_before_any_remote_requests(self):
        for endpoint in (
            "http://primary.example.test", "https://user:secret@primary.example.test",
            "https://@primary.example.test",
            "https://primary.example.test/bucket", "https://primary.example.test?token=secret",
            "https://primary.example.test#fragment", "https://localhost:7070",
        ):
            with self.subTest(endpoint=endpoint), self.assertRaises(ValueError):
                credentials({**configuration(), "PRIMARY_S3_ENDPOINT": endpoint})
        with self.assertRaises(ValueError):
            credentials({**configuration(), "FALLBACK_S3_ENDPOINT": "http://remote.example.test"})

    def test_rejects_same_authority_even_with_different_buckets(self):
        with self.assertRaises(ValueError):
            credentials({**configuration(), "FALLBACK_S3_ENDPOINT": "https://primary.example.test"})

    def test_credentials_file_is_data_not_shell_code(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "credentials"
            path.write_text("export PRIMARY_S3_SECRET='literal $(not-executed)' # comment\n")
            path.chmod(0o600)
            self.assertEqual(credentials(configuration(), path)["PRIMARY_S3_SECRET"],
                             "literal $(not-executed)")
            path.write_text("UNRELATED_DATABASE_URL=unsafe\n")
            with self.assertRaises(ValueError):
                credentials(configuration(), path)
            path.write_text("PRIMARY_S3_SECRET=secret; echo bad\n")
            with self.assertRaises(ValueError):
                credentials(configuration(), path)

    def test_rejects_group_readable_credentials(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "credentials"
            path.write_text("PRIMARY_S3_SECRET=value\n")
            path.chmod(0o644)
            with self.assertRaises(ValueError):
                credentials(configuration(), path)

    def test_prefix_cannot_escape_its_unique_namespace(self):
        self.assertEqual(prefix_for("a" * 24), "resilient-acceptance/" + "a" * 24)
        for identifier in ("", "../bucket", "a" * 23, "A" * 24, "/" * 24):
            with self.subTest(identifier=identifier), self.assertRaises(ValueError):
                prefix_for(identifier)

    def test_scrubs_deployment_variables_and_keeps_policies_off(self):
        with patch.dict(os.environ, {
            "DB_URL": "production", "AWS_ACCESS_KEY_ID": "unrelated",
            "RESILIENT_STORAGE_AUTOMATIC_FAILOVER": "true",
        }):
            environment = test_environment(configuration(), Path("/private/fixture"), "a" * 24)
        self.assertEqual(environment["DB_URL"], "")
        self.assertNotIn("AWS_ACCESS_KEY_ID", environment)
        self.assertEqual(environment["DB_CONNECTION"], "mysql")
        for name in ("RESILIENT_STORAGE_AUTOMATIC_FAILOVER", "RESILIENT_STORAGE_AUTOMATIC_FAILBACK",
                     "RESILIENT_STORAGE_MAINTENANCE_ENABLED"):
            self.assertEqual(environment[name], "false")

    def test_redacts_raw_and_url_encoded_credentials(self):
        self.assertEqual(redact("token/a token%2Fa", ["token/a"]), "<REDACTED> <REDACTED>")
        with self.assertRaises(RuntimeError) as error:
            Commands(["secret-value"]).run([
                sys.executable, "-c", "import sys; print('secret-value'); sys.exit(1)",
            ])
        self.assertNotIn("secret-value", str(error.exception))

    def test_requires_write_acknowledgement_before_credentials_or_resources(self):
        runner = Path(__file__).with_name("run-real-s3-acceptance.py")
        result = subprocess.run(
            [sys.executable, str(runner)], capture_output=True, text=True, env={},
        )
        self.assertEqual(result.returncode, 2)
        self.assertIn("--allow-remote-writes is required", result.stderr)

    def test_rejects_artifacts_inside_checkout_before_resources(self):
        runner = Path(__file__).with_name("run-real-s3-acceptance.py")
        result = subprocess.run([
            sys.executable, str(runner), "--allow-remote-writes",
            "--artifacts-dir", str(runner.parents[2]),
        ], capture_output=True, text=True, env=configuration())
        self.assertEqual(result.returncode, 1)
        self.assertIn("Artifacts must be outside", result.stdout)

    def test_snapshot_excludes_secrets_runtime_and_cached_configuration(self):
        with tempfile.TemporaryDirectory() as directory:
            repository = Path(directory) / "repository"
            destination = Path(directory) / "copy"
            sources = {
                "app/Example.php": "<?php",
                "composer.json": '{"name":"example/package"}',
                ".env": "PRIVATE=never-copy",
                "storage/private.txt": "never-copy",
                "bootstrap/cache/config.php": "never-copy",
                "vendor/autoload.php": "<?php",
            }
            for name, contents in sources.items():
                path = repository / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(contents)
            listing = "\0".join(sources).encode()
            with patch("real_s3_acceptance.subprocess.check_output", return_value=listing):
                snapshot(repository, destination)
            self.assertFalse((destination / ".env").exists())
            self.assertFalse((destination / "storage").exists())
            self.assertFalse((destination / "bootstrap/cache/config.php").exists())
            self.assertFalse((destination / "vendor").exists())
            self.assertEqual((destination / "composer.json").read_text(), sources["composer.json"])


class Echo(socketserver.BaseRequestHandler):
    def handle(self):
        while data := self.request.recv(100):
            self.request.sendall(data)


class ProxyTests(unittest.TestCase):
    def test_tunnels_bytes_denies_primary_and_does_not_proxy_unknown_hosts(self):
        with tempfile.TemporaryDirectory() as directory:
            gate = Path(directory) / "gate"
            gate.write_text("up")
            with socketserver.ThreadingTCPServer(("127.0.0.1", 0), Echo) as upstream:
                threading.Thread(target=upstream.serve_forever, daemon=True).start()
                settings = configuration()
                settings["PRIMARY_S3_ENDPOINT"] = f"https://127.0.0.1:{upstream.server_address[1]}"
                settings["FALLBACK_S3_ENDPOINT"] = f"https://localhost:{upstream.server_address[1]}"
                with OutageProxy(settings, gate) as proxy:
                    threading.Thread(target=proxy.serve_forever, daemon=True).start()
                    authority = f"127.0.0.1:{upstream.server_address[1]}"
                    with socket.create_connection(proxy.server_address, timeout=2) as client:
                        client.sendall(f"CONNECT {authority} HTTP/1.1\r\n\r\n".encode())
                        self.assertIn(b"200", client.recv(100))
                        client.sendall(b"opaque TLS bytes")
                        self.assertEqual(client.recv(100), b"opaque TLS bytes")
                    gate.write_text("down")
                    for host, code in ((authority, b"503"), ("unconfigured.example.test:443", b"403")):
                        with socket.create_connection(proxy.server_address, timeout=2) as client:
                            client.sendall(f"CONNECT {host} HTTP/1.1\r\n\r\n".encode())
                            self.assertIn(code, client.recv(100))
                    self.assertEqual(proxy.counts["denied"], 1)
                    with socket.create_connection(proxy.server_address, timeout=2) as client:
                        client.sendall(f"CONNECT localhost:{upstream.server_address[1]} HTTP/1.1\r\n\r\n".encode())
                        self.assertIn(b"200", client.recv(100))
                        client.sendall(b"fallback remains available")
                        self.assertEqual(client.recv(100), b"fallback remains available")
                    proxy.shutdown()
                upstream.shutdown()


if __name__ == "__main__":
    unittest.main()
