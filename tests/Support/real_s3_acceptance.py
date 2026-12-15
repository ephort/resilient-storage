"""Safety helpers for opt-in real-S3 acceptance. Standard library only."""
import base64
import os
from pathlib import Path
import secrets
import select
import shlex
import shutil
import signal
import socket
import socketserver
import stat
import subprocess
import urllib.parse

FIELDS = ("ENDPOINT", "REGION", "BUCKET", "KEY", "SECRET")
NAMES = {f"{role}_S3_{field}" for role in ("PRIMARY", "FALLBACK") for field in FIELDS}


def credentials(environment, filename=None):
    values = {key: environment[key] for key in NAMES if environment.get(key)}
    if filename:
        path = Path(filename).expanduser()
        if not path.is_file() or stat.S_IMODE(path.stat().st_mode) & 0o077:
            raise ValueError("Credentials file must be owner-only (chmod 600).")
        for raw in path.read_text().splitlines():
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            line = line.removeprefix("export ")
            name, separator, value = line.partition("=")
            tokens = shlex.split(value, comments=True)
            if not separator or name.strip() not in NAMES or len(tokens) != 1:
                raise ValueError("Use only literal PRIMARY_S3_* / FALLBACK_S3_* assignments.")
            values[name.strip()] = tokens[0]
    if set(values) != NAMES or any(not value.strip() for value in values.values()):
        raise ValueError("Both endpoint/region/bucket/key/secret sets are required.")
    targets = []
    for role in ("PRIMARY", "FALLBACK"):
        endpoint = values[f"{role}_S3_ENDPOINT"]
        parsed = urllib.parse.urlsplit(endpoint)
        if (parsed.username is not None or parsed.password is not None or not parsed.hostname
                or parsed.query or parsed.fragment or parsed.path not in ("", "/")):
            raise ValueError("S3 endpoints must be origins without credentials or paths.")
        local_http = role == "FALLBACK" and parsed.scheme == "http" and parsed.hostname in {
            "localhost", "127.0.0.1", "::1",
        }
        if parsed.scheme != "https" and not local_http:
            raise ValueError("Primary requires HTTPS; plaintext fallback is loopback-only.")
        # Validate the port before any resources or requests are created.
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        values[f"{role}_S3_ENDPOINT"] = endpoint.rstrip("/")
        if role == "PRIMARY" and parsed.hostname in {"localhost", "127.0.0.1", "::1"}:
            raise ValueError("The remote primary cannot be a loopback endpoint.")
        targets.append((parsed.hostname.lower(), port))
    if targets[0] == targets[1]:
        raise ValueError("Preferred and fallback must have different endpoint authorities.")
    return values


def redact(text, values):
    for value in sorted((v for v in values if v), key=len, reverse=True):
        text = text.replace(value, "<REDACTED>")
        text = text.replace(urllib.parse.quote(value, safe=""), "<REDACTED>")
    return text


def prefix_for(identifier):
    if len(identifier) != 24 or any(c not in "0123456789abcdef" for c in identifier):
        raise ValueError("Invalid acceptance run identity.")
    return "resilient-acceptance/" + identifier


def local_docker_host(environment, context_host):
    # Docker gives DOCKER_CONTEXT precedence over DOCKER_HOST.
    host = context_host if environment.get("DOCKER_CONTEXT") else environment.get("DOCKER_HOST") or context_host
    if not host.startswith("unix://"):
        raise ValueError("Use a local Unix-socket Docker daemon, not remote infrastructure.")
    return host


class Commands:
    def __init__(self, sensitive):
        self.sensitive = sensitive

    def run(self, args, *, env=None, cwd=None, timeout=180):
        process = subprocess.Popen(
            args, env=env, cwd=cwd, text=True, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, start_new_session=True,
        )
        try:
            output, error = process.communicate(timeout=timeout)
        except BaseException:
            # Stop only this command's process group, including child workers.
            try:
                os.killpg(process.pid, signal.SIGTERM)
                process.communicate(timeout=5)
            except (ProcessLookupError, subprocess.TimeoutExpired):
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.communicate()
            raise
        text = redact(output + error, self.sensitive)
        if process.returncode:
            raise RuntimeError(f"{Path(args[0]).name} failed (exit {process.returncode}):\n{text[-12000:]}")
        return text.strip()


def snapshot(repository, destination):
    """Copy package sources, never credentials, dependencies or runtime files."""
    files = subprocess.check_output([
        "git", "-C", str(repository), "ls-files", "--cached", "--others", "--exclude-standard", "-z",
    ]).decode().split("\0")
    for relative in filter(None, files):
        path = Path(relative)
        if (path.is_absolute() or ".." in path.parts or path.name.startswith(".env")
                or "__pycache__" in path.parts
                or path.parts[0] in {"vendor", "node_modules", "storage", ".git"}
                or path.parts[:2] == ("bootstrap", "cache")):
            continue
        source = repository / path
        if source.is_symlink():
            raise ValueError("Refusing symlink in application snapshot: " + relative)
        if source.is_file():
            target = destination / path
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)
    # Composer installs this private snapshot into a disposable blank application,
    # never into a consuming project or the original package checkout.


class OutageProxy(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, endpoints, gate):
        self.gate = gate
        self.targets = {}
        for role in ("PRIMARY", "FALLBACK"):
            parsed = urllib.parse.urlsplit(endpoints[f"{role}_S3_ENDPOINT"])
            if parsed.scheme == "https":
                self.targets[(parsed.hostname.lower(), parsed.port or 443)] = role
        self.counts = {"forwarded": 0, "denied": 0, "interrupted": 0}
        super().__init__(("127.0.0.1", 0), Tunnel)

    def available(self, role):
        return role != "PRIMARY" or self.gate.read_text() == "up"


class Tunnel(socketserver.BaseRequestHandler):
    def handle(self):
        upstream = None
        try:
            self.request.settimeout(10)
            header = b""
            while b"\r\n\r\n" not in header and len(header) < 16384:
                data = self.request.recv(4096)
                if not data:
                    return
                header += data
            method, authority, _ = header.split(b"\r\n", 1)[0].decode("ascii").split()
            parsed = urllib.parse.urlsplit("//" + authority)
            target = (parsed.hostname.lower(), parsed.port or 443)
            role = self.server.targets.get(target)
            if method != "CONNECT" or not role:
                self.request.sendall(b"HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n")
                return
            if not self.server.available(role):
                self.server.counts["denied"] += 1
                self.request.sendall(b"HTTP/1.1 503 Test Outage\r\nConnection: close\r\n\r\n")
                return
            upstream = socket.create_connection(target, timeout=10)
            self.request.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            self.server.counts["forwarded"] += 1
            while True:
                if not self.server.available(role):
                    self.server.counts["interrupted"] += 1
                    return
                readable, _, _ = select.select([self.request, upstream], [], [], 0.2)
                for source in readable:
                    data = source.recv(65536)
                    if not data:
                        return
                    (upstream if source is self.request else self.request).sendall(data)
        except (OSError, ValueError, AttributeError):
            pass
        finally:
            if upstream:
                upstream.close()


def test_environment(values, root, identifier):
    # Start with a minimal environment, not an application's .env or deployment
    # variables (DB URLs, telemetry, package overrides, cloud credential chains).
    environment = {
        key: os.environ[key] for key in (
            "PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG",
        )
        if key in os.environ
    }
    password = secrets.token_urlsafe(32)
    environment.update(values)
    environment.update({
        "APP_ENV": "testing", "APP_DEBUG": "false", "APP_URL": "http://localhost",
        "APP_LOCALE": "en", "APP_KEY": "base64:" + base64.b64encode(secrets.token_bytes(32)).decode(),
        "APP_BASE_PATH": str(root / "app"), "LARAVEL_STORAGE_PATH": str(root / "storage"),
        "APP_CONFIG_CACHE": str(root / "config.php"), "APP_PACKAGES_CACHE": str(root / "packages.php"),
        "APP_SERVICES_CACHE": str(root / "services.php"), "APP_ROUTES_CACHE": str(root / "routes.php"),
        "DB_CONNECTION": "mysql", "DB_URL": "", "DB_HOST": "127.0.0.1",
        "DB_DATABASE": "resilient_s3_acceptance", "DB_USERNAME": "root", "DB_PASSWORD": password, "DB_SOCKET": "",
        "MYSQL_ROOT_PASSWORD": password, "MYSQL_DATABASE": "resilient_s3_acceptance",
        "REDIS_CLIENT": "phpredis", "REDIS_HOST": "127.0.0.1", "REDIS_URL": "",
        "REDIS_PASSWORD": "null", "REDIS_DB": "0", "REDIS_CACHE_DB": "1",
        "REDIS_PREFIX": identifier + "-", "CACHE_PREFIX": identifier + "-",
        "CACHE_STORE": "array", "QUEUE_CONNECTION": "sync", "SESSION_DRIVER": "array",
        "MAIL_MAILER": "array", "BROADCAST_CONNECTION": "log", "LOG_CHANNEL": "stderr",
        "FILESYSTEM_DISK": "local", "BCRYPT_ROUNDS": "4", "XDEBUG_MODE": "off",
        "RESILIENT_STORAGE_DB_CONNECTION": "mysql", "RESILIENT_STORAGE_LOCK_STORE": "redis",
        "RESILIENT_STORAGE_LOCK_STORE_SHARED": "true",
        "RESILIENT_STORAGE_SPOOL_PATH": str(root / "storage/app/resilient-storage/tmp"),
        "RESILIENT_STORAGE_AUTOMATIC_FAILOVER": "false", "RESILIENT_STORAGE_AUTOMATIC_FAILBACK": "false",
        "RESILIENT_STORAGE_MAINTENANCE_ENABLED": "false",
        "RESILIENT_S3_ACCEPTANCE_ROOT": str(root), "RESILIENT_S3_ACCEPTANCE_PREFIX": prefix_for(identifier),
        "RESILIENT_S3_ACCEPTANCE_GATE": str(root / "gate.state"),
        "NO_PROXY": "localhost,127.0.0.1,::1", "no_proxy": "localhost,127.0.0.1,::1",
        "RCLONE_CONFIG": "/dev/null",
    })
    return environment
