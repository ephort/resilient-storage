"""Run one command against a disposable local resilience stack."""

import json
import os
from pathlib import Path
import secrets
import signal
import subprocess
import sys
from urllib.request import ProxyHandler, Request, build_opener


def create_bucket(endpoint, bucket, env):
    # An IP endpoint forces path-style addressing. Ignore host AWS profiles.
    subprocess.run(
        ["aws", "--endpoint-url", endpoint, "s3api", "create-bucket", "--bucket", bucket],
        env={
            "PATH": os.environ["PATH"],
            "AWS_CONFIG_FILE": os.devnull,
            "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
            "AWS_ACCESS_KEY_ID": env["S3_ACCESS_KEY"],
            "AWS_SECRET_ACCESS_KEY": env["S3_SECRET_KEY"],
            "AWS_DEFAULT_REGION": "us-east-1",
            "AWS_PAGER": "",
        },
        stdout=subprocess.DEVNULL,
        check=True,
    )


def main(command):
    run = secrets.token_hex(10)
    env = {
        "RESILIENCE_RUN": run,
        "DB_HOST": "127.0.0.1",
        "DB_DATABASE": "resilience_" + run,
        "DB_USERNAME": "resilience",
        "DB_PASSWORD": secrets.token_hex(16),
        "REDIS_HOST": "127.0.0.1",
        "REDIS_PASSWORD": secrets.token_hex(32),
        "S3_ACCESS_KEY": secrets.token_hex(10),
        "S3_SECRET_KEY": secrets.token_hex(20),
    }
    socket = Path.home() / ".orbstack/run/docker.sock"
    if not socket.is_socket():
        socket = Path("/var/run/docker.sock")
    if not socket.is_socket():
        raise SystemExit("A local OrbStack or Docker Engine socket is required")

    def compose(*args):
        return subprocess.check_output(
            [
                "docker", "--host", f"unix://{socket}", "compose",
                "--env-file", os.devnull, "-f", Path(__file__).with_name("compose.yaml"),
                "-p", "resilience-" + run, *args,
            ],
            env={
                "HOME": str(Path.home()),
                "PATH": os.environ["PATH"],
                "COMPOSE_DISABLE_ENV_FILE": "1",
                **env,
            },
            text=True,
        ).strip()

    def port(service, target):
        address = compose("port", service, str(target))
        host, number = address.rsplit(":", 1)
        if host != "127.0.0.1" or not number.isdigit():
            raise RuntimeError(f"Unexpected binding for {service}: {address}")
        return number

    def terminate(signum, frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, terminate)
    try:
        compose("up", "-d", "--wait", "--wait-timeout", "120")
        if not compose("exec", "-T", "redis", "redis-cli", "--raw", "PING").startswith("NOAUTH"):
            raise RuntimeError("Redis must reject unauthenticated connections")
        env["DB_PORT"] = port("mysql", 3306)
        env["REDIS_PORT"] = port("redis", 6379)
        env["TOXIPROXY_URL"] = "http://127.0.0.1:" + port("toxiproxy", 8474)
        http = build_opener(ProxyHandler({}))
        for name, target in (("primary", 9001), ("fallback", 9002)):
            proxy = {
                "name": name,
                "listen": f"0.0.0.0:{target}",
                "upstream": f"{name}:7070",
                "enabled": True,
            }
            request = Request(
                env["TOXIPROXY_URL"] + "/proxies",
                json.dumps(proxy).encode(),
                {"Content-Type": "application/json"},
            )
            with http.open(request, timeout=5):
                pass
            endpoint = "http://127.0.0.1:" + port("toxiproxy", target)
            bucket = f"{name}-{run}"
            create_bucket(endpoint, bucket, env)
            env[name.upper() + "_ENDPOINT"] = endpoint
            env[name.upper() + "_BUCKET"] = bucket

        return subprocess.run(command, env={**os.environ, **env}).returncode
    finally:
        compose("down", "--volumes", "--timeout", "3")


if __name__ == "__main__":
    if len(sys.argv) < 3 or sys.argv[1] != "--":
        raise SystemExit("usage: python3 stack.py -- COMMAND [ARGS...]")
    sys.exit(main(sys.argv[2:]))
