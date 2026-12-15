#!/usr/bin/env python3
"""Opt-in package acceptance: blank Laravel fixture, real S3 pair, isolated SQL/Redis."""
import argparse
import datetime
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time

sys.dont_write_bytecode = True

from real_s3_acceptance import Commands, OutageProxy, credentials, local_docker_host, redact, snapshot, test_environment


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-remote-writes", action="store_true", help="Required; use dedicated private unversioned test buckets.")
    parser.add_argument("--credentials-file", help="Owner-only PRIMARY_S3_* / FALLBACK_S3_* assignments; otherwise use environment variables.")
    parser.add_argument("--php", default=os.environ.get("PHP_BIN", "php"))
    parser.add_argument("--artifacts-dir", help="Parent directory for a new private resilient-s3-acceptance-* runtime.")
    parser.add_argument("--keep-app", action="store_true", help="Retain the disposable source/dependency copy for investigation.")
    parser.add_argument("--wait-for-endpoints", action="store_true", help="Pause after Docker setup so the caller can establish VPN/port-forwarding.")
    args = parser.parse_args()
    if not args.allow_remote_writes:
        parser.error("--allow-remote-writes is required; bucket policies and existing objects are never modified.")
    values = credentials(os.environ, args.credentials_file)
    repository = Path(__file__).resolve().parents[2]
    if args.artifacts_dir and Path(args.artifacts_dir).expanduser().resolve().is_relative_to(repository):
        raise ValueError("Artifacts must be outside the package checkout.")
    for binary in (args.php, "composer", "docker", "git", "rclone"):
        if not shutil.which(binary):
            raise ValueError("Required executable not found: " + binary)
    sensitive = [values[key] for key in values if key.endswith(("_KEY", "_SECRET"))]
    commands = Commands(sensitive)
    commands.run([args.php, "-r", """
if (PHP_VERSION_ID < 80400 || PHP_VERSION_ID >= 80500) {exit(1);}
foreach (['pdo_mysql', 'redis'] as $extension) {
    if (!extension_loaded($extension)) {exit(1);}
}
"""])
    commands.run(["docker", "info"], timeout=30)
    context = commands.run(["docker", "context", "show"])
    docker_settings = json.loads(commands.run(["docker", "context", "inspect", context]))[0]
    local_docker_host(os.environ, docker_settings["Endpoints"]["docker"]["Host"])
    parent = str(Path(args.artifacts_dir).expanduser()) if args.artifacts_dir else None
    root = Path(tempfile.mkdtemp(prefix="resilient-s3-acceptance-", dir=parent))
    os.chmod(root, 0o700)
    identifier = secrets.token_hex(12)
    environment = test_environment(values, root, identifier)
    sensitive.extend([environment["DB_PASSWORD"], environment["APP_KEY"]])
    containers = []
    proxy = None
    remote_started = False
    passed = False
    failure = None
    cleanup_errors = []
    output = ""
    completion = {}
    print("Private acceptance artifacts:", root, flush=True)

    def container(kind, image, port, extra=()):
        name = "resilient-s3-acceptance-" + identifier + "-" + kind
        containers.append(name)
        commands.run([
            "docker", "run", "-d", "--name", name, "--label", "resilient.s3-acceptance=" + identifier,
            "-p", f"127.0.0.1::{port}", *extra, image,
        ], env=environment, timeout=300)
        info = json.loads(commands.run(["docker", "inspect", name]))[0]
        return info["NetworkSettings"]["Ports"][f"{port}/tcp"][0]["HostPort"]

    def objects(mode):
        result = commands.run([
            args.php, str(root / "app/tests/Support/real-s3-objects.php"), mode,
        ], env=environment, timeout=120)
        if json.loads(result).get("empty") is not True:
            raise RuntimeError("Scoped S3 " + mode + " did not complete.")

    def interrupted(_signum, _frame):
        raise KeyboardInterrupt

    old_term = signal.signal(signal.SIGTERM, interrupted)
    try:
        # The framework and S3 adapter are fixture-only dependencies. No consumer
        # project is cloned, installed, configured or referenced.
        snapshot(repository, root / "package")
        composer = [args.php, shutil.which("composer")]
        commands.run([
            *composer, "create-project", "laravel/laravel:^13.0", str(root / "app"),
            "--no-install", "--no-scripts", "--no-interaction", "--no-progress",
        ], env=environment, timeout=300)
        (root / "app/.env").write_text("# Disposable package fixture: settings injected by runner.\n")
        path_repository = json.dumps({
            "type": "path", "url": str(root / "package"), "options": {"symlink": False},
        })
        commands.run([
            *composer, "config", "repositories.resilient-acceptance", path_repository,
        ], env=environment, cwd=root / "app")
        commands.run([
            *composer, "require", "ephort/resilient-storage:@dev", "league/flysystem-aws-s3-v3:^3.25",
            "--update-no-dev", "--no-scripts", "--no-interaction", "--no-progress",
        ], env=environment, cwd=root / "app", timeout=600)
        shutil.copyfile(root / "package/tests/Support/real-s3-filesystems.php", root / "app/config/filesystems.php")
        support = root / "app/tests/Support"
        support.mkdir(parents=True, exist_ok=True)
        for name in ("real-s3-objects.php", "real-s3-exercise.php"):
            shutil.copyfile(root / "package/tests/Support" / name, support / name)
        for path in ("logs", "app/public", "framework/views", "framework/testing", "framework/cache/data", "framework/sessions"):
            (root / "storage" / path).mkdir(parents=True, exist_ok=True)
        (root / "gate.state").write_text("up")
        environment["DB_PORT"] = container("mysql", "mysql:8.4", 3306, [
            "-e", "MYSQL_ROOT_PASSWORD", "-e", "MYSQL_DATABASE", "--memory", "1g",
        ])
        environment["REDIS_PORT"] = container("redis", "redis:7-alpine", 6379)
        deadline = time.monotonic() + 120
        while True:
            ready = subprocess.run([args.php, "-r", """
try {
    new PDO('mysql:host=127.0.0.1;port='.getenv('DB_PORT').';dbname=resilient_s3_acceptance', 'root', getenv('DB_PASSWORD'));
    $redis = new Redis; $redis->connect('127.0.0.1', (int) getenv('REDIS_PORT'), 1); exit($redis->ping() ? 0 : 1);
} catch (Throwable) {exit(1);}
"""], env=environment, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
            if ready.returncode == 0:
                break
            if time.monotonic() > deadline:
                raise RuntimeError("Disposable MySQL/Redis did not become ready.")
            time.sleep(0.5)
        settings = {
            "id": identifier, "mysql_port": environment["DB_PORT"], "redis_port": environment["REDIS_PORT"],
            **{f"{role.lower()}_{field.lower()}": values[f"{role}_S3_{field}"]
               for role in ("PRIMARY", "FALLBACK") for field in ("ENDPOINT", "BUCKET")},
        }
        (root / "isolation.json").write_text(json.dumps(settings, indent=2) + "\n")
        if args.wait_for_endpoints:
            print("Local infrastructure ready. Establish required endpoint tunnels, then press Enter.", flush=True)
            if not sys.stdin.readline():
                raise RuntimeError("Endpoint confirmation was not supplied.")
        objects("check")
        proxy = OutageProxy(values, root / "gate.state")
        threading.Thread(target=proxy.serve_forever, daemon=True).start()
        address = f"http://127.0.0.1:{proxy.server_address[1]}"
        environment.update({"HTTPS_PROXY": address, "https_proxy": address, "RESILIENT_S3_ACCEPTANCE_PROXY": address})
        remote_started = True
        print("Running the package filesystem, workers and recovery against the scoped S3 pair.", flush=True)
        output = commands.run([
            args.php, "-d", "variables_order=EGPCS", "tests/Support/real-s3-exercise.php",
        ], env=environment, cwd=str(root / "app"), timeout=2100)
        (root / "acceptance.log").write_text(output + "\n")
        completion = json.loads(output.splitlines()[-1])
        if completion.get("completed") is not True or completion.get("assertions", 0) < 1:
            raise RuntimeError("Acceptance did not report its completion marker:\n" + output)
        if not proxy.counts["denied"]:
            raise RuntimeError("No rejected primary tunnels were observed; outage wiring is unproven.")
        passed = True
        print(output, flush=True)
    except KeyboardInterrupt:
        failure = "Interrupted; acceptance incomplete."
    except Exception as error:
        failure = redact(str(error), sensitive)
        print("FAIL:", failure, flush=True)
    finally:
        if (root / "gate.state").exists():
            (root / "gate.state").write_text("up")
        if remote_started:
            try:
                objects("cleanup")
            except Exception as error:
                cleanup_errors.append(redact(str(error), sensitive))
        if proxy:
            proxy.shutdown()
            proxy.server_close()
        for name in reversed(containers):
            try:
                # Never remove a pre-existing or differently owned container.
                info = json.loads(commands.run(["docker", "inspect", name]))[0]
                if info["Config"]["Labels"].get("resilient.s3-acceptance") != identifier:
                    raise RuntimeError("Container ownership mismatch: " + name)
                commands.run(["docker", "rm", "-f", "-v", name], timeout=60)
            except Exception as error:
                cleanup_errors.append(redact(str(error), sensitive))
        if not args.keep_app and (root / "app").exists():
            shutil.rmtree(root / "app")  # Only this invocation's private snapshot.
        report = {
            "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "package_commit": commands.run(["git", "-C", str(repository), "rev-parse", "HEAD"]),
            "source_dirty": bool(commands.run(["git", "-C", str(repository), "status", "--porcelain"])),
            "scope": "Package-only blank Laravel fixture, real S3 pair, isolated MySQL/Redis; no consuming application",
            "prefix": environment["RESILIENT_S3_ACCEPTANCE_PREFIX"],
            "targets": {key: value for key, value in values.items() if key.endswith(("_ENDPOINT", "_REGION", "_BUCKET"))},
            "passed": passed and not cleanup_errors, "failure": failure, "cleanup_errors": cleanup_errors,
            "exercise": completion,
            "proxy_counts": proxy.counts if proxy else {},
        }
        (root / "results.json").write_text(json.dumps(report, indent=2) + "\n")
        signal.signal(signal.SIGTERM, old_term)
        print("Cleanup:", "complete" if not cleanup_errors else "INCOMPLETE; inspect results.json", flush=True)
        print("Report:", root / "results.json", flush=True)
    return 0 if passed and not cleanup_errors else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ValueError, OSError, RuntimeError) as error:
        # Early preflight failures must not dump the caller's environment.
        print("Preflight failed:", error)
        raise SystemExit(1)
