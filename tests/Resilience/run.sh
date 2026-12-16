#!/usr/bin/env bash
set -euo pipefail

suite=$(cd "$(dirname "$0")" && pwd)
case "${1:-}" in
    ""|--extended|--adoption|--scale) ;;
    *) echo "Usage: bash run.sh [--extended|--adoption|--scale]" >&2; exit 1 ;;
esac
app=$(mktemp -d)
trap 'rm -rf "$app"' EXIT

composer create-project 'laravel/laravel:^13.0' "$app" --no-install --no-scripts --no-interaction --no-progress
cd "$app"
composer config repositories.storage path "$suite/../.."
composer require ephort/resilient-storage:@dev 'league/flysystem-aws-s3-v3:^3.25' \
    --no-update --no-interaction
composer update --no-dev --no-progress --no-interaction --no-scripts
cp "$suite/filesystems.php" config/filesystems.php
if [[ "${1:-}" == --scale ]]; then
    cp "$suite/adoption.php" config/resilient-storage.php
    python3 "$suite/stack.py" -- node "$suite/scenario.mjs" --scale
    exit 0
fi
if [[ "${1:-}" != --adoption ]]; then
    python3 "$suite/stack.py" -- node "$suite/scenario.mjs" "$@"
fi
if [[ "${1:-}" == --extended || "${1:-}" == --adoption ]]; then
    cp "$suite/adoption.php" config/resilient-storage.php
    python3 "$suite/stack.py" -- node "$suite/scenario.mjs" --adoption
fi
