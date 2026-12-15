#!/usr/bin/env bash
set -euo pipefail

suite=$(cd "$(dirname "$0")" && pwd)
case "${1:-}" in
    ""|--extended) ;;
    *) echo "Usage: bash run.sh [--extended]" >&2; exit 1 ;;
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
python3 "$suite/stack.py" -- node "$suite/scenario.mjs" "$@"
