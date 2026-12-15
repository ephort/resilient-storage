#!/usr/bin/env bash

set -euo pipefail

laravel_version="${1:-13}"
dependencies="${2:-highest}"

case "${laravel_version}" in
    11|12|13) ;;
    *) echo 'Laravel target must be 11, 12, or 13.' >&2; exit 1 ;;
esac

options=(--prefer-dist --no-interaction --no-progress)
case "${dependencies}" in
    highest) ;;
    lowest) options+=(--prefer-lowest --prefer-stable) ;;
    *) echo 'Dependencies must be highest or lowest.' >&2; exit 1 ;;
esac

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${repository_root}"

if [[ "${laravel_version}" == 11 ]]; then
    manifest="$(mktemp "${repository_root}/.composer-legacy-XXXXXX")"
    trap 'rm -f "${manifest}" "${manifest}.lock"' EXIT
    php .github/scripts/legacy-test-manifest.php composer.json "${manifest}"
    COMPOSER="${manifest}" composer update "${options[@]}"
else
    composer update --with="laravel/framework:^${laravel_version}.0" "${options[@]}"
fi
