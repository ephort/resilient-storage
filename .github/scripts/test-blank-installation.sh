#!/usr/bin/env bash

set -euo pipefail

laravel_version="${LARAVEL_VERSION:-13}"

case "${laravel_version}" in
    11|12|13) ;;
    *) echo 'LARAVEL_VERSION must be 11, 12, or 13.' >&2; exit 1 ;;
esac

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
application_root="$(mktemp -d)"

trap 'rm -rf "${application_root}"' EXIT

composer create-project "laravel/laravel:^${laravel_version}.0" "${application_root}" --no-install --no-scripts --no-interaction --no-progress
composer --working-dir="${application_root}" run-script post-root-package-install --no-interaction
composer --working-dir="${application_root}" config repositories.ephort-resilient-storage path "${repository_root}"

if [[ "${laravel_version}" == 11 ]]; then
    manifest="${application_root}/composer-legacy.json"
    php "${repository_root}/.github/scripts/legacy-test-manifest.php" "${application_root}/composer.json" "${manifest}"
    COMPOSER="${manifest}" composer --working-dir="${application_root}" require ephort/resilient-storage:@dev --no-interaction --no-progress
else
    composer --working-dir="${application_root}" require ephort/resilient-storage:@dev --no-interaction --no-progress
fi

composer --working-dir="${application_root}" run-script post-create-project-cmd --no-interaction
php "${repository_root}/.github/scripts/exercise-blank-application.php" "${application_root}"

if [[ "${RUN_S3_INTEGRATION:-0}" == 1 ]]; then
    # Add the adapter to this disposable app only; keep Laravel 11 exceptions isolated.
    if [[ "${laravel_version}" == 11 ]]; then
        COMPOSER="${manifest}" composer --working-dir="${application_root}" require league/flysystem-aws-s3-v3:^3.25 --no-interaction --no-progress
    else
        composer --working-dir="${application_root}" require league/flysystem-aws-s3-v3:^3.25 --no-interaction --no-progress
    fi

    REDIS_PREFIX="resilient-install-${RANDOM}-${RANDOM}-" php "${repository_root}/.github/scripts/exercise-s3-installation.php" "${application_root}"
fi
