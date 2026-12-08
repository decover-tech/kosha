#!/usr/bin/env bash
# Remove every container and volume left on the runner's Docker daemon.
#
# Tachyon runners keep Docker state between jobs (for the image and build
# cache), so a previous job's compose stack, its Postgres databases and
# MinIO objects, and named containers like `opensearch` can still be there.
# Images and the build cache are kept.
set -euo pipefail
containers=$(docker ps -aq)
if [ -n "$containers" ]; then
  docker rm --force --volumes $containers >/dev/null
fi
docker volume prune --all --force >/dev/null
docker network prune --force >/dev/null
