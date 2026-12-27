#!/bin/sh
# Fetch Redpanda into build/ (gitignored), from its container image.
# It is under the Business Source License, which allows such use.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
image=redpandadata/redpanda@sha256:ba4172f2ca0b196344b96a41e0ce557ddd3fab46523b0724df313ab87886ecdd
to=$root/build/redpanda-26.3.2
mkdir -p "$root/build"
if [ ! -d "$to" ]; then
    docker pull -q "$image"
    container=$(docker create "$image")
    trap 'docker rm "$container" > /dev/null' EXIT
    docker cp -q "$container:/opt/redpanda" "$to.part"
    mv "$to.part" "$to"
fi
