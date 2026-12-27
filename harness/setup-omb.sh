#!/usr/bin/env bash
# Downloads OpenMessaging Benchmark and builds its Kafka driver, with Maven in a container.
set -euo pipefail
build="$(cd "$(dirname "$0")/.." && pwd)/build"
commit=5b1fa70
mkdir -p "$build/m2"
[ -d "$build/omb" ] || git clone -q https://github.com/openmessaging/benchmark "$build/omb"
git -C "$build/omb" checkout -q "$commit"
docker run --rm --cpus 8 -u "$(id -u):$(id -g)" -e HOME=/tmp -v "$build/omb:/src" -v "$build/m2:/m2" -w /src \
    maven:3-eclipse-temurin-21 mvn -q -B -Dmaven.repo.local=/m2 -DskipTests -Dspotless.check.skip \
    -Dlicense.skip -Dcheckstyle.skip -Dspotbugs.skip -pl driver-kafka,benchmark-framework -am \
    package dependency:copy-dependencies
