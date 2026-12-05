#!/usr/bin/env sh
set -eu

cd "$(dirname "$0")/.."
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

jar=${AIOS_TLA_JAR:-"$scratch/tla2tools.jar"}
if [ -z "${AIOS_TLA_JAR:-}" ]; then
    curl --fail --silent --show-error --location \
        https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar \
        --output "$jar"
fi
printf '%s  %s\n' '936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88' "$jar" | sha256sum --check

for model in Assembly Availability InstanceReuse Notifications MessageRetention ScopeLifetime ExclusiveResources ComponentRegistry TaskActivation InstanceCapacity StartupWake ScopedBindings; do
    java -XX:+UseParallelGC -Xmx512m -jar "$jar" -workers 2 -metadir "$scratch/$model" \
        -config "verification/$model.cfg" "verification/$model.tla"
done
