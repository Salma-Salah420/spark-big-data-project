#!/usr/bin/env bash
# Starts Kafka UI (kafbat/kafka-ui) at http://localhost:8080 for the local broker.
# Run inside WSL from the repository root, after Kafka is up:
#   wsl -d Ubuntu-24.04 -- bash tools/kafka-ui/start-kafka-ui.sh
# Stop it with Ctrl+C.
#
# Kafka UI 1.5.1 needs Java 25; Kafka itself keeps running on Java 17.
# Override with KAFKA_UI_JAR, KAFKA_UI_JAVA, KAFKA_UI_PORT or KAFKA_BOOTSTRAP.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
jar="${KAFKA_UI_JAR:-$here/api-v1.5.1.jar}"
java_bin="${KAFKA_UI_JAVA:-/usr/lib/jvm/java-25-openjdk-amd64/bin/java}"
port="${KAFKA_UI_PORT:-8080}"
bootstrap="${KAFKA_BOOTSTRAP:-localhost:9092}"

if [ ! -f "$jar" ]; then
  echo "Missing $jar"
  echo "Download api-v1.5.1.jar from https://github.com/kafbat/kafka-ui/releases/tag/v1.5.1 into $here"
  exit 1
fi
if [ ! -x "$java_bin" ]; then
  echo "Missing Java 25 at $java_bin"
  echo "Install it with: sudo apt install openjdk-25-jre-headless"
  exit 1
fi

export SERVER_PORT="$port"
export KAFKA_CLUSTERS_0_NAME="local"
export KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS="$bootstrap"
export DYNAMIC_CONFIG_ENABLED="false"

echo "Kafka UI: http://localhost:$port  (cluster 'local' -> $bootstrap)"
exec "$java_bin" -Xmx512m --add-opens java.rmi/javax.rmi.ssl=ALL-UNNAMED -jar "$jar"
