#!/usr/bin/env bash
set -euo pipefail

if [[ -z ${KAFKA_HOME:-} || ! -x $KAFKA_HOME/bin/kafka-server-start.sh ]]; then
    printf 'Set KAFKA_HOME to the directory containing Kafka 3.9.1.\n' >&2
    exit 1
fi

kafka_bin=$(cd "$KAFKA_HOME/bin" && pwd)
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

config=kafka/server.properties
data_dir=.runtime/kafka/data
export LOG_DIR=.runtime/kafka/logs
mkdir -p -- "$data_dir" "$LOG_DIR"

if [[ ! -f $data_dir/meta.properties ]]; then
    cluster_id=$("$kafka_bin/kafka-storage.sh" random-uuid)
    "$kafka_bin/kafka-storage.sh" format --standalone -t "$cluster_id" -c "$config"
fi

exec "$kafka_bin/kafka-server-start.sh" "$config"
