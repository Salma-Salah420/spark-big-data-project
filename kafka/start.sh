#!/usr/bin/env bash
set -euo pipefail

if [[ -z ${KAFKA_HOME:-} || ! -x $KAFKA_HOME/bin/kafka-server-start.sh ]]; then
    printf 'Set KAFKA_HOME to the directory containing Kafka 3.9.1.\n' >&2
    exit 1
fi

kafka_bin=$(cd "$KAFKA_HOME/bin" && pwd)
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

# Deleting a topic on a mounted Windows drive stops the broker (AccessDeniedException
# on rename), so there the data goes to the Linux filesystem. KAFKA_RUN_DIR overrides it.
case $PWD in
    /mnt/*) run_dir=${KAFKA_RUN_DIR:-$HOME/.earthquake-alert-router/kafka} ;;
    *)      run_dir=${KAFKA_RUN_DIR:-$PWD/.runtime/kafka} ;;
esac
data_dir=$run_dir/data
export LOG_DIR=$run_dir/logs
mkdir -p -- "$data_dir" "$LOG_DIR"
config=$run_dir/server.properties
sed "s|^log.dirs=.*|log.dirs=$data_dir|" kafka/server.properties > "$config"

if [[ ! -f $data_dir/meta.properties ]]; then
    cluster_id=$("$kafka_bin/kafka-storage.sh" random-uuid)
    "$kafka_bin/kafka-storage.sh" format --standalone -t "$cluster_id" -c "$config"
fi

exec "$kafka_bin/kafka-server-start.sh" "$config"
