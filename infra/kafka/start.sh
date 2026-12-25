#!/bin/bash
# Formats a fresh data directory once, then runs the broker in the foreground.
set -euo pipefail
CONFIG=/etc/brokerbench/server.properties
if [[ ! -f /var/lib/kafka/data/meta.properties ]]; then
  /opt/kafka/bin/kafka-storage.sh format --cluster-id "$KAFKA_CLUSTER_ID" --config "$CONFIG"
fi
exec /opt/kafka/bin/kafka-server-start.sh "$CONFIG"
