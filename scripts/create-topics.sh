#!/bin/bash
set -e

KAFKA_BOOTSTRAP="kafka:9092"

echo "======================================"
echo "Creating Kafka topics..."
echo "======================================"

# Wait for Kafka to be truly ready
echo "Waiting for Kafka to be ready..."
until kafka-topics --bootstrap-server $KAFKA_BOOTSTRAP --list > /dev/null 2>&1; do
    echo "  Kafka not ready yet, retrying in 5s..."
    sleep 5
done
echo "Kafka is ready!"

# Create user-events topic (3 partitions, standard topic)
echo "Creating user-events topic..."
kafka-topics --bootstrap-server $KAFKA_BOOTSTRAP \
    --create \
    --if-not-exists \
    --topic user-events \
    --partitions 3 \
    --replication-factor 1 \
    --config retention.ms=86400000 \
    --config max.message.bytes=1048576
echo "  user-events created."

# Create content-metadata topic (compacted)
echo "Creating content-metadata topic..."
kafka-topics --bootstrap-server $KAFKA_BOOTSTRAP \
    --create \
    --if-not-exists \
    --topic content-metadata \
    --partitions 1 \
    --replication-factor 1 \
    --config cleanup.policy=compact \
    --config min.cleanable.dirty.ratio=0.01 \
    --config segment.ms=100
echo "  content-metadata created."

# Create feature-store topic (compacted)
echo "Creating feature-store topic..."
kafka-topics --bootstrap-server $KAFKA_BOOTSTRAP \
    --create \
    --if-not-exists \
    --topic feature-store \
    --partitions 3 \
    --replication-factor 1 \
    --config cleanup.policy=compact \
    --config min.cleanable.dirty.ratio=0.01 \
    --config segment.ms=100
echo "  feature-store created."

# Create flink-metrics topic (for pipeline observability)
echo "Creating flink-metrics topic..."
kafka-topics --bootstrap-server $KAFKA_BOOTSTRAP \
    --create \
    --if-not-exists \
    --topic flink-metrics \
    --partitions 1 \
    --replication-factor 1
echo "  flink-metrics created."

echo ""
echo "======================================"
echo "Topic Summary:"
kafka-topics --bootstrap-server $KAFKA_BOOTSTRAP --list
echo "======================================"
echo "Topic creation complete!"
