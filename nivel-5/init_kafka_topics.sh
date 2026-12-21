#!/bin/bash
set -e
KAFKA="docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
$KAFKA --create --topic taxi-trips --partitions 1 --replication-factor 1 --if-not-exists
$KAFKA --describe --topic taxi-trips
