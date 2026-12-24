#!/usr/bin/env bash
cd "$(dirname "$0")/.."
touch .env
add() { grep -q "^$1=" .env || { echo "$1=$2" >> .env; echo "eklendi: $1=$2"; }; }
add KAFKA_TOPIC_RAW traffic.raw
add KAFKA_TOPIC_KPI traffic.kpi
add KAFKA_TOPIC_DECISION traffic.decision
add KAFKA_TOPIC_APPLIED traffic.applied
add KPI_WINDOW "30 seconds"
add KPI_SLIDE "10 seconds"
add KPI_WATERMARK "5 seconds"
add KPI_CONSOLE 0
add BRIDGE_START_DELAY 90
add DEMO_SCENARIO main_surge
echo "Güncel .env:"; cat .env
