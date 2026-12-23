#!/usr/bin/env bash
# Tüm deneyleri çalıştırır: 3 senaryo x 3 seed x 2 mod = 18 koşu, ardından sonuçları özetler.
# Önce: docker compose up -d  (Kafka, Spark, ClickHouse, Grafana) ve karar servisi çalışıyor olmalı.
# Kullanım: bash scripts/run_experiments.sh            (hepsi)
#           SCENARIOS="normal" SEEDS="1" bash scripts/run_experiments.sh   (bir kısmı)
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${PY:-python3}
SCENARIOS=${SCENARIOS:-"normal main_surge side_inflow"}
SEEDS=${SEEDS:-"1 2 3"}
MODES=${MODES:-"fixed adaptive"}

for sc in $SCENARIOS; do
  for seed in $SEEDS; do
    for mode in $MODES; do
      echo "=== $sc / seed $seed / $mode ==="
      $PY bridge/sumo_bridge.py --scenario "$sc" --seed "$seed" --mode "$mode"
    done
  done
done
$PY tools/summarize.py
