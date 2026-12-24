#!/bin/bash
# ClickHouse ilk acilista bu scripti calistirir (docker-entrypoint-initdb.d).
# Kalici tablolar (MergeTree) + Kafka engine tablolari + materialized view'ler.
# Kafka -> ClickHouse aktarimi icin ayri bir sink servisine gerek kalmaz:
# Kafka engine topic'i okur, materialized view satirlari kalici tabloya yazar.
# Topic adlari ve broker adresi ortam degiskenlerinden (.env) gelir.
set -e

DB="${CLICKHOUSE_DB:-traffic}"
BROKER="${KAFKA_BROKER:-kafka:29092}"
T_RAW="${KAFKA_TOPIC_RAW:-traffic.raw}"
T_KPI="${KAFKA_TOPIC_KPI:-traffic.kpi}"
T_DEC="${KAFKA_TOPIC_DECISION:-traffic.decision}"
T_APP="${KAFKA_TOPIC_APPLIED:-traffic.applied}"

KAFKA_COMMON="kafka_broker_list = '${BROKER}', kafka_format = 'JSONEachRow', kafka_skip_broken_messages = 1000, input_format_skip_unknown_fields = 1"

clickhouse client --user "${CLICKHOUSE_USER}" --password "${CLICKHOUSE_PASSWORD}" --multiquery <<EOSQL
CREATE DATABASE IF NOT EXISTS ${DB};

-- ---------- traffic.raw ----------
CREATE TABLE IF NOT EXISTS ${DB}.raw (
    run_id          String,
    msg_id          String,
    tls_id          LowCardinality(String),
    sim_time        Float64,
    wall_ts_ms      Int64,
    queue_len       Int32,
    waiting_time_s  Float64,
    mean_speed_ms   Float64,
    occupancy_pct   Float64,
    vehicle_count   Int32,
    queue_main      Int32,
    queue_side      Int32,
    active_plan     LowCardinality(String),
    mode            LowCardinality(String),
    ingest_ts       DateTime64(3) DEFAULT now64(3)
) ENGINE = MergeTree
ORDER BY (run_id, tls_id, sim_time);

CREATE TABLE IF NOT EXISTS ${DB}.kafka_raw (
    run_id String, msg_id String, tls_id String, sim_time Float64, wall_ts_ms Int64,
    queue_len Int32, waiting_time_s Float64, mean_speed_ms Float64,
    occupancy_pct Float64, vehicle_count Int32,
    queue_main Int32, queue_side Int32, active_plan String, mode String
) ENGINE = Kafka
SETTINGS kafka_topic_list = '${T_RAW}', kafka_group_name = 'clickhouse_raw', ${KAFKA_COMMON};

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_raw TO ${DB}.raw AS
SELECT run_id, msg_id, tls_id, sim_time, wall_ts_ms, queue_len, waiting_time_s,
       mean_speed_ms, occupancy_pct, vehicle_count, queue_main, queue_side, active_plan, mode
FROM ${DB}.kafka_raw;

-- ---------- traffic.kpi (spark-kpi ciktisi) ----------
CREATE TABLE IF NOT EXISTS ${DB}.kpi (
    run_id              String,
    tls_id              LowCardinality(String),
    window_start        Float64,
    window_end          Float64,
    avg_queue           Float64,
    avg_queue_main      Float64,
    avg_queue_side      Float64,
    avg_wait_s          Float64,
    avg_speed_ms        Float64,
    avg_occupancy_pct   Float64,
    msg_count           Int64,
    max_src_wall_ts_ms  Int64,
    ingest_ts           DateTime64(3) DEFAULT now64(3)
) ENGINE = MergeTree
ORDER BY (run_id, tls_id, window_start);

CREATE TABLE IF NOT EXISTS ${DB}.kafka_kpi (
    run_id String, tls_id String, window_start Float64, window_end Float64,
    avg_queue Float64, avg_queue_main Float64, avg_queue_side Float64,
    avg_wait_s Float64, avg_speed_ms Float64,
    avg_occupancy_pct Float64, msg_count Int64, max_src_wall_ts_ms Int64
) ENGINE = Kafka
SETTINGS kafka_topic_list = '${T_KPI}', kafka_group_name = 'clickhouse_kpi', ${KAFKA_COMMON};

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_kpi TO ${DB}.kpi AS
SELECT run_id, tls_id, window_start, window_end, avg_queue, avg_queue_main, avg_queue_side,
       avg_wait_s, avg_speed_ms, avg_occupancy_pct, msg_count, max_src_wall_ts_ms
FROM ${DB}.kafka_kpi;

-- ---------- traffic.decision ----------
CREATE TABLE IF NOT EXISTS ${DB}.decision (
    run_id               String,
    tls_id               LowCardinality(String),
    program_id           String,
    level                LowCardinality(String),
    reason               String,
    src_wall_ts_ms       Int64,
    decision_wall_ts_ms  Int64,
    ingest_ts            DateTime64(3) DEFAULT now64(3)
) ENGINE = MergeTree
ORDER BY (run_id, tls_id, decision_wall_ts_ms);

CREATE TABLE IF NOT EXISTS ${DB}.kafka_decision (
    run_id String, tls_id String, program_id String, level String, reason String,
    src_wall_ts_ms Int64, decision_wall_ts_ms Int64
) ENGINE = Kafka
SETTINGS kafka_topic_list = '${T_DEC}', kafka_group_name = 'clickhouse_decision', ${KAFKA_COMMON};

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_decision TO ${DB}.decision AS
SELECT run_id, tls_id, program_id, level, reason, src_wall_ts_ms, decision_wall_ts_ms
FROM ${DB}.kafka_decision;

-- ---------- traffic.applied ----------
CREATE TABLE IF NOT EXISTS ${DB}.applied (
    run_id              String,
    tls_id              LowCardinality(String),
    program_id          String,
    previous_program_id String,
    level               LowCardinality(String),
    sim_time            Float64,
    src_wall_ts_ms      Int64,
    decision_wall_ts_ms Int64,
    applied_wall_ts_ms  Int64,
    latency_ms          Int64 MATERIALIZED applied_wall_ts_ms - src_wall_ts_ms,
    ingest_ts           DateTime64(3) DEFAULT now64(3)
) ENGINE = MergeTree
ORDER BY (run_id, tls_id, applied_wall_ts_ms);

CREATE TABLE IF NOT EXISTS ${DB}.kafka_applied (
    run_id String, tls_id String, program_id String, previous_program_id String, level String,
    sim_time Float64, src_wall_ts_ms Int64, decision_wall_ts_ms Int64, applied_wall_ts_ms Int64
) ENGINE = Kafka
SETTINGS kafka_topic_list = '${T_APP}', kafka_group_name = 'clickhouse_applied', ${KAFKA_COMMON};

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_applied TO ${DB}.applied AS
SELECT run_id, tls_id, program_id, previous_program_id, level, sim_time,
       src_wall_ts_ms, decision_wall_ts_ms, applied_wall_ts_ms
FROM ${DB}.kafka_applied;
EOSQL

echo "ClickHouse semasi hazir (${DB})."
