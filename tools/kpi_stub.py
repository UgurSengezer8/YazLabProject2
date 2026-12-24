import json
import sys
from collections import defaultdict, deque
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import trafficlib as tl

WINDOW_S, SLIDE_S = 30, 10

def avg(rows, key):
    return round(sum(float(r.get(key, 0) or 0) for r in rows) / len(rows), 2)

def main():
    from kafka import KafkaConsumer, KafkaProducer
    consumer = KafkaConsumer(tl.TOPIC_RAW, bootstrap_servers=tl.KAFKA_BOOTSTRAP, group_id="kpi-stub",
                             auto_offset_reset="latest", value_deserializer=lambda b: json.loads(b.decode()))
    producer = KafkaProducer(bootstrap_servers=tl.KAFKA_BOOTSTRAP,
                             value_serializer=lambda v: json.dumps(v).encode(), key_serializer=lambda k: k.encode())
    buf = defaultdict(deque)
    last_emit = {}
    print(f"[kpi-stub] {tl.TOPIC_RAW} -> {tl.TOPIC_KPI} ({WINDOW_S}s pencere, {SLIDE_S}s kayma)")
    for msg in consumer:
        r = msg.value
        key = (r["run_id"], r["tls_id"])
        t = float(r["sim_time"])
        q = buf[key]
        q.append(r)
        while q and q[0]["sim_time"] <= t - WINDOW_S:
            q.popleft()
        if t % SLIDE_S == 0 and t >= WINDOW_S and last_emit.get(key) != t:
            last_emit[key] = t
            rows = list(q)
            producer.send(tl.TOPIC_KPI, key=r["tls_id"], value={
                "run_id": r["run_id"], "tls_id": r["tls_id"], "window_start": t - WINDOW_S, "window_end": t,
                "avg_queue": avg(rows, "queue_len"), "avg_queue_main": avg(rows, "queue_main"),
                "avg_queue_side": avg(rows, "queue_side"), "avg_wait_s": avg(rows, "waiting_time_s"),
                "avg_speed_ms": avg(rows, "mean_speed_ms"), "avg_occupancy_pct": avg(rows, "occupancy_pct"),
                "msg_count": len(rows), "max_src_wall_ts_ms": max(x["wall_ts_ms"] for x in rows),
            })

if __name__ == "__main__":
    main()
