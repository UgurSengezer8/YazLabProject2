"""traffic.raw semasinda sahte mesaj ureten test scripti (A'nin koprusu hazir olmadan Spark'i test etmek icin)."""
import json, os, random, time, uuid
from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_RAW", "traffic.raw")
TLS_IDS = os.getenv("FAKE_TLS_IDS", "J1,J2,J3").split(",")
STEP_S = float(os.getenv("FAKE_STEP_S", "1.0"))    # her mesajda sim_time artisi (sn)
SLEEP_S = float(os.getenv("FAKE_SLEEP_S", "0.2"))  # gercek zamanda bekleme

producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, value_serializer=lambda v: json.dumps(v).encode())
run_id, sim_time = f"fake-{uuid.uuid4().hex[:8]}", 0.0
print(f"run_id={run_id} -> {TOPIC} @ {BOOTSTRAP}")
while True:
    for tls in TLS_IDS:
        busy = (sim_time // 120) % 3 == 2 and tls == TLS_IDS[0]  # her 6 dk'nin son 2 dk'si J1 yogun
        q = random.randint(8, 25) if busy else random.randint(0, 8)
        producer.send(TOPIC, key=tls.encode(), value={
            "run_id": run_id, "msg_id": str(uuid.uuid4()), "tls_id": tls, "sim_time": sim_time,
            "wall_ts_ms": int(time.time() * 1000), "queue_len": q,
            "waiting_time_s": round(q * random.uniform(2, 6), 2),
            "mean_speed_ms": round(max(0.5, 13.9 - q * 0.5 + random.uniform(-1, 1)), 2),
            "occupancy_pct": round(min(100.0, q * 3.5 + random.uniform(0, 5)), 2),
            "vehicle_count": q + random.randint(0, 6)})
    sim_time += STEP_S
    time.sleep(SLEEP_S)
