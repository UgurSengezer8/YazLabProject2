"""Karar servisi (decision-service).

`traffic.kpi` topic'inden kavşak göstergelerini (Spark'ın pencere çıktıları) okur, eşik kurallarını
uygular ve gerekirse `traffic.decision` topic'ine yeni plan yazar. Kontrol kararı Spark'ta değil burada verilir.

Kurallar (config/control.json -> decision):
  - Seviye: metric (varsayılan avg_queue) < medium_threshold -> low, < high_threshold -> medium, değilse high
  - Hysteresis: yüksek seviyeden inmek için değerin eşiğin `hysteresis` kadar altına düşmesi gerekir
  - Ardışık pencere: hedef plan `consecutive_windows` pencere üst üste aynı kalmadan geçiş yapılmaz
  - Minimum kontrol aralığı: aynı kavşakta iki plan değişikliği arasında en az `min_control_interval_s` (sim saniyesi)
  - Yön: varsayılan ana yön (main_*); yan yolun kuyruğu ana yönün `direction_ratio` katını aşarsa yan yol (side_*)

Kullanım: python3 decision/decision_service.py
"""
import json
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import trafficlib as tl  # noqa: E402

LEVELS = ["low", "medium", "high"]


def to_seconds(v):
    """window_end sayı (sn veya ms) ya da ISO zaman damgası olabilir; saniyeye çevirir."""
    if isinstance(v, (int, float)):
        return v / 1000.0 if v > 1e10 else float(v)
    s = str(v).replace("Z", "+00:00")
    try:
        return float(s)
    except ValueError:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            from datetime import timezone
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()


class Controller:
    def __init__(self, cfg):
        self.c = cfg
        self.state = {}  # (run_id, tls) -> dict

    def level(self, value, current_level):
        c = self.c
        lvl = "high" if value >= c["high_threshold"] else "medium" if value >= c["medium_threshold"] else "low"
        # Hysteresis: mevcut seviyenin eşiğinin biraz altına düşmeden aşağı inme
        if current_level == "high" and lvl != "high" and value >= c["high_threshold"] - c["hysteresis"]:
            lvl = "high"
        elif current_level == "medium" and lvl == "low" and value >= c["medium_threshold"] - c["hysteresis"]:
            lvl = "medium"
        return lvl

    def on_kpi(self, k):
        key = (k["run_id"], k["tls_id"])
        st = self.state.setdefault(key, {"plan": "fixed", "level": "low", "cand": None, "count": 0,
                                         "last_change": -1e18})
        t = to_seconds(k["window_end"])
        value = float(k.get(self.c["metric"], 0) or 0)
        lvl = self.level(value, st["level"])
        # Yön seçimi de hysteresis'li: mevcut yönden diğerine geçmek için diğer yönün kuyruğu
        # direction_ratio kat daha uzun olmalı (ana <-> yan arasında gidip gelmeyi önler)
        qm = float(k.get("avg_queue_main", 0) or 0)
        qs = float(k.get("avg_queue_side", 0) or 0)
        ratio = self.c.get("direction_ratio", 1.3)
        cur_dir = "side" if st["plan"].startswith("side") else "main"
        if cur_dir == "main":
            direction = "side" if qs > qm * ratio else "main"
        else:
            direction = "main" if qm > qs * ratio else "side"
        target = self.c["level_to_plan"][lvl].format(dir=direction)

        if target == st["plan"]:
            st["cand"], st["count"] = None, 0
            st["level"] = lvl
            return None
        if target == st["cand"]:
            st["count"] += 1
        else:
            st["cand"], st["count"] = target, 1
        if st["count"] < self.c["consecutive_windows"]:
            return None
        if t - st["last_change"] < self.c["min_control_interval_s"]:
            return None
        decision = {
            "run_id": k["run_id"], "tls_id": k["tls_id"], "program_id": target,
            "previous_program_id": st["plan"], "level": lvl, "direction": direction,
            "metric": self.c["metric"], "metric_value": round(value, 2),
            "reason": f"{self.c['metric']}={value:.1f}, {st['count']} ardışık pencere",
            "window_end": k["window_end"], "src_wall_ts_ms": k.get("max_src_wall_ts_ms"),
            "decision_wall_ts_ms": int(time.time() * 1000),
        }
        st.update(plan=target, level=lvl, cand=None, count=0, last_change=t)
        return decision


def main():
    from kafka import KafkaConsumer, KafkaProducer
    cfg = tl.load_control()["decision"]
    ctl = Controller(cfg)
    consumer = KafkaConsumer(
        tl.TOPIC_KPI, bootstrap_servers=tl.KAFKA_BOOTSTRAP, group_id="decision-service",
        auto_offset_reset="latest", value_deserializer=lambda b: json.loads(b.decode()))
    producer = KafkaProducer(bootstrap_servers=tl.KAFKA_BOOTSTRAP,
                             value_serializer=lambda v: json.dumps(v).encode(),
                             key_serializer=lambda k: k.encode())
    print(f"[decision] {tl.TOPIC_KPI} dinleniyor, eşikler: {cfg}")
    for msg in consumer:
        d = ctl.on_kpi(msg.value)
        if d:
            producer.send(tl.TOPIC_DECISION, key=d["tls_id"], value=d)
            producer.flush()
            print(f"[decision] {d['run_id']} {d['tls_id']}: {d['previous_program_id']} -> {d['program_id']} ({d['reason']})")


if __name__ == "__main__":
    main()
