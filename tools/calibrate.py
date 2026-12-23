"""Eşikleri normal trafikten kalibre eder.

Sabit zamanlı (fixed) modda çalışmış 'normal' senaryo koşularının output/*/raw.csv dosyalarını okur,
her kavşak için 30 sn'lik kayan ortalama kuyruk uzunluğunu hesaplar ve:
  medium_threshold = 90. yüzdelik (normal trafiğin en yoğun %10u)
  high_threshold   = 99. yüzdelik (normal trafikte neredeyse hiç görülmeyen seviye)
önerir. --write ile config/control.json'a yazar.
Kullanım: python3 tools/calibrate.py [--write]
"""
import csv
import json
import sys
from collections import defaultdict, deque
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import trafficlib as tl  # noqa: E402


def pct(vals, p):
    vals = sorted(vals)
    return vals[min(int(len(vals) * p / 100), len(vals) - 1)]


def main():
    cfg = tl.load_control()
    out_root = tl.ROOT / cfg["sim"]["output_dir"]
    values = []
    files = [d / "raw.csv" for d in out_root.glob("normal_s*_fixed_*") if (d / "raw.csv").exists()]
    if not files:
        sys.exit("Önce normal senaryoyu fixed modda çalıştır: python3 bridge/sumo_bridge.py --scenario normal --seed 1 --mode fixed --no-kafka --sim-speed 0")
    for f in files:
        win = defaultdict(deque)
        for r in csv.DictReader(f.open()):
            t, q = float(r["sim_time"]), float(r["queue_len"])
            w = win[r["tls_id"]]
            w.append((t, q))
            while w and w[0][0] <= t - 30:
                w.popleft()
            if t >= 300:  # ısınma süresini atla
                values.append(sum(x for _, x in w) / len(w))
    med, high = round(pct(values, 90), 1), round(pct(values, 99), 1)
    high = max(high, med + 1.0)
    print(f"{len(files)} koşu, {len(values)} pencere. Önerilen eşikler: medium={med}, high={high}")
    if "--write" in sys.argv:
        p = tl.ROOT / "config" / "control.json"
        cfg["decision"]["medium_threshold"] = med
        cfg["decision"]["high_threshold"] = high
        cfg["decision"]["hysteresis"] = round(max((high - med) / 3, 0.5), 1)
        p.write_text(json.dumps(cfg, indent=2, ensure_ascii=False) + "\n")
        print("config/control.json güncellendi")


if __name__ == "__main__":
    main()
