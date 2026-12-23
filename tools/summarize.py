"""Deney sonuçlarını özetler: output/ altındaki her koşunun tripinfo.xml dosyasından trafik metriklerini çıkarır,
aynı senaryo+mod için seed'lerin ortalamasını alır ve sabit zamanlıya göre yüzde değişimi hesaplar.

Çıktılar:
  results/runs.csv        her koşu için metrikler
  results/summary.csv     senaryo x mod ortalamaları (seed'ler üzerinden)
  results/comparison.csv  adaptive'in fixed'e göre yüzde değişimi
  results/*.png           karşılaştırma grafikleri (matplotlib kuruluysa)
Kullanım: python3 tools/summarize.py
"""
import csv
import json
import statistics as st
import sys
import xml.etree.ElementTree as ET
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import trafficlib as tl  # noqa: E402

METRICS = ["throughput_veh", "avg_wait_s", "avg_travel_time_s", "avg_time_loss_s", "avg_speed_ms",
           "avg_stops", "e2e_latency_ms", "records_per_s", "plan_changes"]
LOWER_IS_BETTER = {"avg_wait_s", "avg_travel_time_s", "avg_time_loss_s", "avg_stops", "e2e_latency_ms"}


def run_metrics(run_dir):
    info = json.loads((run_dir / "run_info.json").read_text())
    trips = [t for t in ET.parse(run_dir / "tripinfo.xml").getroot().iter("tripinfo")
             if float(t.get("arrival", -1)) >= 0]
    def mean(vals):
        vals = list(vals)
        return round(st.mean(vals), 3) if vals else None
    lat = []
    changes = 0
    log = run_dir / "control_log.csv"
    if log.exists():
        for row in csv.DictReader(log.open()):
            changes += 1
            if row["e2e_latency_ms"]:
                lat.append(float(row["e2e_latency_ms"]))
    return {
        "run_id": info["run_id"], "scenario": info["scenario"], "seed": info["seed"], "mode": info["mode"],
        "throughput_veh": len(trips),
        "avg_wait_s": mean(float(t.get("waitingTime")) for t in trips),
        "avg_travel_time_s": mean(float(t.get("duration")) for t in trips),
        "avg_time_loss_s": mean(float(t.get("timeLoss")) for t in trips),
        "avg_speed_ms": mean(float(t.get("routeLength")) / max(float(t.get("duration")), 1) for t in trips),
        "avg_stops": mean(float(t.get("waitingCount")) for t in trips),
        "e2e_latency_ms": round(st.mean(lat), 1) if lat else None,
        "records_per_s": info.get("records_per_s"),
        "plan_changes": changes,
    }


def main():
    out_root = tl.ROOT / tl.load_control()["sim"]["output_dir"]
    latest = {}
    for d in sorted(out_root.iterdir()):
        if (d / "run_info.json").exists() and (d / "tripinfo.xml").exists():
            m = run_metrics(d)
            latest[(m["scenario"], m["seed"], m["mode"])] = m  # aynı koşu tekrarlandıysa en yenisi
    runs = sorted(latest.values(), key=lambda m: (m["scenario"], m["mode"], m["seed"]))
    res = tl.ROOT / "results"
    res.mkdir(exist_ok=True)
    with (res / "runs.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["run_id", "scenario", "seed", "mode"] + METRICS)
        w.writeheader()
        w.writerows(runs)

    groups = defaultdict(list)
    for m in runs:
        groups[(m["scenario"], m["mode"])].append(m)
    summary = {}
    for (sc, mode), ms in groups.items():
        row = {"scenario": sc, "mode": mode, "runs": len(ms)}
        for k in METRICS:
            vals = [m[k] for m in ms if m[k] is not None]
            row[k] = round(st.mean(vals), 2) if vals else None
        summary[(sc, mode)] = row
    with (res / "summary.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["scenario", "mode", "runs"] + METRICS)
        w.writeheader()
        w.writerows(sorted(summary.values(), key=lambda r: (r["scenario"], r["mode"])))

    comp = []
    for sc in sorted({s for s, _ in summary}):
        fx, ad = summary.get((sc, "fixed")), summary.get((sc, "adaptive"))
        if not fx or not ad:
            continue
        row = {"scenario": sc}
        for k in ["throughput_veh", "avg_wait_s", "avg_travel_time_s", "avg_time_loss_s", "avg_speed_ms", "avg_stops"]:
            if fx[k]:
                change = (ad[k] - fx[k]) / fx[k] * 100
                row[f"{k}_change_pct"] = round(change, 1)
                row[f"{k}_improvement_pct"] = round(-change if k in LOWER_IS_BETTER else change, 1)
        comp.append(row)
    if comp:
        with (res / "comparison.csv").open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(comp[0].keys()))
            w.writeheader()
            w.writerows(comp)

    print(f"{len(runs)} koşu özetlendi -> results/")
    for r in sorted(summary.values(), key=lambda r: (r["scenario"], r["mode"])):
        print(f"  {r['scenario']:<12} {r['mode']:<9} n={r['runs']}  bekleme={r['avg_wait_s']}s  "
              f"seyahat={r['avg_travel_time_s']}s  throughput={r['throughput_veh']}  duruş={r['avg_stops']}")
    for c in comp:
        print(f"  {c['scenario']:<12} adaptive iyileşme: bekleme %{c.get('avg_wait_s_improvement_pct')}, "
              f"seyahat %{c.get('avg_travel_time_s_improvement_pct')}")

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib yok, grafik atlandı (pip install matplotlib)")
        return
    scen = sorted({s for s, _ in summary})
    for k, label in [("avg_wait_s", "Ortalama bekleme (s)"), ("avg_travel_time_s", "Ortalama seyahat süresi (s)"),
                     ("avg_stops", "Ortalama duruş sayısı"), ("throughput_veh", "Tamamlanan yolculuk (araç)")]:
        fig, ax = plt.subplots(figsize=(7, 4))
        x = range(len(scen))
        for i, mode in enumerate(["fixed", "adaptive"]):
            vals = [(summary.get((s, mode)) or {}).get(k) or 0 for s in scen]
            ax.bar([p + i * 0.38 for p in x], vals, width=0.38, label="Sabit zamanlı" if mode == "fixed" else "Adaptif")
        ax.set_xticks([p + 0.19 for p in x])
        ax.set_xticklabels(scen)
        ax.set_ylabel(label)
        ax.legend()
        ax.spines[["top", "right"]].set_visible(False)
        fig.tight_layout()
        fig.savefig(res / f"{k}.png", dpi=150)
        plt.close(fig)
    print("Grafikler: results/*.png")


if __name__ == "__main__":
    main()
