import csv
import os
import sys
from collections import defaultdict

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUNS = os.path.join(ROOT, "results", "runs.csv")
OUT = os.path.join(ROOT, "output")


def mean(xs):
    return sum(xs) / len(xs) if xs else float("nan")


def run_metrics(run_id):
    path = os.path.join(OUT, run_id, "raw.csv")
    q, v = [], []
    with open(path, newline="") as f:
        for row in csv.DictReader(f):
            q.append(float(row["queue_len"]))
            v.append(float(row["mean_speed_ms"]))
    return mean(q), mean(v) * 3.6


def main():
    with open(RUNS, newline="") as f:
        rows = list(csv.DictReader(f))
    if not rows or "run_id" not in rows[0]:
        sys.exit(f"runs.csv sutunlari: {list(rows[0].keys()) if rows else 'bos'}")
    groups = defaultdict(list)
    for r in rows:
        groups[(r["scenario"], r["mode"])].append(run_metrics(r["run_id"]))
    agg = {k: (mean([a for a, _ in v]), mean([b for _, b in v]), len(v)) for k, v in groups.items()}
    lines = ["scenario,mode,n,avg_queue_veh,avg_speed_kmh"]
    for (s, m), (q, sp, n) in sorted(agg.items()):
        lines.append(f"{s},{m},{n},{q:.2f},{sp:.2f}")
    out = os.path.join(ROOT, "results", "queue_speed.csv")
    with open(out, "w") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines))
    for s in sorted({s for s, _ in agg}):
        if (s, "fixed") in agg and (s, "adaptive") in agg:
            qf, sf, _ = agg[(s, "fixed")]
            qa, sa, _ = agg[(s, "adaptive")]
            print(f"{s}: kuyruk degisimi %{(qf - qa) / qf * 100:.1f} iyilesme, hiz degisimi %{(sa - sf) / sf * 100:.1f}")
    print(f"-> {out}")


if __name__ == "__main__":
    main()
