"""Sonuc analizi: sabit zamanli ve adaptif kontrolun karsilastirmasi + uctan uca gecikme olcumu.

Girdi:
  results/runs.csv          tools/summarize.py'nin urettigi kosu basina metrikler (18 kosu)
  ClickHouse 'applied'      gecikme olcumu icin (erisilemezse output/*/control_log.csv kullanilir)

Cikti (results/analysis/):
  ozet_tablo.csv            senaryo x mod: ortalama ve standart sapma (seed'ler uzerinden)
  iyilesme.csv              adaptif modun sabite gore yuzde iyilesmesi (+ iyi, - kotu)
  gecikme.csv               gecikme istatistikleri (ortalama, medyan, p95, maks) asama asama
  tablolar.md               rapora dogrudan yapistirilabilir Markdown tablolar
  *.png                     karsilastirma grafikleri

Kullanim:
  python tools/summarize.py           # once runs.csv uretilir
  python analysis/analyze_results.py
"""
import csv
import json
import os
import re
import urllib.parse
import urllib.request
from io import StringIO
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"
OUT = RESULTS / "analysis"

# (kolon, etiket, dusuk_iyi_mi)
METRICS = [
    ("avg_wait_s", "Ortalama bekleme (s)", True),
    ("avg_travel_time_s", "Ortalama seyahat süresi (s)", True),
    ("avg_time_loss_s", "Ortalama zaman kaybı (s)", True),
    ("avg_stops", "Ortalama duruş sayısı", True),
    ("avg_speed_ms", "Ortalama hız (m/s)", False),
    ("throughput_veh", "Throughput (tamamlanan araç)", False),
]
MODE_LABEL = {"fixed": "Sabit zamanlı", "adaptive": "Adaptif"}
MODE_COLOR = {"fixed": "#8c8c8c", "adaptive": "#2b7bba"}
RUN_RE = re.compile(r"^(?P<scenario>.+)_s(?P<seed>\d+)_(?P<mode>fixed|adaptive)_\d{10}$")


def load_env():
    env = ROOT / ".env"
    if env.exists():
        for line in env.read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.strip().startswith("#"):
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


# ---------------------------------------------------------------- trafik metrikleri
def load_runs():
    path = RESULTS / "runs.csv"
    if not path.exists():
        raise SystemExit("results/runs.csv yok. Once: python tools/summarize.py")
    df = pd.read_csv(path)
    print(f"{len(df)} kosu okundu ({df['scenario'].nunique()} senaryo, {df['seed'].nunique()} seed)")
    return df


def summary_table(df):
    cols = [m for m, _, _ in METRICS if m in df.columns]
    g = df.groupby(["scenario", "mode"])[cols].agg(["mean", "std"]).round(2)
    g.columns = [f"{m}_{stat}" for m, stat in g.columns]
    g.insert(0, "kosu", df.groupby(["scenario", "mode"]).size())
    return g.reset_index()


def improvement_table(df):
    means = df.groupby(["scenario", "mode"]).mean(numeric_only=True)
    rows = []
    for sc in sorted(df["scenario"].unique()):
        if (sc, "fixed") not in means.index or (sc, "adaptive") not in means.index:
            continue
        fx, ad = means.loc[(sc, "fixed")], means.loc[(sc, "adaptive")]
        row = {"scenario": sc}
        for m, _, lower_better in METRICS:
            if m in means.columns and fx[m]:
                change = (ad[m] - fx[m]) / fx[m] * 100
                row[m] = round(-change if lower_better else change, 1)
        rows.append(row)
    return pd.DataFrame(rows)


def plot_metric_bars(df):
    scen = sorted(df["scenario"].unique())
    for m, label, _ in METRICS:
        if m not in df.columns:
            continue
        stats = df.groupby(["scenario", "mode"])[m].agg(["mean", "std"])
        fig, ax = plt.subplots(figsize=(7, 4))
        width = 0.38
        for i, mode in enumerate(["fixed", "adaptive"]):
            mean = [stats["mean"].get((s, mode), 0) for s in scen]
            std = [stats["std"].get((s, mode), 0) for s in scen]
            ax.bar([x + i * width for x in range(len(scen))], mean, width, yerr=std, capsize=4,
                   label=MODE_LABEL[mode], color=MODE_COLOR[mode])
        ax.set_xticks([x + width / 2 for x in range(len(scen))])
        ax.set_xticklabels(scen)
        ax.set_ylabel(label)
        ax.set_title(f"{label} — seed ortalaması ± std")
        ax.legend(frameon=False)
        ax.spines[["top", "right"]].set_visible(False)
        fig.tight_layout()
        fig.savefig(OUT / f"karsilastirma_{m}.png", dpi=150)
        plt.close(fig)


def plot_improvement(imp):
    if imp.empty:
        return
    metrics = [(m, l) for m, l, _ in METRICS if m in imp.columns]
    fig, ax = plt.subplots(figsize=(8, 4))
    width = 0.8 / len(imp)
    for i, (_, row) in enumerate(imp.iterrows()):
        vals = [row[m] for m, _ in metrics]
        ax.bar([x + i * width for x in range(len(metrics))], vals, width, label=row["scenario"])
    ax.axhline(0, color="black", linewidth=0.8)
    ax.set_xticks([x + width * (len(imp) - 1) / 2 for x in range(len(metrics))])
    ax.set_xticklabels([l.split(" (")[0] for _, l in metrics], rotation=20, ha="right")
    ax.set_ylabel("Adaptif iyileşme (%)")
    ax.set_title("Adaptif kontrolün sabit zamanlıya göre iyileşmesi (+ daha iyi)")
    ax.legend(frameon=False)
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(OUT / "iyilesme_yuzde.png", dpi=150)
    plt.close(fig)


# ---------------------------------------------------------------- gecikme olcumu
def clickhouse_query(sql):
    url = "http://{}:{}/?{}".format(
        os.getenv("CLICKHOUSE_HOST", "localhost"), os.getenv("CLICKHOUSE_HTTP_PORT", "8123"),
        urllib.parse.urlencode({"database": os.getenv("CLICKHOUSE_DB", "traffic"),
                                "user": os.getenv("CLICKHOUSE_USER", "traffic"),
                                "password": os.getenv("CLICKHOUSE_PASSWORD", "traffic")}))
    req = urllib.request.Request(url, data=(sql + " FORMAT CSVWithNames").encode())
    with urllib.request.urlopen(req, timeout=10) as r:
        return pd.read_csv(StringIO(r.read().decode()))


def load_latency():
    """Her plan degisikligi icin asama asama gecikme (ms). Once ClickHouse, olmazsa control_log.csv."""
    try:
        df = clickhouse_query(
            "SELECT run_id, tls_id, "
            "decision_wall_ts_ms - src_wall_ts_ms AS olcum_karar_ms, "
            "applied_wall_ts_ms - decision_wall_ts_ms AS karar_uygulama_ms, "
            "applied_wall_ts_ms - src_wall_ts_ms AS uctan_uca_ms FROM applied")
        source = "ClickHouse"
    except Exception as e:  # ClickHouse kapaliysa kosu klasorlerinden oku
        print(f"ClickHouse'a ulasilamadi ({e.__class__.__name__}), output/*/control_log.csv kullaniliyor")
        rows = []
        for log in (ROOT / "output").glob("*/control_log.csv"):
            for r in csv.DictReader(log.open(encoding="utf-8")):
                if r.get("e2e_latency_ms"):
                    rows.append({"run_id": log.parent.name, "tls_id": r["tls"],
                                 "uctan_uca_ms": float(r["e2e_latency_ms"])})
        df = pd.DataFrame(rows)
        source = "control_log.csv"
    if df.empty:
        return df, source
    parts = df["run_id"].str.extract(RUN_RE)
    df = pd.concat([df, parts], axis=1).dropna(subset=["scenario"])
    return df, source


def latency_table(lat):
    stages = [c for c in ["olcum_karar_ms", "karar_uygulama_ms", "uctan_uca_ms"] if c in lat.columns]
    rows = []
    for (sc), g in [("TÜMÜ", lat)] + list(lat.groupby("scenario")):
        for c in stages:
            v = g[c].dropna()
            if v.empty:
                continue
            rows.append({"senaryo": sc, "asama": c, "n": len(v), "ortalama": round(v.mean(), 1),
                         "medyan": round(v.median(), 1), "p95": round(v.quantile(0.95), 1),
                         "maks": round(v.max(), 1)})
    return pd.DataFrame(rows)


def plot_latency(lat):
    scen = sorted(lat["scenario"].unique())
    data = [lat.loc[lat["scenario"] == s, "uctan_uca_ms"].dropna() for s in scen]
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.boxplot(data, showfliers=True)
    ax.set_xticks(range(1, len(scen) + 1))
    ax.set_xticklabels(scen)
    ax.set_ylabel("Uçtan uca gecikme (ms)")
    ax.set_title("Ölçüm → plan uygulanması gecikmesi (adaptif koşular)")
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(OUT / "gecikme_dagilimi.png", dpi=150)
    plt.close(fig)


# ---------------------------------------------------------------- rapor tablolari
def md_table(df):
    cols = list(df.columns)
    lines = ["| " + " | ".join(map(str, cols)) + " |", "|" + "---|" * len(cols)]
    for _, r in df.iterrows():
        lines.append("| " + " | ".join("" if pd.isna(r[c]) else str(r[c]) for c in cols) + " |")
    return "\n".join(lines)


def mean_std_view(df):
    """Rapor icin 'ortalama ± std' bicimli tablo."""
    rows = []
    for (sc, mode), g in df.groupby(["scenario", "mode"]):
        row = {"Senaryo": sc, "Mod": MODE_LABEL.get(mode, mode)}
        for m, label, _ in METRICS:
            if m in g.columns:
                row[label] = f"{g[m].mean():.2f} ± {g[m].std():.2f}"
        rows.append(row)
    return pd.DataFrame(rows)


def main():
    load_env()
    OUT.mkdir(parents=True, exist_ok=True)

    runs = load_runs()
    summ = summary_table(runs)
    imp = improvement_table(runs)
    summ.to_csv(OUT / "ozet_tablo.csv", index=False)
    imp.to_csv(OUT / "iyilesme.csv", index=False)
    plot_metric_bars(runs)
    plot_improvement(imp)

    lat, source = load_latency()
    lat_tab = latency_table(lat) if not lat.empty else pd.DataFrame()
    if not lat_tab.empty:
        lat_tab.to_csv(OUT / "gecikme.csv", index=False)
        plot_latency(lat)

    imp_view = imp.rename(columns={"scenario": "Senaryo", **{m: l for m, l, _ in METRICS}})
    md = ["# Deney sonuçları", "",
          f"{len(runs)} koşu: {runs['scenario'].nunique()} senaryo × 2 mod × {runs['seed'].nunique()} seed.", "",
          "## Senaryo ve moda göre metrikler (ortalama ± standart sapma)", "", md_table(mean_std_view(runs)), "",
          "## Adaptif kontrolün sabit zamanlıya göre iyileşmesi (%)", "",
          "Pozitif değer adaptif modun daha iyi olduğunu gösterir (bekleme, süre ve duruşta azalma; "
          "hız ve throughput'ta artış).", "", md_table(imp_view), ""]
    if not lat_tab.empty:
        md += ["## Uçtan uca gecikme (ms)", "",
               f"Kaynak: {source}. `olcum_karar_ms`: ölçümden karar mesajına (Kafka + Spark penceresi + karar "
               "servisi), `karar_uygulama_ms`: karardan SUMO'da uygulanmasına, `uctan_uca_ms`: toplam "
               "(applied_wall_ts_ms - src_wall_ts_ms).", "", md_table(lat_tab), ""]
    (OUT / "tablolar.md").write_text("\n".join(md), encoding="utf-8")

    print(imp.to_string(index=False) if not imp.empty else "Karsilastirma icin iki mod da gerekli")
    if not lat_tab.empty:
        print(lat_tab[lat_tab["senaryo"] == "TÜMÜ"].to_string(index=False))
    print(f"Ciktilar: {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
