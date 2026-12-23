"""Senaryo rota dosyalarını üretir (her senaryo x her seed).

  normal      : rastgele, dengeli arka plan trafiği
  main_surge  : normal + belirli bir zaman aralığında K1 -> K3 yönünde ani talep artışı
  side_inflow : normal + aynı aralıkta K2'nin yan yolundan ana caddeye yüksek katılım

Aynı seed için arka plan trafiği tüm senaryolarda ve iki kontrol modunda (fixed/adaptive) aynıdır,
böylece karşılaştırma adil olur. Parametreler config/control.json -> scenarios, seeds.

Çıktı: sumo/scenarios/base_s<seed>.rou.xml ve sumo/scenarios/<senaryo>.surge.rou.xml
Kullanım: python3 sumo/gen_scenarios.py
"""
import math
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from trafficlib import ROOT, SUMO_HOME, load_control, corridor_info  # noqa: E402
import sumolib  # noqa: E402


def dist(a, b):
    return math.hypot(a[0] - b[0], a[1] - b[1])


def corridor_edges(net, ci):
    aliases = sorted(ci)
    first, mid, last = ci[aliases[0]], ci[aliases[len(aliases) // 2]], ci[aliases[-1]]
    first_tls, last_tls = net.getTLS(first["tls_id"]), net.getTLS(last["tls_id"])
    first_pos = first_tls.getConnections()[0][0].getEdge().getToNode().getCoord()
    last_pos = last_tls.getConnections()[0][0].getEdge().getToNode().getCoord()
    # K1'e ana yönden giren ve K3'ten en uzak noktadan gelen yol
    main_in = [net.getLane(l).getEdge() for l in first["main_lanes"]]
    src = max(main_in, key=lambda e: dist(e.getFromNode().getCoord(), last_pos))
    # K3'ten çıkan ve K1'den en uzağa giden yol
    outs = [c[1].getEdge() for c in last_tls.getConnections()]
    dst = max(outs, key=lambda e: dist(e.getToNode().getCoord(), first_pos))
    side_in = [net.getLane(l).getEdge() for l in mid["side_lanes"]] or main_in
    side_src = side_in[0]
    return src.getID(), dst.getID(), side_src.getID()


def main():
    cfg = load_control()
    net_file = ROOT / cfg["sim"]["net_file"]
    net = sumolib.net.readNet(str(net_file), withPrograms=True)
    ci = corridor_info(net)
    src, dst, side_src = corridor_edges(net, ci)
    print(f"Ana yön akışı: {src} -> {dst}, yan yol akışı: {side_src} -> {dst}")
    out_dir = ROOT / cfg["sim"]["scenario_dir"]
    out_dir.mkdir(parents=True, exist_ok=True)
    end = cfg["sim"]["end_time_s"]
    period = cfg["scenarios"]["normal"]["base_period_s"]

    for seed in cfg["seeds"]:
        base = out_dir / f"base_s{seed}.rou.xml"
        subprocess.run([
            sys.executable, str(Path(SUMO_HOME) / "tools" / "randomTrips.py"),
            "-n", str(net_file), "-o", str(out_dir / f"base_s{seed}.trips.xml"), "-r", str(base),
            "-b", "0", "-e", str(end), "-p", str(period), "--seed", str(seed),
            "--fringe-factor", "5", "--min-distance", "200", "--validate",
            "--prefix", "bg", "--trip-attributes", 'departLane="best" departSpeed="max"',
        ], check=True, stdout=subprocess.DEVNULL)
        print(f"Yazıldı: {base.relative_to(ROOT)}")

    for name, sc in cfg["scenarios"].items():
        path = out_dir / f"{name}.surge.rou.xml"
        lines = ["<routes>"]
        surge = sc.get("surge")
        if surge:
            frm = src if surge["type"] == "main" else side_src
            lines.append(
                f'    <flow id="surge_{name}" from="{frm}" to="{dst}" begin="{surge["begin_s"]}" '
                f'end="{surge["end_s"]}" vehsPerHour="{surge["veh_per_hour"]}" '
                f'departLane="best" departSpeed="max"/>')
        lines.append("</routes>")
        path.write_text("\n".join(lines) + "\n")
        print(f"Yazıldı: {path.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
