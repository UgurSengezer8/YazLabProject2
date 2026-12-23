"""Projedeki tüm scriptlerin kullandığı ortak yardımcılar (config okuma, SUMO yolu, Kafka ayarları)."""
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _load_env_file():
    """Repo kökündeki .env dosyasını (varsa) ortam değişkenlerine yükler. Var olan değişkenleri ezmez."""
    env_path = ROOT / ".env"
    if not env_path.exists():
        return
    for line in env_path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


_load_env_file()

SUMO_HOME = os.environ.get("SUMO_HOME", "/usr/share/sumo")
sys.path.append(os.path.join(SUMO_HOME, "tools"))

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_RAW = os.environ.get("KAFKA_TOPIC_RAW", "traffic.raw")
TOPIC_KPI = os.environ.get("KAFKA_TOPIC_KPI", "traffic.kpi")
TOPIC_DECISION = os.environ.get("KAFKA_TOPIC_DECISION", "traffic.decision")
TOPIC_APPLIED = os.environ.get("KAFKA_TOPIC_APPLIED", "traffic.applied")


def load_control():
    with open(ROOT / "config" / "control.json") as f:
        return json.load(f)


def load_intersections():
    """{'K1': '<gerçek TLS id>', ...} döndürür."""
    with open(ROOT / "config" / "intersections.json") as f:
        return json.load(f)


def sumo_binary(name):
    path = os.path.join(SUMO_HOME, "bin", name)
    return path if os.path.exists(path) else name


def _tls_center(tls):
    nodes = {c[0].getEdge().getToNode() for c in tls.getConnections()}
    xs = [n.getCoord()[0] for n in nodes]
    ys = [n.getCoord()[1] for n in nodes]
    return sum(xs) / len(xs), sum(ys) / len(ys)


def is_green(state):
    return ("G" in state or "g" in state) and "y" not in state.lower()


def corridor_info(net):
    """Her kavşak için ana yön (K1->K3 hattı) ve yan yön şeritlerini ve fazlarını bulur.

    Dönen sözlük: {alias: {tls_id, main_lanes, side_lanes, main_phase, side_phase, phases}}
    Bir şeridin yönü, geldiği yolun K1->K3 eksenine açısına göre belirlenir (|cos| >= 0.7 ise ana yön).
    """
    import math
    inter = load_intersections()
    aliases = sorted(inter)
    first = _tls_center(net.getTLS(inter[aliases[0]]))
    last = _tls_center(net.getTLS(inter[aliases[-1]]))
    ax, ay = last[0] - first[0], last[1] - first[1]
    norm = math.hypot(ax, ay) or 1.0
    ax, ay = ax / norm, ay / norm
    info = {}
    for alias in aliases:
        tls = net.getTLS(inter[alias])
        main_lanes, side_lanes = set(), set()
        link_is_main = {}
        for in_lane, _out_lane, link_idx in tls.getConnections():
            edge = in_lane.getEdge()
            fx, fy = edge.getFromNode().getCoord()
            tx, ty = edge.getToNode().getCoord()
            ex, ey = tx - fx, ty - fy
            en = math.hypot(ex, ey) or 1.0
            main = abs((ex * ax + ey * ay) / en) >= 0.7
            link_is_main[link_idx] = main
            (main_lanes if main else side_lanes).add(in_lane.getID())
        side_lanes -= main_lanes
        programs = tls.getPrograms()
        phases = programs[sorted(programs)[0]].getPhases()
        greens = [i for i, p in enumerate(phases) if is_green(p.state)]

        def score(i, want_main):
            s = 0
            for idx, ch in enumerate(phases[i].state):
                if ch in "Gg" and idx in link_is_main:
                    s += 1 if link_is_main[idx] == want_main else -1
            return s

        main_phase = max(greens, key=lambda i: score(i, True))
        side_phase = max([g for g in greens if g != main_phase] or greens, key=lambda i: score(i, False))
        info[alias] = {
            "tls_id": inter[alias], "main_lanes": sorted(main_lanes), "side_lanes": sorted(side_lanes),
            "main_phase": main_phase, "side_phase": side_phase, "phases": phases, "greens": greens,
        }
    return info
