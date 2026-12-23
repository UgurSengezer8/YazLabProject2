"""SUMO <-> Kafka köprüsü (sumo-bridge).

- SUMO'yu TraCI ile adım adım çalıştırır.
- Her `publish_every_s` saniyede bir, her kavşak (K1..K3) için ölçümleri `traffic.raw` topic'ine yazar.
- adaptive modda `traffic.decision` topic'ini dinler, gelen planı traci.trafficlight.setProgram ile uygular
  ve uygulanan her kararı `traffic.applied` topic'ine yazar (uçtan uca gecikme ölçümü için).
- fixed modda kararlar uygulanmaz; tüm koşu boyunca "fixed" planı çalışır.

Örnek:
  python3 bridge/sumo_bridge.py --scenario main_surge --seed 1 --mode adaptive
  python3 bridge/sumo_bridge.py --scenario normal --seed 1 --mode fixed --gui
  python3 bridge/sumo_bridge.py --scenario normal --seed 1 --mode fixed --no-kafka   (Kafka olmadan)
"""
import argparse
import csv
import json
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import trafficlib as tl  # noqa: E402
import sumolib  # noqa: E402
import traci  # noqa: E402


def now_ms():
    return int(time.time() * 1000)


class Bus:
    """Kafka bağlantısı. --no-kafka ile çalışırsa hiçbir şey göndermez/almaz."""

    def __init__(self, enabled, run_id, listen_decisions):
        self.enabled = enabled
        self.run_id = run_id
        self.consumer = None
        if not enabled:
            return
        from kafka import KafkaConsumer, KafkaProducer
        self.producer = KafkaProducer(
            bootstrap_servers=tl.KAFKA_BOOTSTRAP, linger_ms=5,
            value_serializer=lambda v: json.dumps(v).encode(), key_serializer=lambda k: k.encode())
        if listen_decisions:
            self.consumer = KafkaConsumer(
                tl.TOPIC_DECISION, bootstrap_servers=tl.KAFKA_BOOTSTRAP,
                group_id=f"bridge-{run_id}", auto_offset_reset="latest", enable_auto_commit=True,
                value_deserializer=lambda b: json.loads(b.decode()))
            # Partition ataması için bir kez bekle; sonraki mesajları kaçırmayalım
            deadline = time.time() + 10
            while not self.consumer.assignment() and time.time() < deadline:
                self.consumer.poll(timeout_ms=200)

    def send(self, topic, key, value):
        if self.enabled:
            self.producer.send(topic, key=key, value=value)

    def decisions(self):
        if not self.consumer:
            return []
        out = []
        for records in self.consumer.poll(timeout_ms=0).values():
            out.extend(r.value for r in records if r.value.get("run_id") == self.run_id)
        return out

    def close(self):
        if self.enabled:
            self.producer.flush()
            self.producer.close()
            if self.consumer:
                self.consumer.close()


def measure(lanes):
    halting = vehicles = 0
    waiting = speed_sum = occ_sum = 0.0
    for lane in lanes:
        n = traci.lane.getLastStepVehicleNumber(lane)
        vehicles += n
        halting += traci.lane.getLastStepHaltingNumber(lane)
        waiting += traci.lane.getWaitingTime(lane)
        speed_sum += traci.lane.getLastStepMeanSpeed(lane) * max(n, 1)
        occ_sum += traci.lane.getLastStepOccupancy(lane)
    weight = sum(max(traci.lane.getLastStepVehicleNumber(l), 1) for l in lanes) or 1
    return {
        "queue_len": halting,
        "waiting_time_s": round(waiting / vehicles, 2) if vehicles else 0.0,
        "mean_speed_ms": round(speed_sum / weight, 2),
        "occupancy_pct": round(occ_sum / max(len(lanes), 1), 2),
        "vehicle_count": vehicles,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", required=True)
    ap.add_argument("--seed", type=int, required=True)
    ap.add_argument("--mode", choices=["fixed", "adaptive"], required=True)
    ap.add_argument("--gui", action="store_true")
    ap.add_argument("--no-kafka", action="store_true")
    ap.add_argument("--sim-speed", type=float, help="Gerçek zamana göre hız katsayısı (0 = beklemeden)")
    args = ap.parse_args()

    cfg = tl.load_control()
    sim = cfg["sim"]
    speed = sim["sim_speed"] if args.sim_speed is None else args.sim_speed
    run_id = f"{args.scenario}_s{args.seed}_{args.mode}_{datetime.now():%m%d%H%M%S}"
    out_dir = tl.ROOT / sim["output_dir"] / run_id
    out_dir.mkdir(parents=True, exist_ok=True)

    net = sumolib.net.readNet(str(tl.ROOT / sim["net_file"]), withPrograms=True)
    ci = tl.corridor_info(net)
    scen_dir = tl.ROOT / sim["scenario_dir"]
    routes = f"{scen_dir / f'base_s{args.seed}.rou.xml'},{scen_dir / f'{args.scenario}.surge.rou.xml'}"
    cmd = [
        tl.sumo_binary("sumo-gui" if args.gui else "sumo"),
        "-n", str(tl.ROOT / sim["net_file"]), "-a", str(tl.ROOT / sim["tls_programs_file"]),
        "-r", routes, "--seed", str(args.seed), "--end", str(sim["end_time_s"]), "--step-length", "1",
        "--tripinfo-output", str(out_dir / "tripinfo.xml"), "--tripinfo-output.write-unfinished",
        "--summary-output", str(out_dir / "summary.xml"),
        "--time-to-teleport", "300", "--no-step-log", "--no-warnings",
    ]
    if args.gui:
        cmd += ["--start", "--quit-on-end"]
    print(f"[bridge] run_id={run_id}")
    traci.start(cmd)
    bus = Bus(not args.no_kafka, run_id, listen_decisions=(args.mode == "adaptive"))

    active = {}
    for alias, info in ci.items():
        traci.trafficlight.setProgram(info["tls_id"], "fixed")
        active[alias] = "fixed"

    log_f = open(out_dir / "control_log.csv", "w", newline="")
    log = csv.writer(log_f)
    log.writerow(["sim_time", "tls", "from_plan", "to_plan", "level", "e2e_latency_ms"])
    raw_f = open(out_dir / "raw.csv", "w", newline="")
    raw_log = None

    every = sim["publish_every_s"]
    t0 = time.time()
    sent = 0
    msg_seq = 0
    try:
        while traci.simulation.getTime() < sim["end_time_s"]:
            traci.simulationStep()
            t = traci.simulation.getTime()

            if int(t) % every == 0:
                ts = now_ms()
                for alias, info in ci.items():
                    m = measure(info["main_lanes"] + info["side_lanes"])
                    msg_seq += 1
                    msg = {
                        "run_id": run_id, "msg_id": f"{run_id}-{msg_seq}", "tls_id": alias,
                        "sim_time": t, "wall_ts_ms": ts, **m,
                        "queue_main": sum(traci.lane.getLastStepHaltingNumber(l) for l in info["main_lanes"]),
                        "queue_side": sum(traci.lane.getLastStepHaltingNumber(l) for l in info["side_lanes"]),
                        "active_plan": active[alias], "mode": args.mode,
                    }
                    bus.send(tl.TOPIC_RAW, alias, msg)
                    if raw_log is None:
                        raw_log = csv.DictWriter(raw_f, fieldnames=list(msg.keys()))
                        raw_log.writeheader()
                    raw_log.writerow(msg)
                    sent += 1

            for d in bus.decisions():
                alias, plan = d["tls_id"], d["program_id"]
                if alias not in ci or plan == active[alias]:
                    continue
                tls_id = ci[alias]["tls_id"]
                # Plan değişince faz sırası baştan başlamasın: aynı fazdan yeni sürelerle devam et
                phase = traci.trafficlight.getPhase(tls_id)
                traci.trafficlight.setProgram(tls_id, plan)
                traci.trafficlight.setPhase(tls_id, phase)
                applied_ms = now_ms()
                latency = applied_ms - int(d.get("src_wall_ts_ms", applied_ms))
                bus.send(tl.TOPIC_APPLIED, alias, {
                    "run_id": run_id, "tls_id": alias, "program_id": plan, "previous_program_id": active[alias],
                    "level": d.get("level"), "sim_time": t, "src_wall_ts_ms": d.get("src_wall_ts_ms"),
                    "decision_wall_ts_ms": d.get("decision_wall_ts_ms"), "applied_wall_ts_ms": applied_ms,
                    "e2e_latency_ms": latency,
                })
                log.writerow([t, alias, active[alias], plan, d.get("level"), latency])
                print(f"[bridge] t={t:.0f} {alias}: {active[alias]} -> {plan} (gecikme {latency} ms)")
                active[alias] = plan

            if speed > 0:
                lag = t0 + t / speed - time.time()
                if lag > 0:
                    time.sleep(lag)
    finally:
        wall = time.time() - t0
        traci.close()
        bus.close()
        log_f.close()
        raw_f.close()
        info = {"run_id": run_id, "scenario": args.scenario, "seed": args.seed, "mode": args.mode,
                "raw_messages": sent, "wall_s": round(wall, 1),
                "records_per_s": round(sent / wall, 2) if wall else None}
        (out_dir / "run_info.json").write_text(json.dumps(info, indent=2))
        print(f"[bridge] bitti: {info}")


if __name__ == "__main__":
    main()
