import argparse
import json
import os
import shutil
import sys
import time
import uuid
import subprocess
import tempfile
from pathlib import Path

import traci

from traffic_metrics import junction_metrics

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

NET = os.getenv("NET_FILE", "sumo_network/hewlett.net.xml")
TLS_ADD = os.getenv("TLS_ADD_FILE", "sumo_network/tls_fixed.add.xml")
SCENARIO_DIR = os.getenv("SCENARIO_OUT_DIR", "sumo_network/scenarios")
TLS_IDS = os.getenv(
    "TLS_IDS",
    "cluster_14337420202_261369056,"
    "joinedS_14337420223_cluster_14337420234_261369058,"
    "cluster_14337420261_261397253",
).split(",")
SINK = os.getenv("PRODUCER_SINK", "console")
TOPIC = os.getenv("KAFKA_TOPIC_TRAFFIC_RAW", "traffic.raw")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:29092")
CONTROL_MODE = os.getenv("CONTROL_MODE", "fixed")
SIM_END = int(os.getenv("SIM_END_S", "900"))
STEP_DELAY = float(os.getenv("STEP_DELAY_S", "0"))
SUMO_BINARY = os.getenv("SUMO_BINARY", "sumo")


def find_sumo():
    path = shutil.which(SUMO_BINARY)
    if path:
        return path
    return os.path.join(os.getenv("SUMO_HOME", ""), "bin", SUMO_BINARY + ".exe")


def make_sink():
    if SINK == "kafka":
        from kafka import KafkaProducer

        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP,
            value_serializer=lambda m: json.dumps(m).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8"),
        )
        return (
            lambda msg: producer.send(TOPIC, key=f"{msg['run_id']}|{msg['junction_id']}", value=msg),
            producer.flush,
        )
    return (lambda msg: print(json.dumps(msg, ensure_ascii=False))), (lambda: None)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("scenario")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    if CONTROL_MODE not in ("fixed", "threshold", "mappo") or SIM_END <= 0:
        parser.error("Invalid control mode or duration")
    if CONTROL_MODE != "fixed" and SINK != "kafka":
        parser.error("Adaptive modes require PRODUCER_SINK=kafka")
    if CONTROL_MODE == "mappo":
        from mappo.observations import extra_queues, check_lanes
        from mappo.config import JUNCTIONS
        if tuple(TLS_IDS) != JUNCTIONS:
            parser.error("Invalid MAPPO junction order")
    routes = os.path.join(SCENARIO_DIR, f"{args.scenario}_s{args.seed}.rou.xml")
    if not os.path.exists(routes):
        subprocess.run([sys.executable, "-B", "scripts/generate_routes.py", args.scenario,
                        "--seed", str(args.seed)], check=True)

    run_id = str(uuid.uuid4())
    send, flush = make_sink()
    command = [
        find_sumo(), "-n", NET, "-a", TLS_ADD, "-r", routes,
        "--seed", str(args.seed), "--no-warnings", "--no-step-log",
    ]
    if SUMO_BINARY.endswith("gui"):
        command += ["--start", "--quit-on-end"]
    temp = tempfile.TemporaryDirectory()
    output = Path(temp.name) / "trips.xml"
    if SINK == "kafka":
        command += ["--tripinfo-output", str(output), "--tripinfo-output.write-unfinished"]
    traci.start(command)
    controller = None
    try:
        if CONTROL_MODE == "mappo":
            check_lanes(traci.trafficlight, traci.lane.getIDList())
        if SINK == "kafka" and CONTROL_MODE != "fixed":
            from signal_controller import SignalController

            controller = SignalController(BOOTSTRAP, run_id, CONTROL_MODE, TLS_IDS)
        print(f"run_id={run_id} mod={CONTROL_MODE}", file=sys.stderr, flush=True)
        for _ in range(SIM_END):
            traci.simulationStep()
            sim_time = traci.simulation.getTime()
            for tls_id in TLS_IDS:
                msg = {
                    "schema_version": 1,
                    "run_id": run_id,
                    "sim_time": sim_time,
                    "sim_end_s": SIM_END,
                    "emit_ts_ms": int(time.time() * 1000),
                    "scenario": args.scenario,
                    "seed": args.seed,
                    "control_mode": CONTROL_MODE,
                    "junction_id": tls_id,
                }
                msg.update(junction_metrics(tls_id))
                if CONTROL_MODE == "mappo":
                    msg["extra"] = extra_queues(tls_id, msg, traci.lane)
                send(msg)
            if controller:
                controller.step(sim_time)
            if STEP_DELAY:
                time.sleep(STEP_DELAY)
        flush()
    finally:
        try:
            if controller:
                controller.close()
        finally:
            traci.close()
    if SINK == "kafka":
        from trips import save_trips
        summary = save_trips(output, routes, os.getenv("RESULTS_DIR", "results"), run_id,
                             args.scenario, args.seed, CONTROL_MODE)
        if os.getenv("IMPORT_TRIPS") == "1":
            from controller.config import Settings
            from controller.decision_logger import DecisionLogger
            DecisionLogger(Settings()).import_run(run_id, SIM_END)
        print(json.dumps(summary), flush=True)
    temp.cleanup()


if __name__ == "__main__":
    main()