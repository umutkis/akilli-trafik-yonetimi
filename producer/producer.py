import argparse
import json
import os
import shutil
import sys
import time
import uuid

import traci

from traffic_metrics import junction_metrics
from trip_results import write_results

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
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
CONTROL_MODE = os.getenv("CONTROL_MODE", "fixed")
SIM_END = int(os.getenv("SIM_END_S", "900"))
STEP_DELAY = float(os.getenv("STEP_DELAY_S", "0"))
SUMO_BINARY = os.getenv("SUMO_BINARY", "sumo")
RESULTS_DIR = os.getenv("RESULTS_DIR", "results")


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

    routes = os.path.join(SCENARIO_DIR, f"{args.scenario}_s{args.seed}.rou.xml")
    if not os.path.exists(routes):
        sys.exit(f"Rota dosyasi yok: {routes}. Once generate_routes.py calistir.")

    run_id = str(uuid.uuid4())
    os.makedirs(RESULTS_DIR, exist_ok=True)
    tripinfo = os.path.join(RESULTS_DIR, f"tripinfo_{run_id}.xml")
    send, flush = make_sink()
    command = [
        find_sumo(), "-n", NET, "-a", TLS_ADD, "-r", routes,
        "--seed", str(args.seed), "--no-warnings", "--no-step-log",
        "--tripinfo-output", tripinfo,
        "--tripinfo-output.write-unfinished", "--tripinfo-output.write-undeparted",
    ]
    if SUMO_BINARY.endswith("gui"):
        command += ["--start", "--quit-on-end"]
    traci.start(command)
    controller = None
    try:
        if SINK == "kafka":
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
                    "emit_ts_ms": int(time.time() * 1000),
                    "scenario": args.scenario,
                    "seed": args.seed,
                    "control_mode": CONTROL_MODE,
                    "junction_id": tls_id,
                }
                msg.update(junction_metrics(tls_id))
                send(msg)
            if controller:
                controller.step(sim_time)
            if STEP_DELAY:
                time.sleep(STEP_DELAY)
        flush()
        if controller:
            controller.close()
    finally:
        traci.close()
    if os.path.exists(tripinfo):
        summary = write_results(tripinfo, RESULTS_DIR, run_id, args.scenario, args.seed, CONTROL_MODE)
        print("yolculuk ozeti: " + json.dumps(summary), file=sys.stderr, flush=True)


if __name__ == "__main__":
    main()