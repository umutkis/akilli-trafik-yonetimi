import argparse
import json
import os
import shutil
import sys
import time
import uuid

import traci

from traffic_metrics import junction_metrics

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


def find_sumo():
    path = shutil.which("sumo")
    if path:
        return path
    return os.path.join(os.getenv("SUMO_HOME", ""), "bin", "sumo.exe")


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
    send, flush = make_sink()
    traci.start([
        find_sumo(), "-n", NET, "-a", TLS_ADD, "-r", routes,
        "--seed", str(args.seed), "--no-warnings", "--no-step-log",
    ])
    try:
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
        flush()
    finally:
        traci.close()


if __name__ == "__main__":
    main()