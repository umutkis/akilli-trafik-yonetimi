import argparse
import json
import os
import time
import uuid

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:29092")
RAW_TOPIC = os.getenv("KAFKA_TOPIC_TRAFFIC_RAW", "traffic.raw")
PLANS_TOPIC = os.getenv("KAFKA_TOPIC_SIGNAL_PLANS", "signal.plans")
JUNCTIONS = {
    "A": "cluster_14337420202_261369056",
    "B": "joinedS_14337420223_cluster_14337420234_261369058",
    "C": "cluster_14337420261_261397253",
}


def latest_message():
    consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP, consumer_timeout_ms=3000, enable_auto_commit=False)
    partitions = [TopicPartition(RAW_TOPIC, p) for p in consumer.partitions_for_topic(RAW_TOPIC)]
    consumer.assign(partitions)
    ends = consumer.end_offsets(partitions)
    messages = []
    for partition in partitions:
        if ends[partition] == 0:
            continue
        consumer.assign([partition])
        consumer.seek(partition, ends[partition] - 1)
        messages.append(json.loads(next(consumer).value))
    consumer.close()
    if not messages:
        raise SystemExit("traffic.raw bos, once producer calistir.")
    return max(messages, key=lambda m: m["emit_ts_ms"])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("junction", choices=JUNCTIONS)
    parser.add_argument("plan", choices=("fixed", "favor_x", "favor_y"))
    args = parser.parse_args()

    latest = latest_message()
    command = {
        "decision_id": str(uuid.uuid4()),
        "run_id": latest["run_id"],
        "junction_id": JUNCTIONS[args.junction],
        "window_end_s": int(latest["sim_time"]),
        "source_emit_ts_ms": latest["emit_ts_ms"],
        "decided_ts_ms": int(time.time() * 1000),
        "plan_id": args.plan,
        "reason": "elle test",
    }
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP)
    producer.send(PLANS_TOPIC, json.dumps(command).encode("utf-8"))
    producer.flush()
    print(f"gonderildi: {args.junction} {args.plan} (simulasyon saniyesi {command['window_end_s']})")


if __name__ == "__main__":
    main()