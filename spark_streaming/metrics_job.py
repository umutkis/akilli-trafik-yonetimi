import json
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
RAW_TOPIC = os.getenv("KAFKA_TOPIC_TRAFFIC_RAW", "traffic.raw")
METRICS_TOPIC = os.getenv("KAFKA_TOPIC_TRAFFIC_METRICS", "traffic.metrics")
WINDOW_S = int(os.getenv("WINDOW_S", "5"))
STEP_S = float(os.getenv("SUMO_STEP_LENGTH", "1.0"))
CHECKPOINT = os.getenv("METRICS_CHECKPOINT", "/opt/checkpoints/metrics")
LANE_GROUPS = os.getenv("LANE_GROUPS_FILE", "/opt/app/lane_groups.json")

EXPECTED = int(round(WINDOW_S / STEP_S))
SCHEMA = (
    "schema_version INT, run_id STRING, sim_time DOUBLE, emit_ts_ms LONG, "
    "control_mode STRING, junction_id STRING, vehicle_count INT, queue_len INT, "
    "waiting_time_s DOUBLE, mean_speed_ms DOUBLE, occupancy_pct DOUBLE, "
    "lanes ARRAY<STRUCT<lane_id: STRING, vehicle_count: INT, queue_len: INT>>"
)

with open(LANE_GROUPS, encoding="utf-8") as handle:
    GROUPS = json.load(handle)

pending = {}
published = set()


def group_queue(sample, lane_ids):
    return sum(lane["queue_len"] for lane in sample["lanes"] if lane["lane_id"] in lane_ids)


def summarize(key, samples):
    run_id, junction_id, window_end = key
    ordered = [samples[t] for t in sorted(samples)]
    count = len(ordered)
    vehicles = sum(s["vehicle_count"] for s in ordered)
    group = GROUPS.get(junction_id, {"x": [], "y": []})

    def average(values):
        return round(sum(values) / count, 2)

    return {
        "run_id": run_id,
        "junction_id": junction_id,
        "control_mode": ordered[-1]["control_mode"],
        "window_end_s": window_end,
        "source_emit_ts_ms": ordered[-1]["emit_ts_ms"],
        "sample_count": count,
        "queue_avg": average([s["queue_len"] for s in ordered]),
        "wait_snapshot_avg_s": average([s["waiting_time_s"] for s in ordered]),
        "speed_avg_mps": round(sum(s["mean_speed_ms"] * s["vehicle_count"] for s in ordered) / vehicles, 2)
        if vehicles else 0.0,
        "occupancy_avg_pct": average([s["occupancy_pct"] for s in ordered]),
        "x_queue_avg": average([group_queue(s, group["x"]) for s in ordered]),
        "y_queue_avg": average([group_queue(s, group["y"]) for s in ordered]),
    }


def collect_ready(rows):
    ready = []
    latest = {}
    for row in rows:
        key = (row["run_id"], row["junction_id"], row["window_end_s"])
        owner = key[:2]
        latest[owner] = max(latest.get(owner, 0), key[2])
        if key in published:
            continue
        samples = pending.setdefault(key, {})
        for sample in row["samples"]:
            samples[sample["sim_time"]] = sample.asDict(recursive=True)
    for key in sorted(pending, key=lambda k: (k[2], k[1])):
        complete = len(pending[key]) >= EXPECTED
        closed_by_later = latest.get(key[:2], 0) > key[2]
        if complete or closed_by_later:
            ready.append(summarize(key, pending.pop(key)))
            published.add(key)
    return ready


def publish(batch, batch_id):
    results = collect_ready(batch.collect())
    if not results:
        return
    records = [(f"{r['run_id']}|{r['junction_id']}", json.dumps(r)) for r in results]
    (
        batch.sparkSession.createDataFrame(records, "key STRING, value STRING")
        .coalesce(1)
        .write.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("topic", METRICS_TOPIC)
        .save()
    )
    missing = sum(EXPECTED - r["sample_count"] for r in results)
    print(f"batch={batch_id} pencere={len(results)} eksik_ornek={missing}", flush=True)


def main():
    spark = (
        SparkSession.builder.appName("metrics")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    windows = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", RAW_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 5000)
        .load()
        .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("m"))
        .select("m.*")
        .where(
            "schema_version = 1 AND run_id IS NOT NULL AND junction_id IS NOT NULL "
            "AND sim_time IS NOT NULL AND lanes IS NOT NULL"
        )
        .withColumn("window_end_s", (F.ceil(F.col("sim_time") / WINDOW_S) * WINDOW_S).cast("int"))
        .groupBy("run_id", "junction_id", "window_end_s")
        .agg(
            F.collect_set(
                F.struct(
                    "sim_time", "emit_ts_ms", "control_mode", "vehicle_count", "queue_len",
                    "waiting_time_s", "mean_speed_ms", "occupancy_pct", "lanes",
                )
            ).alias("samples")
        )
    )
    (
        windows.writeStream.outputMode("update")
        .foreachBatch(publish)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="1 second")
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()