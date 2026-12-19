import json
import os
import time
import urllib.parse
import urllib.request
import uuid

from pyspark.sql import SparkSession

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC_TRAFFIC_RAW", "traffic.raw")
CH_URL = os.getenv("CLICKHOUSE_URL", "http://clickhouse:8123")
CH_DB = os.getenv("CLICKHOUSE_DB", "traffic_db")
CH_USER = os.getenv("CLICKHOUSE_USER", "traffic_user")
CH_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")
CHECKPOINT = os.getenv("BRONZE_CHECKPOINT", "/opt/checkpoints/bronze")

TEXT_FIELDS = ("scenario", "control_mode", "junction_id", "program")
INT_FIELDS = ("schema_version", "seed", "emit_ts_ms", "phase", "vehicle_count", "queue_len")
FLOAT_FIELDS = ("sim_time", "waiting_time_s", "mean_speed_ms", "occupancy_pct")


def clickhouse(query, body=""):
    request = urllib.request.Request(
        f"{CH_URL}/?{urllib.parse.urlencode({'query': query})}",
        data=body.encode("utf-8"),
        headers={"X-ClickHouse-User": CH_USER, "X-ClickHouse-Key": CH_PASSWORD},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        response.read()


def to_row(raw):
    message = json.loads(raw)
    row = {"run_id": str(uuid.UUID(message["run_id"]))}
    for name in TEXT_FIELDS:
        if not isinstance(message[name], str) or not message[name]:
            raise ValueError(f"gecersiz alan: {name}")
        row[name] = message[name]
    for name in INT_FIELDS:
        if type(message[name]) is not int or message[name] < 0:
            raise ValueError(f"gecersiz alan: {name}")
        row[name] = message[name]
    for name in FLOAT_FIELDS:
        if type(message[name]) not in (int, float) or not 0 <= message[name] < float("inf"):
            raise ValueError(f"gecersiz alan: {name}")
        row[name] = message[name]
    if row["schema_version"] != 1:
        raise ValueError("desteklenmeyen schema_version")
    row["raw_payload"] = raw
    return row


def write_batch(batch, batch_id):
    valid, invalid = [], []
    for record in batch.collect():
        raw = record["raw"] or ""
        try:
            valid.append(to_row(raw))
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            invalid.append({"error": repr(error), "raw_payload": raw})
    for table, rows in (("bronze_traffic_raw", valid), ("invalid_messages", invalid)):
        if rows:
            body = "\n".join(json.dumps(row) for row in rows)
            clickhouse(f"INSERT INTO {CH_DB}.{table} FORMAT JSONEachRow", body)
    print(f"batch={batch_id} gecerli={len(valid)} gecersiz={len(invalid)}", flush=True)


def wait_for_clickhouse():
    for _ in range(60):
        try:
            clickhouse(
                f"CREATE TABLE IF NOT EXISTS {CH_DB}.invalid_messages "
                "(received_at DateTime64(3, 'UTC') DEFAULT now64(3), error String, raw_payload String) "
                "ENGINE = MergeTree() ORDER BY received_at"
            )
            return
        except OSError:
            time.sleep(2)
    raise RuntimeError("ClickHouse'a baglanilamadi")


def main():
    wait_for_clickhouse()
    spark = SparkSession.builder.appName("bronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 5000)
        .load()
        .selectExpr("CAST(value AS STRING) AS raw")
    )
    (
        stream.writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="2 seconds")
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()