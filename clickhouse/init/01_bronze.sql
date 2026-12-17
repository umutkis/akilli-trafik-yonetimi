CREATE TABLE IF NOT EXISTS traffic_db.bronze_traffic_raw
(
    run_id UUID,
    schema_version UInt8,
    scenario LowCardinality(String),
    seed UInt32,
    control_mode LowCardinality(String),
    sim_time Float64,
    emit_ts_ms UInt64,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3),
    junction_id LowCardinality(String),
    phase UInt16,
    program LowCardinality(String),
    vehicle_count UInt32,
    queue_len UInt32,
    waiting_time_s Float64,
    mean_speed_ms Float64,
    occupancy_pct Float64,
    raw_payload String
)
ENGINE = MergeTree()
ORDER BY (run_id, junction_id, sim_time);
