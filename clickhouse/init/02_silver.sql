CREATE OR REPLACE VIEW traffic_db.silver_traffic_clean AS
SELECT
    run_id,
    schema_version,
    scenario,
    seed,
    control_mode,
    sim_time,
    fromUnixTimestamp64Milli(toInt64(emit_ts_ms), 'UTC') AS event_time,
    ingested_at,
    junction_id,
    phase,
    program,
    vehicle_count,
    queue_len,
    waiting_time_s,
    mean_speed_ms,
    occupancy_pct
FROM traffic_db.bronze_traffic_raw
WHERE run_id != toUUID('00000000-0000-0000-0000-000000000000')
    AND schema_version = 1
    AND notEmpty(junction_id)
    AND notEmpty(scenario)
    AND control_mode IN ('fixed', 'threshold', 'mappo')
    AND sim_time >= 0
    AND isFinite(sim_time)
    AND queue_len <= vehicle_count
    AND waiting_time_s >= 0
    AND isFinite(waiting_time_s)
    AND mean_speed_ms >= 0
    AND isFinite(mean_speed_ms)
    AND occupancy_pct BETWEEN 0 AND 100
QUALIFY row_number() OVER (
    PARTITION BY run_id, junction_id, sim_time
    ORDER BY ingested_at DESC, emit_ts_ms DESC, raw_payload DESC
) = 1;
