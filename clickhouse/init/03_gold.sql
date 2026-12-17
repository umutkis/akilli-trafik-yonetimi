-- Kavşak bazlı performans analizi

CREATE OR REPLACE VIEW traffic_db.gold_junction_metrics AS
SELECT
    run_id,
    scenario,
    seed,
    control_mode,
    junction_id,
    count() AS measurement_count,
    round(avg(vehicle_count), 2) AS avg_vehicle_count,
    max(vehicle_count) AS max_vehicle_count,
    round(avg(queue_len), 2) AS avg_queue_len,
    max(queue_len) AS max_queue_len,
    round(avg(waiting_time_s), 2) AS avg_snapshot_waiting_time_s,
    round(sum(mean_speed_ms * vehicle_count)
        / nullIf(sum(vehicle_count), 0), 2) AS avg_speed_ms,
    round(avg(occupancy_pct), 2) AS avg_occupancy_pct
FROM traffic_db.silver_traffic_clean
GROUP BY
    run_id,
    scenario,
    seed,
    control_mode,
    junction_id;

-- Deney bazlı performans analizi

CREATE OR REPLACE VIEW traffic_db.gold_experiment_metrics AS
SELECT
    run_id,
    scenario,
    seed,
    control_mode,
    uniqExact(junction_id) AS junction_count,
    count() AS measurement_count,
    round(avg(queue_len), 2) AS avg_queue_per_junction,
    max(queue_len) AS max_queue_len,
    round(avg(waiting_time_s), 2) AS avg_snapshot_waiting_time_s,
    round(sum(mean_speed_ms * vehicle_count)
        / nullIf(sum(vehicle_count), 0), 2) AS avg_speed_ms,
    round(avg(occupancy_pct), 2) AS avg_occupancy_pct
FROM traffic_db.silver_traffic_clean
GROUP BY
    run_id,
    scenario,
    seed,
    control_mode;
