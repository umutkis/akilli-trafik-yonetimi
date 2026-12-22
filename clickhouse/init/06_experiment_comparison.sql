-- Arac ve kavsak olcumlerini birlestirmeden once ayri ozetle
CREATE OR REPLACE VIEW traffic_db.gold_run_results AS
SELECT r.run_id AS run_id, r.scenario AS scenario, r.seed AS seed,
    r.control_mode AS control_mode, r.observation_s AS observation_s,
    r.requested AS requested, r.completed AS completed,
    r.unfinished AS unfinished, r.not_departed AS not_departed,
    r.completed * 3600.0 / nullIf(r.observation_s, 0) AS throughput_vph,
    t.wait_s AS wait_s, t.travel_s AS travel_s, t.stops AS stops,
    q.queue AS queue, q.speed_mps AS speed_mps, q.samples AS samples
FROM (SELECT * FROM traffic_db.run_summary FINAL) AS r
LEFT JOIN (
    SELECT run_id, avgOrNull(waiting_s) AS wait_s,
        avgOrNull(duration_s) AS travel_s, avgOrNull(stop_count) AS stops
    FROM traffic_db.trip_results FINAL WHERE completed GROUP BY run_id
) AS t ON r.run_id = t.run_id
LEFT JOIN (
    SELECT run_id, avgOrNull(queue_len) AS queue, count() AS samples,
        sum(mean_speed_ms * vehicle_count) / nullIf(sum(vehicle_count), 0) AS speed_mps
    FROM traffic_db.silver_traffic_clean GROUP BY run_id
) AS q ON r.run_id = q.run_id;

-- Tekrar kosularini once ayni seed ve mod icinde ortala
CREATE OR REPLACE VIEW traffic_db.gold_experiment_comparison AS
WITH modes AS (
    SELECT scenario, seed, observation_s, requested, control_mode,
        count() AS runs, avg(wait_s) AS wait_s, avg(travel_s) AS travel_s,
        avg(stops) AS stops, avg(queue) AS queue, avg(speed_mps) AS speed,
        avg(throughput_vph) AS flow
    FROM traffic_db.gold_run_results
    WHERE control_mode IN ('fixed', 'threshold') AND samples > 0
    GROUP BY scenario, seed, observation_s, requested, control_mode
)
SELECT f.scenario AS scenario, f.seed AS seed, f.observation_s AS observation_s,
    f.requested AS requested, f.runs AS fixed_runs, a.runs AS threshold_runs,
    f.wait_s AS fixed_wait_s, a.wait_s AS threshold_wait_s,
    round(100 * (f.wait_s - a.wait_s) / nullIf(f.wait_s, 0), 2) AS wait_gain_pct,
    round(100 * (f.travel_s - a.travel_s) / nullIf(f.travel_s, 0), 2) AS travel_gain_pct,
    round(100 * (f.stops - a.stops) / nullIf(f.stops, 0), 2) AS stops_gain_pct,
    round(100 * (f.queue - a.queue) / nullIf(f.queue, 0), 2) AS queue_gain_pct,
    round(100 * (a.speed - f.speed) / nullIf(f.speed, 0), 2) AS speed_gain_pct,
    round(100 * (a.flow - f.flow) / nullIf(f.flow, 0), 2) AS throughput_gain_pct
FROM modes AS f INNER JOIN modes AS a
ON f.scenario = a.scenario AND f.seed = a.seed
    AND f.observation_s = a.observation_s AND f.requested = a.requested
WHERE f.control_mode = 'fixed' AND a.control_mode = 'threshold';
