-- Eski ikili gorunumu koru, uc mod icin tam kosulari ayri karsilastir
CREATE OR REPLACE VIEW traffic_db.gold_live_modes AS
SELECT scenario, seed, observation_s, requested, control_mode, count() AS runs,
       avg(wait_s) AS wait_s, avg(travel_s) AS travel_s, avg(stops) AS stops,
       avg(queue) AS queue, avg(speed_mps) AS speed_mps, avg(throughput_vph) AS flow,
       avg(completed) AS completed, avg(unfinished) AS unfinished, avg(not_departed) AS not_departed
FROM traffic_db.gold_run_results
WHERE samples = 3 * observation_s AND control_mode IN ('fixed', 'threshold', 'mappo')
GROUP BY scenario, seed, observation_s, requested, control_mode;

CREATE OR REPLACE VIEW traffic_db.gold_live_comparison AS
SELECT a.scenario AS scenario, a.seed AS seed, a.observation_s AS observation_s,
       a.requested AS requested, b.control_mode AS reference_mode, a.control_mode AS model_mode,
       round(100 * (b.wait_s - a.wait_s) / nullIf(b.wait_s, 0), 2) AS wait_gain_pct,
       round(100 * (b.travel_s - a.travel_s) / nullIf(b.travel_s, 0), 2) AS travel_gain_pct,
       round(100 * (b.stops - a.stops) / nullIf(b.stops, 0), 2) AS stops_gain_pct,
       round(100 * (b.queue - a.queue) / nullIf(b.queue, 0), 2) AS queue_gain_pct,
       round(100 * (a.speed_mps - b.speed_mps) / nullIf(b.speed_mps, 0), 2) AS speed_gain_pct,
       round(100 * (a.flow - b.flow) / nullIf(b.flow, 0), 2) AS flow_gain_pct
FROM traffic_db.gold_live_modes AS a INNER JOIN traffic_db.gold_live_modes AS b
ON a.scenario = b.scenario AND a.seed = b.seed AND a.observation_s = b.observation_s
AND a.requested = b.requested
WHERE (b.control_mode = 'fixed' AND a.control_mode IN ('threshold', 'mappo'))
   OR (b.control_mode = 'threshold' AND a.control_mode = 'mappo');

CREATE OR REPLACE VIEW traffic_db.gold_stream_health AS
SELECT run_id, count() AS samples, 3 * max(sim_time) - count() AS missing_samples,
       round(count() * 1000 / greatest(1, dateDiff('millisecond', min(event_time), max(ingested_at))), 2) AS rows_per_s,
       round(avg(dateDiff('millisecond', event_time, ingested_at)), 2) AS ingest_ms
FROM traffic_db.silver_traffic_clean GROUP BY run_id;
