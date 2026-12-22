-- Karar ve SUMO yaniti ayni karar kimligi ile eslesir
CREATE TABLE IF NOT EXISTS traffic_db.signal_decisions
(
    run_id UUID,
    junction_id String,
    decision_id UUID,
    window_end_s Float64,
    source_emit_ts_ms Int64,
    decided_ts_ms Int64,
    plan_id LowCardinality(String),
    reason String,
    status LowCardinality(String),
    status_detail String DEFAULT '',
    actual_plan_id Nullable(String),
    applied_ts_ms Nullable(Int64),
    applied_sim_s Nullable(Float64),
    recorded_at DateTime64(6, 'UTC') DEFAULT now64(6)
)
ENGINE = ReplacingMergeTree(recorded_at)
ORDER BY (run_id, junction_id, decision_id, status);

-- Gecikme sadece basariyla uygulanan kararlardan hesaplanir
CREATE OR REPLACE VIEW traffic_db.gold_signal_latency AS
SELECT run_id, count() AS applied_count,
    avg(applied_ts_ms - source_emit_ts_ms) AS avg_latency_ms,
    quantileExact(0.95)(applied_ts_ms - source_emit_ts_ms) AS p95_latency_ms,
    avg(decided_ts_ms - source_emit_ts_ms) AS avg_decision_ms
FROM traffic_db.signal_decisions FINAL
WHERE status = 'applied' AND applied_ts_ms >= decided_ts_ms
    AND decided_ts_ms >= source_emit_ts_ms
GROUP BY run_id;
