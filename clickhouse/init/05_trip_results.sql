-- Tekrar yuklenen arac kayitlarini FINAL ile tekillestir
CREATE TABLE IF NOT EXISTS traffic_db.trip_results
(
    run_id UUID,
    vehicle_id String,
    depart_s Float64,
    arrival_s Nullable(Float64),
    duration_s Nullable(Float64),
    waiting_s Float64,
    stop_count UInt32,
    completed Bool,
    loaded_at DateTime64(6, 'UTC') DEFAULT now64(6)
)
ENGINE = ReplacingMergeTree(loaded_at)
ORDER BY (run_id, vehicle_id);

-- Yola cikamayan araclar yalnizca ozet dosyasinda bulunur
CREATE TABLE IF NOT EXISTS traffic_db.run_summary
(
    run_id UUID,
    scenario String,
    seed UInt32,
    control_mode String,
    requested UInt32,
    completed UInt32,
    unfinished UInt32,
    not_departed UInt32,
    observation_s Float64,
    loaded_at DateTime64(6, 'UTC') DEFAULT now64(6)
)
ENGINE = ReplacingMergeTree(loaded_at)
ORDER BY run_id;
