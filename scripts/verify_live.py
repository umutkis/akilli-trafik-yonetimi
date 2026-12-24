import argparse
import csv
import json
import os
import time
import uuid
from collections import defaultdict
from pathlib import Path
from urllib.request import Request, urlopen


def query(sql):
    url = os.getenv("CLICKHOUSE_URL", "http://127.0.0.1:8123")
    req = Request(url, data=(sql + " FORMAT JSONEachRow").encode(),
                  headers={"X-ClickHouse-User": os.getenv("CLICKHOUSE_USER", "traffic_user"),
                           "X-ClickHouse-Key": os.environ["CLICKHOUSE_PASSWORD"]})
    with urlopen(req, timeout=45) as response:
        return [json.loads(line) for line in response]


def verify(manifest, seconds, timeout):
    runs = [json.loads(line) for line in manifest.read_text().splitlines()]
    groups = defaultdict(list)
    modes = {r["control_mode"] for r in runs}
    if modes not in ({"fixed", "threshold"}, {"fixed", "threshold", "mappo"}):
        raise ValueError("Incomplete modes")
    for r in runs:
        groups[r["scenario"], r["seed"]].append(r)
        if r["issues"]:
            raise ValueError(f"Producer warning: {r['run_id']} {r['issues']}")
    seeds = {r["seed"] for r in runs}
    if set(groups) != {(s, seed) for s in ("normal", "surge", "side_heavy") for seed in seeds}:
        raise ValueError("Incomplete scenario set")
    for group in groups.values():
        if (len({r["route_id"] for r in group}) != 1 or len(group) != len(modes)
                or {r["control_mode"] for r in group} != modes):
            raise ValueError("Unmatched routes")
    ids = ",".join(f"'{uuid.UUID(r['run_id'])}'" for r in runs)
    expected = {r["run_id"]: r for r in runs}
    # Spark ve karar yanitlari son veriyi yazana kadar bekle
    sql = f"""SELECT r.* EXCEPT (run_id,samples), r.run_id AS run_id, r.samples AS samples, h.missing_samples, h.rows_per_s, h.ingest_ms,
        l.avg_latency_ms, l.p95_latency_ms, l.avg_decision_ms,
        d.after_end, d.requested_plans, d.applied, d.bad, d.fallback
        FROM traffic_db.gold_run_results r
        INNER JOIN traffic_db.gold_stream_health h USING (run_id)
        LEFT JOIN traffic_db.gold_signal_latency l USING (run_id)
        LEFT JOIN (
            SELECT run_id, countIf(status='requested' AND ceil(window_end_s/80)*80 >= {seconds}) AS after_end,
                countIf(status='requested' AND ceil(window_end_s/80)*80 < {seconds}) AS requested_plans,
                countIf(status='applied') AS applied,
                countIf((status NOT IN ('requested','applied') AND ceil(window_end_s/80)*80 < {seconds}) OR
                        (status='applied' AND (plan_id != actual_plan_id OR
                         modulo(applied_sim_s,80) != 0 OR applied_sim_s < window_end_s))) AS bad,
                countIf(reason='mappo fallback') AS fallback
            FROM traffic_db.signal_decisions FINAL GROUP BY run_id
        ) d USING (run_id)
        WHERE r.run_id IN ({ids}) ORDER BY r.scenario,r.seed,r.control_mode"""
    deadline = time.monotonic() + timeout
    while True:
        rows = query(sql)
        if (len(rows) == len(runs) and all(int(r["samples"]) == seconds * 3
                and int(r["requested_plans"]) == int(r["applied"]) for r in rows)):
            break
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Incomplete stream: {len(rows)}/{len(runs)}")
        time.sleep(3)
    for row in rows:
        item = expected[row["run_id"]]
        if (int(row["bad"]) or int(row["fallback"]) or int(row["missing_samples"])
                or int(row["observation_s"]) != seconds
                or any(row[k] != item[k] for k in ("scenario", "control_mode"))
                or any(int(row[k]) != item[k] for k in
                       ("seed", "requested", "completed", "unfinished", "not_departed"))
                or int(row["completed"]) + int(row["unfinished"]) + int(row["not_departed"]) != item["requested"]
                or (row["control_mode"] == "fixed" and int(row["applied"]))
                or (row["control_mode"] == "mappo" and int(row["applied"]) != 3 * ((seconds - 1) // 80))):
            raise ValueError(f"Inconsistent run: {row}")
        row["route_id"] = item["route_id"]
    dest = manifest.with_suffix(".csv")
    with dest.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(len(rows), "kosu dogrulandi", dest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--seconds", type=int, default=900)
    parser.add_argument("--timeout", type=int, default=90)
    args = parser.parse_args()
    if args.seconds < 1 or args.timeout < 1:
        parser.error("Invalid duration")
    verify(args.manifest, args.seconds, args.timeout)
