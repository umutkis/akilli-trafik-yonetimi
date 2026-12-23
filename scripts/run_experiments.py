
import argparse
import csv
import os
import re
import shlex
import subprocess
import sys
import time
from datetime import datetime

COMPOSE = shlex.split(os.getenv("COMPOSE_CMD", "docker compose"))
RESULTS = os.getenv("RESULTS_DIR", "results")
SIM_END = int(os.getenv("SIM_END_S", "900"))
DELAY = os.getenv("STEP_DELAY_S", "0.5")
SCENARIOS = os.getenv("EXPERIMENT_SCENARIOS", "normal,surge,side_heavy").split(",")
SEEDS = [int(s) for s in os.getenv("EXPERIMENT_SEEDS", "42,43,44").split(",")]
JUNCTIONS = 3
FLUSH_WAIT_S = int(os.getenv("FLUSH_WAIT_S", "120"))
LOG = os.path.join(RESULTS, "experiments_log.csv")


def compose(*args, env=None, text_in=None):
    return subprocess.run(
        COMPOSE + list(args), input=text_in, env=env, capture_output=True,
        text=True, encoding="utf-8", errors="replace",
    )


def query(sql):
    result = compose(
        "exec", "-T", "clickhouse", "sh", "-c",
        "clickhouse-client --user $CLICKHOUSE_USER --password=$CLICKHOUSE_PASSWORD",
        text_in=sql,
    )
    if result.returncode != 0:
        raise RuntimeError("ClickHouse sorgusu basarisiz")
    return result.stdout.strip()


def already_done(scenario, seed, mode):
    sql = (
        "SELECT count() FROM traffic_db.run_summary FINAL "
        f"WHERE scenario = '{scenario}' AND seed = {seed} AND control_mode = '{mode}'"
    )
    return int(query(sql) or 0) > 0


def wait_for_raw(run_id):
    expected = SIM_END * JUNCTIONS
    deadline = time.time() + FLUSH_WAIT_S
    count = 0
    while time.time() < deadline:
        count = int(query(f"SELECT count() FROM traffic_db.bronze_traffic_raw WHERE run_id = '{run_id}'") or 0)
        if count >= expected:
            break
        time.sleep(5)
    return count, expected


def log_row(row):
    os.makedirs(RESULTS, exist_ok=True)
    new = not os.path.exists(LOG)
    with open(LOG, "a", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        if new:
            writer.writerow(["time", "run_id", "scenario", "seed", "mode", "status", "raw_count"])
        writer.writerow(row)


def run_one(scenario, seed, mode):
    env = {**os.environ, "CONTROL_MODE": mode, "STEP_DELAY_S": DELAY, "SIM_END_S": str(SIM_END)}
    result = compose("--profile", "sim", "run", "--rm", "-T", "producer", scenario, "--seed", str(seed), env=env)
    match = re.search(r"run_id=([0-9a-f]{8}-[0-9a-f-]{27})", result.stdout + result.stderr)
    if result.returncode != 0 or not match:
        return None, "producer_hata", 0
    run_id = match.group(1)
    count, expected = wait_for_raw(run_id)
    if count < expected:
        return run_id, f"eksik_kayit_{count}_{expected}", count
    loaded = compose("exec", "-T", "controller", "python", "main.py", "--import-run", run_id, "--seconds", str(SIM_END))
    if loaded.returncode != 0:
        return run_id, "yukleme_hata", count
    return run_id, "tamam", count


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("fixed", "threshold"))
    parser.add_argument("--force", action="store_true", help="Daha once yapilmis kombinasyonlari da tekrarla")
    args = parser.parse_args()

    total = len(SCENARIOS) * len(SEEDS)
    failed = 0
    index = 0
    for scenario in SCENARIOS:
        for seed in SEEDS:
            index += 1
            label = f"[{index}/{total}] {scenario} seed={seed} mod={args.mode}"
            if not args.force and already_done(scenario, seed, args.mode):
                print(f"{label}: daha once yapilmis, atlandi")
                continue
            started = time.time()
            run_id, status, count = run_one(scenario, seed, args.mode)
            log_row([datetime.now().isoformat(timespec="seconds"), run_id or "", scenario, seed, args.mode, status, count])
            minutes = (time.time() - started) / 60
            print(f"{label}: {status} run_id={run_id} kayit={count} ({minutes:.1f} dk)", flush=True)
            if status != "tamam":
                failed += 1
    print(f"Bitti. Basarisiz: {failed}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()