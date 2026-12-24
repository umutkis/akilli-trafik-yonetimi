import argparse
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import uuid
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def run_pair(item):
    scenario, seed = item
    # Her yontem ayni rota dosyasini okur
    with tempfile.TemporaryDirectory() as folder:
        env = dict(os.environ, SCENARIO_OUT_DIR=folder, PRODUCER_SINK="kafka")
        args = [scenario, "--seed", str(seed)]
        subprocess.run([sys.executable, "-B", "scripts/generate_routes.py", *args],
                       env=env, check=True, stdout=subprocess.DEVNULL)
        path = Path(folder) / f"{scenario}_s{seed}.rou.xml"
        route = hashlib.sha256(ET.tostring(ET.parse(path).getroot())).hexdigest()
        for mode in modes:
            env["CONTROL_MODE"] = mode
            proc = subprocess.run([sys.executable, "-B", "producer/producer.py", *args],
                                  env=env, text=True, stdout=subprocess.PIPE, check=True)
            data = json.loads(proc.stdout.splitlines()[-1])
            data["route_id"] = route
            data["issues"] = [s for s in proc.stdout.splitlines()
                              if "fallback" in s or "timeout" in s or "failed" in s]
            print(scenario, seed, mode, data["run_id"], data["issues"], flush=True)
            yield data


def execute(item):
    return list(run_pair(item))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--seeds", type=int, nargs="+", default=[4101, 4102, 4103])
    parser.add_argument("--mappo", action="store_true")
    parser.add_argument("--workers", type=int, default=1)
    opts = parser.parse_args()
    modes = ["fixed", "threshold"] + (["mappo"] if opts.mappo else [])
    jobs = [(scenario, seed) for scenario in ("normal", "surge", "side_heavy")
            for seed in opts.seeds]
    dest = Path(os.getenv("RESULTS_DIR", "results"))
    dest.mkdir(parents=True, exist_ok=True)
    manifest = dest / f"experiment_{uuid.uuid4()}.jsonl"
    print(manifest, flush=True)
    with manifest.open("x") as handle, ThreadPoolExecutor(opts.workers) as pool:
        for group in pool.map(execute, jobs):
            for row in group:
                handle.write(json.dumps(row) + "\n")
            handle.flush()
