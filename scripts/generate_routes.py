import argparse
import json
import os
import random
import shutil
import subprocess
import sys

CONFIG = os.getenv("SCENARIO_FILE", "sumo_network/scenarios/scenarios.json")
NET = os.getenv("NET_FILE", "sumo_network/hewlett.net.xml")
OUT_DIR = os.getenv("SCENARIO_OUT_DIR", "sumo_network/scenarios")


def load_scenario(name):
    with open(CONFIG, encoding="utf-8") as f:
        cfg = json.load(f)
    if name not in cfg["scenarios"]:
        sys.exit(f"Bilinmeyen senaryo: {name}. Secenekler: {list(cfg['scenarios'])}")
    return cfg["scenarios"][name], cfg["vehicle_type"]


def make_trips(flows, seed):
    rng = random.Random(seed)
    trips = []
    for flow in flows:
        rate = flow["per_hour"] / 3600
        t = flow["start"]
        while True:
            t += rng.expovariate(rate)
            if t >= flow["end"]:
                break
            trips.append((t, flow["from"], flow["to"]))
    trips.sort()
    return trips


def write_trips(trips, path, vtype):
    with open(path, "w", encoding="utf-8") as f:
        f.write("<routes>\n")
        f.write(f'  <vType id="{vtype}" vClass="{vtype}"/>\n')
        for i, (t, a, b) in enumerate(trips):
            f.write(
                f'  <trip id="veh{i}" type="{vtype}" depart="{t:.2f}" '
                f'from="{a}" to="{b}" departLane="best" departSpeed="max"/>\n'
            )
        f.write("</routes>\n")


def find_duarouter():
    path = shutil.which("duarouter")
    if path:
        return path
    home = os.getenv("SUMO_HOME", "")
    candidate = os.path.join(home, "bin", "duarouter.exe")
    if os.path.exists(candidate):
        return candidate
    sys.exit("duarouter bulunamadi. SUMO_HOME ayarli mi?")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("scenario")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    flows, vtype = load_scenario(args.scenario)
    trips = make_trips(flows, args.seed)
    os.makedirs(OUT_DIR, exist_ok=True)
    base = os.path.join(OUT_DIR, f"{args.scenario}_s{args.seed}")
    write_trips(trips, base + ".trips.xml", vtype)

    subprocess.run(
        [find_duarouter(), "-n", NET, "--route-files", base + ".trips.xml",
         "-o", base + ".rou.xml", "--ignore-errors", "--no-warnings"],
        check=True,
    )
    print(f"{args.scenario} seed={args.seed}: {len(trips)} arac -> {base}.rou.xml")


if __name__ == "__main__":
    main()
