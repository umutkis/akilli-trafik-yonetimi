import argparse
import json
import os
import random
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET
from collections import Counter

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


def route_edges(path):
    edges = {}
    for vehicle in ET.parse(path).getroot().iter("vehicle"):
        route = vehicle.find("route")
        if route is not None:
            edges[vehicle.get("id")] = route.get("edges", "").split()
    return edges


def loss_report(trips, routes_path):
    routes = route_edges(routes_path)
    lost = Counter()
    for i, (_, a, b) in enumerate(trips):
        edges = routes.get(f"veh{i}", [])
        if len(edges) < 2 or edges[0] != a or edges[-1] != b:
            lost[(a, b)] += 1
    total_lost = sum(lost.values())
    return {
        "requested": len(trips),
        "routed": len(trips) - total_lost,
        "lost": total_lost,
        "lost_by_pair": [{"from": a, "to": b, "count": n} for (a, b), n in sorted(lost.items())],
    }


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
    report = loss_report(trips, base + ".rou.xml")
    with open(base + ".report.json", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    print(
        f"{args.scenario} seed={args.seed}: istenen={report['requested']} "
        f"rotalanan={report['routed']} kayip={report['lost']} -> {base}.rou.xml"
    )
    for pair in report["lost_by_pair"]:
        print(f"  KAYIP: {pair['from']} -> {pair['to']}: {pair['count']} arac")
    if report["lost"]:
        print("  UYARI: bazi araclar rota bulamadi, ayrintilar " + base + ".report.json")


if __name__ == "__main__":
    main()