import argparse
import csv
import hashlib
import json
import tempfile
import xml.etree.ElementTree as ET
from collections import defaultdict
from pathlib import Path
from statistics import mean, stdev

import torch

from controller.threshold import ThresholdController
from .config import END, JUNCTIONS, PLANS, ROOT, WINDOW
from .environment import TrafficEnvironment
from .observations import observation
from .train import CONFIG, NEW_FIELDS, SCENARIOS, load, normalize, reward_for

RUNS = ROOT / "mappo/runs"
MODES = ("fixed", "threshold", "mappo")
METRICS = ("wait_s", "travel_s", "stops", "queue", "speed_mps", "throughput_vph")
SEEDS = (2001, 2002, 2003)


def check_seeds(seeds, history):
    used = {42, 43, 44, 101, CONFIG["calibration_seed"]}
    used.update(r["seed"] for h in history for r in h["runs"])
    if (not seeds or len(set(seeds)) != len(seeds) or used.intersection(seeds)
            or any(not 0 <= s <= 2147483647 for s in seeds)):
        raise ValueError("Invalid or overlapping validation seeds")


class Measurements:
    def __init__(self, mode):
        self.mode = mode
        self.controllers = {j: ThresholdController() for j in JUNCTIONS}
        self.samples = defaultdict(list)
        self.windows = []
        self.queue = self.count = self.vehicles = self.speed = 0

    def collect(self, time, j, row):
        self.count += 1
        self.queue += row["queue_len"]
        self.vehicles += row["vehicle_count"]
        self.speed += row["mean_speed_ms"] * row["vehicle_count"]
        if self.mode == "threshold":
            self.samples[j].append(row)
            if time % WINDOW == 0:
                x, y = observation(j, self.samples[j], time)[:2]
                self.windows.append((time, j, x, y))
                self.samples[j].clear()

    def threshold(self, boundary):
        # Sinirdaki pencere ancak sonraki karar icin kullanilabilir
        for end, j, x, y in self.windows:
            if end < boundary:
                self.controllers[j].evaluate(dict(
                    run_id="validation", junction_id=j, control_mode="threshold",
                    window_end_s=end, source_emit_ts_ms=end * 1000,
                    sample_count=WINDOW, x_queue_avg=x, y_queue_avg=y))
        self.windows = [w for w in self.windows if w[0] >= boundary]
        return [PLANS.index(c.pending_plan or c.current_plan)
                for c in self.controllers.values()]

    def feedback(self, applied):
        for j, controller in self.controllers.items():
            if controller.pending:
                result = dict(controller.pending, status="applied", **applied[j])
                if not controller.handle_feedback(result):
                    raise RuntimeError("Invalid plan feedback")


def trip_metrics(path, requested, departed, arrived):
    trips = ET.parse(path).findall("tripinfo")
    if not 0 < len(trips) == arrived <= departed <= requested:
        raise ValueError("Inconsistent trip counts")

    def average(field):
        return mean(float(t.attrib[field]) for t in trips)

    return dict(requested=requested, completed=arrived, unfinished=departed - arrived,
                not_departed=requested - departed, throughput_vph=arrived * 3600 / END,
                wait_s=average("waitingTime"), travel_s=average("duration"),
                stops=average("waitingCount"))


def run(model, stats, scenario, seed, mode):
    measurements = Measurements(mode)
    actions_taken = []
    with tempfile.TemporaryDirectory() as folder:
        output = Path(folder) / "trips.xml"
        env = TrafficEnvironment(trip_output=output, observer=measurements.collect,
                                 extended=model.input_size == len(NEW_FIELDS))
        try:
            local, _, info = env.reset(scenario, seed)
            route = ET.parse(env.route).getroot()
            # Rota dosyasindaki tarih ve gecici dosya yollarini karsilastirma
            route_id = hashlib.sha256(ET.tostring(route)).hexdigest()
            requested = len(route.findall("vehicle"))
            score = 0.0
            arrived = info["completed"]
            while not env.done:
                if mode == "fixed":
                    actions = [0] * len(JUNCTIONS)
                elif mode == "threshold":
                    actions = measurements.threshold(env.time)
                else:
                    obs, _ = normalize(local, stats)
                    actions = model.predict(obs)
                actions_taken.append(actions)
                local, _, _, _, info = env.step(actions)
                score += reward_for(info, stats)
                measurements.feedback(info["applied"])
                arrived += info["completed"]
            active = env.connection.vehicle.getIDCount()
            if env.time != END or measurements.count != END * len(JUNCTIONS):
                raise RuntimeError("Incomplete run")
        finally:
            env.close()

        trips = trip_metrics(output, requested, arrived + active, arrived)
    return dict(scenario=scenario, seed=seed, mode=mode, route_id=route_id,
                reward=score, queue=measurements.queue / measurements.count,
                speed_mps=measurements.speed / measurements.vehicles,
                **trips, actions=actions_taken)


def write_rows(path, rows):
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def compare(rows):
    # Her rotayi kendi referansiyla karsilastir
    pairs = []
    groups = defaultdict(list)
    for row in rows:
        groups[row["scenario"], row["seed"]].append(row)
    for (scenario, seed), group in groups.items():
        modes = {r["mode"]: r for r in group}
        if (len(group) != len(MODES) or set(modes) != set(MODES)
                or len({r["route_id"] for r in group}) != 1):
            raise ValueError("Unmatched runs")
        for ref in MODES[:2]:
            for key in METRICS:
                base, value = modes[ref][key], modes["mappo"][key]
                diff = value - base if key in ("speed_mps", "throughput_vph") else base - value
                pairs.append(dict(scenario=scenario, seed=seed, reference=ref, metric=key,
                                  baseline=base, mappo=value, improvement=100 * diff / base if base else diff,
                                  unit="percent" if base else "absolute"))
    return pairs


def summary(pairs):
    groups = defaultdict(list)
    for p in pairs:
        groups[p["scenario"], p["reference"], p["metric"], p["unit"]].append(p["improvement"])
    return [dict(scenario=s, reference=r, metric=k, unit=u, n=len(values),
                 mean=mean(values), std=stdev(values) if len(values) > 1 else None)
            for (s, r, k, u), values in groups.items()]


@torch.inference_mode()
def evaluate(checkpoint, seeds, folder):
    torch.set_num_threads(1)
    model, stats, history = load(checkpoint)
    check_seeds(seeds, history)
    model.actor.eval()
    model.critic.eval()
    folder.mkdir(parents=True, exist_ok=False)
    meta = dict(checkpoint=str(checkpoint), sha256=hashlib.sha256(checkpoint.read_bytes()).hexdigest(),
                seeds=seeds, updates=len(history), duration=END)
    (folder / "validation.json").write_text(json.dumps(meta, indent=2))
    rows = []
    for scenario in SCENARIOS:
        for seed in seeds:
            for mode in MODES:
                row = run(model, stats, scenario, seed, mode)
                rows.append(row)
                write_rows(folder / "runs.csv", rows)
                print(scenario, seed, mode, row["completed"], round(row["wait_s"], 2), flush=True)
            compare(rows[-3:])
    pairs = compare(rows)
    write_rows(folder / "pairs.csv", pairs)
    write_rows(folder / "summary.csv", summary(pairs))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--checkpoint", type=Path, default=RUNS / "first/update_0010.pt")
    parser.add_argument("--seeds", type=int, nargs="+", default=SEEDS)
    parser.add_argument("--output", type=Path, default=RUNS / "validation_0010")
    args = parser.parse_args()
    evaluate(args.checkpoint, args.seeds, args.output)
