import argparse
import csv
import hashlib
import json
import math
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

import torch

from .config import END, GROUPS, JUNCTIONS, NETWORK, PLANS, WINDOW
from .environment import TrafficEnvironment
from .evaluate import RUNS, trip_metrics, write_rows
from .train import FIELDS, NEW_FIELDS, load, normalize, reward_for

# A kavsagina gelen yan yolun son seridi ve gerisindeki iki kesim
APPROACH = ("-24137623#2", "-24137623#9", "-1376113539#8")
CHANGES = {"A_fixed": (0, 0), "A_y": (0, 2), "B_fixed": (1, 0), "C_fixed": (2, 0)}


def sensors():
    network = ET.parse(NETWORK / "hewlett.net.xml")
    signals = ET.parse(NETWORK / "tls_fixed.add.xml")
    rows = []
    for name, j in zip("ABC", JUNCTIONS):
        lanes = {lane: axis for axis, group in GROUPS[j].items() for lane in group}
        programs = {t.get("programID"): t for t in signals.findall(f'tlLogic[@id="{j}"]')}
        seen = set()
        for link in network.findall(f'connection[@tl="{j}"]'):
            lane = link.get("from") + "_" + link.get("fromLane")
            seen.add(lane)
            index = int(link.get("linkIndex"))
            seconds = {}
            for plan in PLANS:
                seconds[plan] = sum(int(p.get("duration")) for p in programs[plan]
                                    if p.get("state")[index] in "Gg")
            axis = lanes.get(lane, "unassigned")
            # Her planda surekli acik kalan baglantiyi ayri goster
            if axis == "unassigned" and len(set(seconds.values())) > 1:
                raise ValueError(f"Missing directional sensor: {lane}")
            delta = seconds["favor_x"] - seconds["favor_y"]
            if (axis == "x" and delta < 0) or (axis == "y" and delta > 0):
                raise ValueError(f"Unexpected phase: {lane}")
            length = network.find(f'.//lane[@id="{lane}"]').get("length")
            rows.append(dict(junction=name, lane=lane, axis=axis, length_m=length,
                             link=index, target=link.get("to"), **seconds))
        if not set(lanes).issubset(seen):
            raise ValueError("Missing lane")
    return rows


class Approach:
    def __init__(self):
        self.samples = []
        self.unassigned = 0

    def collect(self, time, j, row):
        self.unassigned += sum(l["queue_len"] for l in row["lanes"]
                               if l["lane_id"] not in GROUPS[j]["x"] + GROUPS[j]["y"])
        if j != JUNCTIONS[0]:
            return
        import traci
        current = next(l["queue_len"] for l in row["lanes"]
                       if l["lane_id"] == APPROACH[0] + "_0")
        first, second = [traci.edge.getLastStepHaltingNumber(e) for e in APPROACH[1:]]
        self.samples.append((current, first, second))

    def window(self, end):
        # Actor ile ayni bes saniyeyi karsilastir
        rows = self.samples[end - WINDOW:end]
        if len(rows) != WINDOW:
            raise ValueError("Incomplete window")
        return [sum(values) / WINDOW for values in zip(*rows)]


def change(actions, variant):
    result = list(actions)
    if variant != "model":
        index, action = CHANGES[variant]
        result[index] = action
    return result


def decisions(model, stats, local, end, approach):
    obs, _ = normalize(local, stats)
    inputs = torch.tensor(obs)
    probs = model.actor(inputs).probs
    actions = model.predict(obs)
    # Tek bir girdiyi egitim ortalamasina alarak karar duyarliligini olc
    fields = NEW_FIELDS if model.input_size == len(NEW_FIELDS) else FIELDS
    probes = inputs.repeat(len(fields), 1, 1)
    for i in range(len(fields)):
        probes[i, :, i] = 0
    choices = model.actor(probes).probs.argmax(-1)
    rows = []
    for i, j in enumerate("ABC"):
        row = dict(junction=j, window_end=end, action=PLANS[actions[i]])
        row.update(zip(fields, local[i]))
        row.update({"p_" + p: v for p, v in zip(PLANS, probs[i].tolist())})
        row.update({"without_" + f: PLANS[a] for f, a in zip(fields, choices[:, i].tolist())})
        row.update(zip(("short_y", "upstream_1", "upstream_2"),
                       approach.window(end) if i == 0 else ("", "", "")))
        rows.append(row)
    return actions, rows


def replay(model, stats, ref, variant, logs):
    scenario, seed = ref["scenario"], int(ref["seed"])
    expected = json.loads(ref["actions"])
    approach = Approach()
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "trips.xml"
        env = TrafficEnvironment(trip_output=path, observer=approach.collect,
                                 extended=model.input_size == len(NEW_FIELDS))
        try:
            local, _, info = env.reset(scenario, seed)
            route = ET.parse(env.route).getroot()
            if hashlib.sha256(ET.tostring(route)).hexdigest() != ref["route_id"]:
                raise ValueError("Different route")
            routes = [r.get("edges").split() for r in route.iter("route")]
            side = sum(APPROACH[0] in r for r in routes)
            for edges in routes:
                for edge, following in zip(APPROACH[1:], APPROACH):
                    if edge in edges and edges[edges.index(edge) + 1:][:1] != [following]:
                        raise ValueError("Mixed approach traffic")
            completed = info["completed"]
            reward = 0.0
            for recorded in expected:
                if variant == "model":
                    actions, rows = decisions(model, stats, local, info["window_end_s"], approach)
                    if actions != recorded:
                        raise ValueError("Different model decision")
                    logs.extend(dict(scenario=scenario, seed=seed, **row) for row in rows)
                else:
                    # Diger iki kavsagin kayitli planlarini aynen koru
                    actions = change(recorded, variant)
                local, _, _, _, info = env.step(actions)
                completed += info["completed"]
                reward += reward_for(info, stats)
            if not env.done or len(approach.samples) != END:
                raise RuntimeError("Incomplete replay")
            active = env.connection.vehicle.getIDCount()
        finally:
            env.close()
        trips = trip_metrics(path, len(routes), completed + active, completed)
        if variant == "model" and any(not math.isclose(value, float(ref[key]))
                                      for key, value in trips.items()):
            raise ValueError("Different trip results")
        side_ids = {v.get("id") for v in route.findall("vehicle")
                    if APPROACH[0] in v.find("route").get("edges").split()}
        side_done = sum(t.get("id") in side_ids for t in ET.parse(path).iter("tripinfo"))
    near, first, second = [sum(col) / END for col in zip(*approach.samples)]
    return dict(scenario=scenario, seed=seed, variant=variant, side_requested=side,
                side_completed=side_done, short_y=near, upstream_1=first, upstream_2=second,
                unassigned_s=approach.unassigned, reward=reward, **trips)


@torch.inference_mode()
def diagnose(validation, output):
    torch.set_num_threads(1)
    meta = json.loads((validation / "validation.json").read_text())
    path = Path(meta["checkpoint"])
    if hashlib.sha256(path.read_bytes()).hexdigest() != meta["sha256"]:
        raise ValueError("Different checkpoint")
    model, stats, _ = load(path)
    model.actor.eval()
    with (validation / "runs.csv").open() as handle:
        refs = [r for r in csv.DictReader(handle) if r["mode"] == "mappo"]
    output.mkdir(parents=True, exist_ok=False)
    write_rows(output / "sensors.csv", sensors())
    logs, runs = [], []
    for variant in ("model", *CHANGES):
        for ref in refs:
            if variant != "model" and ref["scenario"] != "side_heavy":
                continue
            run = replay(model, stats, ref, variant, logs)
            runs.append(run)
            write_rows(output / "decisions.csv", logs)
            write_rows(output / "runs.csv", runs)
            print(variant, ref["scenario"], ref["seed"], run["completed"], flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--validation", type=Path, default=RUNS / "validation_0010")
    parser.add_argument("--output", type=Path, default=RUNS / "diagnosis_0010")
    args = parser.parse_args()
    diagnose(args.validation, args.output)
