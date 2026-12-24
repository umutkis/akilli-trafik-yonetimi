import json
import xml.etree.ElementTree as ET
from pathlib import Path


def save_trips(path, routes, folder, run_id, scenario, seed, mode):
    # Yola cikmayan araclar yalnizca ozette sayilir
    root = Path(folder)
    root.mkdir(parents=True, exist_ok=True)
    requested = len(ET.parse(routes).findall("vehicle"))
    completed = unfinished = 0
    with (root / f"trips_{run_id}.jsonl").open("x") as handle:
        for t in ET.parse(path).iter("tripinfo"):
            depart, arrival = float(t.get("depart")), float(t.get("arrival"))
            if depart < 0:
                continue
            done = arrival >= 0
            completed += int(done)
            unfinished += int(not done)
            row = dict(run_id=run_id, vehicle_id=t.get("id"), depart_s=depart,
                       arrival_s=arrival if done else None,
                       duration_s=float(t.get("duration")) if done else None,
                       waiting_s=float(t.get("waitingTime")),
                       stop_count=int(t.get("waitingCount")), completed=done)
            handle.write(json.dumps(row, allow_nan=False) + "\n")
    if completed + unfinished > requested:
        raise ValueError("Invalid trip count")
    summary = dict(run_id=run_id, scenario=scenario, seed=seed, control_mode=mode,
                   requested=requested, completed=completed, unfinished=unfinished,
                   not_departed=requested - completed - unfinished)
    (root / f"summary_{run_id}.json").write_text(json.dumps(summary))
    return summary
