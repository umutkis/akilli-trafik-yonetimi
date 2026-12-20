import json
import os
import xml.etree.ElementTree as ET


def read_tripinfo(path, run_id):
    rows = []
    not_departed = 0
    for trip in ET.parse(path).getroot().iter("tripinfo"):
        depart = float(trip.get("depart"))
        if depart < 0:
            not_departed += 1
            continue
        arrival = float(trip.get("arrival"))
        completed = arrival >= 0
        rows.append({
            "run_id": run_id,
            "vehicle_id": trip.get("id"),
            "depart_s": depart,
            "arrival_s": arrival if completed else None,
            "duration_s": float(trip.get("duration")),
            "waiting_s": float(trip.get("waitingTime")),
            "stop_count": int(trip.get("waitingCount")),
            "completed": completed,
        })
    return rows, not_departed


def write_results(tripinfo_path, out_dir, run_id, scenario, seed, control_mode):
    rows, not_departed = read_tripinfo(tripinfo_path, run_id)
    completed = sum(1 for row in rows if row["completed"])
    summary = {
        "run_id": run_id,
        "scenario": scenario,
        "seed": seed,
        "control_mode": control_mode,
        "requested": len(rows) + not_departed,
        "completed": completed,
        "unfinished": len(rows) - completed,
        "not_departed": not_departed,
    }
    with open(os.path.join(out_dir, f"trips_{run_id}.jsonl"), "w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row) + "\n")
    with open(os.path.join(out_dir, f"summary_{run_id}.json"), "w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2)
    return summary