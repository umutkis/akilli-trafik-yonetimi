import json
from statistics import mean, stdev

import torch

from .evaluate import SCENARIOS, SEEDS, check_seeds, run


def write_json(path, data):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(data, indent=2, allow_nan=False))
    temp.replace(path)


def schedule(folder, interval):
    path = folder / "schedule.json"
    if path.exists():
        settings = json.loads(path.read_text())
        if tuple(settings["seeds"]) != SEEDS or interval not in (None, settings["interval"]):
            raise ValueError("Validation settings changed")
        return settings["interval"]
    interval = 5 if interval is None else interval
    if interval < 1:
        raise ValueError("Invalid interval")
    write_json(path, dict(interval=interval, seeds=SEEDS))
    return interval


def summarize(rows):
    keys = ("reward", "wait_s", "travel_s", "queue", "speed_mps", "completed",
            "unfinished", "not_departed")
    result = {k: mean(r[k] for r in rows) for k in keys}
    result["reward_std"] = stdev(r["reward"] for r in rows)
    return result


@torch.inference_mode()
def measure(model, stats):
    # Dogrulama sonrasi egitimin rastgele sayi sirasi degismesin
    actor_mode = model.actor.training
    critic_mode = model.critic.training
    try:
        model.actor.eval()
        model.critic.eval()
        with torch.random.fork_rng(devices=[]):
            return [run(model, stats, scenario, seed, "mappo")
                    for scenario in SCENARIOS for seed in SEEDS]
    finally:
        model.actor.train(actor_mode)
        model.critic.train(critic_mode)


def validate(folder, model, stats, history):
    check_seeds(SEEDS, history)
    step = len(history)
    path = folder / "validation.json"
    records = json.loads(path.read_text()) if path.exists() else []
    if not records or records[-1]["update"] < step:
        rows = measure(model, stats)
        # Farkli rotalarin puanlarini birbiriyle karsilastirma
        if records:
            keys = ("scenario", "seed", "route_id")
            for old, new in zip(records[0]["runs"], rows, strict=True):
                if any(old[k] != new[k] for k in keys):
                    raise ValueError("Validation routes changed")
        by_scenario = {s: summarize([r for r in rows if r["scenario"] == s])
                       for s in SCENARIOS}
        records.append(dict(update=step, checkpoint=f"update_{step:04d}.pt",
                            summary=summarize(rows), scenarios=by_scenario, runs=rows))
        write_json(path, records)
    elif records[-1]["update"] != step:
        raise ValueError("Validation is ahead of checkpoint")

    # Esit puanda ilk modeli koru, son kaydi ezme
    best = max(records, key=lambda r: r["summary"]["reward"])
    write_json(folder / "best.json", dict(update=best["update"], checkpoint=best["checkpoint"],
                                          summary=best["summary"], scenarios=best["scenarios"]))
    score = records[-1]["summary"]["reward"]
    print(f"Validation {step} reward={score:.4f} best={best['update']}", flush=True)
