import argparse
import json
import math
from pathlib import Path

import torch

from .config import CONNECTOR, EXTRA_FIELDS, UPSTREAM, CYCLE, END, JUNCTIONS, PLANS, ROOT, WINDOW
from .environment import TrafficEnvironment
from .mappo import MAPPO
from .rewards import shared_reward, traffic_reward

SCENARIOS = ("normal", "surge", "side_heavy")
FIELDS = ("x_queue_avg", "y_queue_avg", "vehicle_avg", "wait_snapshot_avg_s",
          "speed_avg_mps", "occupancy_avg_pct", "plan", "cycle_s")
SETTINGS = dict(learning_rate=0.0003, gamma=0.99, gae_lambda=0.95, clip=0.2,
                entropy_weight=0.01, epochs=4, batch_size=33)
CONFIG = dict(fields=FIELDS, plans=PLANS, junctions=JUNCTIONS, scenarios=SCENARIOS,
              cycle=CYCLE, window=WINDOW, end=END, calibration_seed=1000,
              first_seed=1001, torch_seed=7, settings=SETTINGS)


NEW_FIELDS = FIELDS + EXTRA_FIELDS
NEW_CONFIG = dict(CONFIG, fields=NEW_FIELDS, upstream=UPSTREAM, connector=CONNECTOR,
                  reward="halted_seconds_and_arrivals", settings=dict(SETTINGS, input_size=len(NEW_FIELDS)))


IDENTITY_CONFIG = dict(NEW_CONFIG, actor_ids=JUNCTIONS,
                       settings=dict(NEW_CONFIG["settings"], identity=True))


def calibrate(env):
    rows = []
    costs = []
    # Olcekleri sadece egitim rotalarindan hesapla
    for scenario in SCENARIOS:
        local, _, _ = env.reset(scenario, CONFIG["calibration_seed"])
        done = False
        step = 0
        while not done:
            rows.extend(local)
            actions = [(step + i) % len(PLANS) for i in range(len(JUNCTIONS))]
            local, _, _, done, info = env.step(actions)
            if info["end_s"] - info["start_s"] == CYCLE:
                costs.append([info["waiting_s"], info["completed"]])
            step += 1

    data = torch.tensor(rows, dtype=torch.float32)
    std = data.std(dim=0, unbiased=False)
    std[std < 1e-6] = 1
    means = torch.tensor(costs, dtype=torch.float32).mean(dim=0)
    if (means <= 0).any():
        raise ValueError("Invalid reward scale")
    return dict(mean=data.mean(dim=0), std=std, reward_scale=means.tolist())


def normalize(local, stats):
    obs = torch.as_tensor(local, dtype=torch.float32)
    if obs.shape != (len(JUNCTIONS), len(stats["mean"])):
        raise ValueError("Invalid observations")
    obs = (obs - stats["mean"]) / stats["std"]
    return obs.tolist(), obs.flatten().tolist()


def reward_for(info, stats):
    if len(stats["reward_scale"]) == 2:
        return traffic_reward(info["waiting_s"], info["completed"],
                              stats["weights"], stats["reward_scale"])
    # Son kisa aralikta kuyruk maliyetini sureye gore azalt
    duration = info["end_s"] - info["start_s"]
    q, w, f = stats["reward_scale"]
    return shared_reward(info["queue_avg"] * duration / (q * CYCLE),
                         info["waiting_s"] / w, info["completed"] / f,
                         stats["weights"])


def episode(env, model, stats, scenario, seed):
    if env.extended:
        env.weights = stats["weights"]
        env.scales = stats["reward_scale"]
    local, _, info = env.reset(scenario, seed)
    # Ilk sabit cevrimi kosu toplamlarina ekle, egitim odulune ekleme
    waiting = info["waiting_s"]
    upstream = info["upstream_s"]
    completed = info["completed"]
    total = 0.0
    actions_taken = []
    done = False
    while not done:
        obs, state = normalize(local, stats)
        actions, logs, value = model.act(obs, state)
        local, _, reward, done, info = env.step(actions)
        if not env.extended:
            reward = reward_for(info, stats)
        upstream += info["upstream_s"]
        model.buffer.add(obs, state, actions, logs, value, reward, done)
        total += reward
        waiting += info["waiting_s"]
        completed += info["completed"]
        actions_taken.append(actions)
    return dict(scenario=scenario, seed=seed, reward=total, waiting_s=waiting,
                upstream_s=upstream, completed=completed, actions=actions_taken, end_s=info["end_s"])


def save(folder, model, stats, history):
    # Yazma tamamlanmadan onceki kaydi degistirme
    config = NEW_CONFIG if model.input_size == len(NEW_FIELDS) else CONFIG
    if model.actor.identity:
        config = IDENTITY_CONFIG
    data = dict(config=config, stats=stats, history=history, rng=torch.get_rng_state())
    for name in ("actor", "critic", "actor_optimizer", "critic_optimizer"):
        data[name] = getattr(model, name).state_dict()
    path = folder / f"update_{len(history):04d}.pt"
    if path.exists():
        raise FileExistsError(path)
    temp = path.with_suffix(".tmp")
    torch.save(data, temp)
    temp.replace(path)


def load(path):
    data = torch.load(path, map_location="cpu", weights_only=True)
    if data["config"] not in (CONFIG, NEW_CONFIG, IDENTITY_CONFIG):
        raise ValueError("Checkpoint settings changed")
    stats = data["stats"]
    size = len(data["config"]["fields"])
    terms = 3 if data["config"] == CONFIG else 2
    if (stats["mean"].shape != (size,) or stats["std"].shape != (size,)
            or len(stats["weights"]) != terms or len(stats["reward_scale"]) != terms):
        raise ValueError("Checkpoint dimensions changed")
    model = MAPPO(**data["config"]["settings"])
    for name in ("actor", "critic", "actor_optimizer", "critic_optimizer"):
        getattr(model, name).load_state_dict(data[name])
    torch.set_rng_state(data["rng"])
    return model, data["stats"], data["history"]


def train(folder, updates, resume=False, weights=None, validate_every=None):
    from .validation import schedule, validate

    if validate_every is not None and validate_every < 1:
        raise ValueError("Invalid validation interval")
    if updates < 1:
        raise ValueError("Invalid update count")
    torch.set_num_threads(1)
    env = TrafficEnvironment(extended=True)
    try:
        if resume:
            paths = sorted(folder.glob("update_*.pt"), key=lambda p: int(p.stem.split("_")[1]))
            if not paths or weights is not None:
                raise ValueError("Resume requires a checkpoint and its original weights")
            model, stats, history = load(paths[-1])
            env.extended = model.input_size == len(NEW_FIELDS)
        else:
            weights = tuple(weights) if weights is not None else (1.0, 1.0)
            if len(weights) != 2 or not all(math.isfinite(x) and x >= 0 for x in weights) or not any(weights):
                raise ValueError("Invalid weights")
            folder.mkdir(parents=True, exist_ok=False)
            torch.manual_seed(CONFIG["torch_seed"])
            model = MAPPO(**IDENTITY_CONFIG["settings"])
            stats = calibrate(env)
            stats["weights"] = weights
            history = []

        interval = schedule(folder, validate_every)
        # Kesinti sonrasi eksik dogrulamayi once tamamla
        if history and (len(history) % interval == 0 or len(history) == updates):
            validate(folder, model, stats, history)

        # Her guncellemede uc senaryoyu esit sayida kullan
        for i in range(len(history), updates):
            seed = CONFIG["first_seed"] + i
            if seed >= 2001:
                seed += 3
            runs = [episode(env, model, stats, s, seed) for s in SCENARIOS]
            metrics = model.update()
            history.append(dict(update=i + 1, runs=runs, **metrics))
            env.close()
            save(folder, model, stats, history)
            temp = folder / "history.tmp"
            temp.write_text(json.dumps(history, indent=2, allow_nan=False))
            temp.replace(folder / "history.json")
            print(f"Update {i + 1}/{updates} seed={seed} {metrics}", flush=True)
            if (i + 1) % interval == 0 or i + 1 == updates:
                validate(folder, model, stats, history)
    finally:
        env.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=ROOT / "mappo/runs/identity")
    parser.add_argument("--updates", type=int, default=10)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--weights", type=float, nargs=2, metavar=("W", "F"))
    parser.add_argument("--validate-every", type=int)
    args = parser.parse_args()
    train(args.output, args.updates, args.resume, args.weights, args.validate_every)
