import math

from .config import CONNECTOR, CYCLE, UPSTREAM, GROUPS, JUNCTIONS, PLANS, WINDOW


def observation(junction, samples, end):
    if len(samples) != WINDOW:
        raise ValueError("Incomplete window")

    def average(values):
        return round(sum(values) / WINDOW, 2)

    # Eksik seridi bos kuyruk olarak kabul etme
    queues = [{lane["lane_id"]: lane["queue_len"] for lane in s["lanes"]}
              for s in samples]

    def queue(direction):
        lanes = GROUPS[junction][direction]
        return average(sum(row[lane] for lane in lanes) for row in queues)

    # Spark ile ayni sekilde hizi arac sayisina gore hesapla
    count = sum(s["vehicle_count"] for s in samples)
    speed = sum(s["mean_speed_ms"] * s["vehicle_count"] for s in samples)
    values = (
        queue("x"), queue("y"), count / WINDOW,
        average(s["waiting_time_s"] for s in samples),
        round(speed / count, 2) if count else 0.0,
        average(s["occupancy_pct"] for s in samples),
        PLANS.index(samples[-1]["program"]), end % CYCLE
    )
    if not all(math.isfinite(value) for value in values):
        raise ValueError("Invalid observation")
    return values


def observations(samples, end, extended=False):
    local = tuple(observation(j, samples[j], end) for j in JUNCTIONS)
    if extended:
        local = tuple(row + tuple(sum(s["extra"][i] for s in samples[j]) / WINDOW
                                  for i in range(3))
                      for j, row in zip(JUNCTIONS, local))
    state = tuple(value for row in local for value in row)
    return local, state


def check_lanes(lights, lanes):
    # Ayni seridi iki farkli kavsakta veya yaklasimda tekrar sayma
    used = set(UPSTREAM)
    if len(used) != len(UPSTREAM) or not used.issubset(lanes):
        raise ValueError("Invalid upstream lanes")
    for j in JUNCTIONS:
        controlled = set(lights.getControlledLanes(j))
        expected = set(GROUPS[j]["x"] + GROUPS[j]["y"])
        if j == JUNCTIONS[1]:
            expected.add(CONNECTOR)
        if controlled != expected or used.intersection(controlled):
            raise ValueError(f"Invalid sensor coverage: {j}")
        used.update(controlled)


def extra_queues(j, row, lane):
    # Sadece bu kavsaga ait olcumleri doldur
    if j == JUNCTIONS[0]:
        values = (lane.getLastStepHaltingNumber(UPSTREAM[0]),
                  lane.getLastStepHaltingNumber(UPSTREAM[1]), 0)
    elif j == JUNCTIONS[1]:
        counts = {item["lane_id"]: item["queue_len"] for item in row["lanes"]}
        values = (0, 0, counts[CONNECTOR])
    else:
        values = (0, 0, 0)
    if not all(math.isfinite(x) and x >= 0 for x in values):
        raise ValueError("Invalid queue")
    return values
