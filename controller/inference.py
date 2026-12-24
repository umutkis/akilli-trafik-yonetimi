import hashlib
import json
import logging
import math
import os
import time
import uuid
from pathlib import Path

FIELDS = ("x_queue_avg", "y_queue_avg", "vehicle_avg", "wait_snapshot_avg_s",
          "speed_avg_mps", "occupancy_avg_pct", "plan", "cycle_s",
          "upstream_near_avg", "upstream_far_avg", "connector_avg")
PLANS = ("fixed", "favor_x", "favor_y")


class Actor:
    def __init__(self, path, digest=None):
        raw = Path(path).read_bytes()
        if digest and hashlib.sha256(raw).hexdigest() != digest:
            raise ValueError("Actor checksum mismatch")
        data = json.loads(raw)
        self.junctions = data["junctions"]
        self.layers = data["layers"]
        self.mean, self.std = data["mean"], data["std"]
        self.update = data["update"]
        if (tuple(data["fields"]) != FIELDS or tuple(data["plans"]) != PLANS
                or len(self.junctions) != 3 or len(set(self.junctions)) != 3
                or len(self.mean) != 11 or len(self.std) != 11
                or not all(math.isfinite(x) for x in self.mean)
                or not all(math.isfinite(x) and x > 0 for x in self.std)):
            raise ValueError("Invalid actor inputs")
        if len(self.layers) != 3:
            raise ValueError("Invalid actor depth")
        for layer, (n, m) in zip(self.layers, [(14, 128), (128, 128), (128, 3)]):
            if (len(layer["bias"]) != m or len(layer["weight"]) != m
                    or not all(math.isfinite(x) for x in layer["bias"])
                    or any(len(w) != n or not all(math.isfinite(x) for x in w)
                           for w in layer["weight"])):
                raise ValueError("Invalid actor layer")

    def scores(self, msg):
        values = [msg[k] for k in FIELDS]
        if (not msg["sample_count"] == 5 or msg["cycle_s"] != 75 or msg["plan"] not in range(3)
                or not all(type(v) in (int, float) and 0 <= v < math.inf for v in values)):
            raise ValueError("Invalid observation")
        x = [(v - a) / b for v, a, b in zip(values, self.mean, self.std)]
        index = self.junctions.index(msg["junction_id"])
        x.extend(int(i == index) for i in range(3))
        # Egitimdeki iki Tanh katmani ve son dogrusal katman
        for i, layer in enumerate(self.layers):
            x = [b + sum(a * v for a, v in zip(w, x))
                 for w, b in zip(layer["weight"], layer["bias"])]
            if i < 2:
                x = [math.tanh(v) for v in x]
        if not all(math.isfinite(v) for v in x):
            raise ValueError("Invalid scores")
        return x


def load_actor():
    try:
        return Actor(os.environ["ACTOR_FILE"], os.getenv("ACTOR_SHA256"))
    except (OSError, ValueError, KeyError, TypeError, OverflowError) as error:
        logging.error("MAPPO fixed fallback: %s", error)
        return None


class Policy:
    def __init__(self, actor):
        self.actor = actor
        self.pending = None
        self.last = 0

    def evaluate(self, msg):
        end = msg.get("window_end_s")
        stamp = msg.get("source_emit_ts_ms")
        if (type(end) is not int or end <= self.last or end % 80 != 75
                or type(stamp) is not int or not 0 <= stamp < 2 ** 63 or self.pending):
            return
        self.last = end
        try:
            if self.actor is None:
                raise ValueError("Missing actor")
            scores = self.actor.scores(msg)
            plan = PLANS[scores.index(max(scores))]
            reason = f"mappo update={self.actor.update}"
        except (ValueError, TypeError, KeyError, OverflowError) as error:
            logging.warning("Invalid MAPPO input: %s", error)
            plan, reason = "fixed", "mappo fallback"
        key = f"{msg['run_id']}|{msg['junction_id']}|{end}|mappo"
        self.pending = dict(run_id=msg["run_id"], junction_id=msg["junction_id"],
                            window_end_s=end, source_emit_ts_ms=stamp, plan_id=plan,
                            decision_id=str(uuid.uuid5(uuid.NAMESPACE_URL, key)),
                            decided_ts_ms=time.time_ns() // 1000000, reason=reason)
        return self.pending.copy()

    def handle_feedback(self, msg):
        if not self.pending or msg.get("decision_id") != self.pending["decision_id"]:
            return False
        if msg["status"] == "applied" and (
                msg.get("actual_plan_id") != self.pending["plan_id"]
                or msg.get("applied_sim_s") != self.pending["window_end_s"] + 5):
            return False
        self.pending = None
        return True
