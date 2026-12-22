import math
import time
import uuid

PLANS = ("fixed", "favor_x", "favor_y")


def valid_number(value):
    return type(value) in (int, float) and 0 <= value < math.inf


class ThresholdController:
    # Her nesne tek bir deney ve kavsagi yonetir
    def __init__(self, high_threshold=10, low_threshold=5, min_difference=3,
                 required_windows=2, exit_threshold=7, cooldown=80,
                 window_size=5, expected_samples=5):
        if not (0 <= low_threshold <= exit_threshold < high_threshold
                and min_difference > 0 and required_windows >= 1
                and cooldown >= 0 and window_size > 0 and expected_samples >= 1):
            raise ValueError("Invalid thresholds")
        self.high_threshold = high_threshold
        self.low_threshold = low_threshold
        self.min_difference = min_difference
        self.required_windows = required_windows
        self.exit_threshold = exit_threshold
        self.cooldown = cooldown
        self.window_size = window_size
        self.expected_samples = expected_samples
        self.run_id = self.junction_id = None
        self.current_plan = "fixed"
        self.pending = None
        self.last_applied_time = self.last_window_end = None
        self.reset_counters()

    # Onceki arayuzdeki alanlar tek karar kaydindan okunur
    @property
    def pending_plan(self):
        return self.pending["plan_id"] if self.pending else None

    @property
    def pending_decision_id(self):
        return self.pending["decision_id"] if self.pending else None

    def classify_density(self, queue):
        if queue < self.low_threshold:
            return "low"
        return "medium" if queue < self.high_threshold else "high"

    def reset_counters(self):
        self.x_counter = self.y_counter = self.exit_counter = 0

    def can_change_plan(self, sim_time):
        return self.pending is None and (
            self.last_applied_time is None
            or sim_time - self.last_applied_time >= self.cooldown
        )

    def create_decision(self, metrics, plan_id, reason):
        # Ayni pencere yeniden islenirse karar kimligi degismesin
        key = f"{self.run_id}|{self.junction_id}|{metrics['window_end_s']}|{plan_id}"
        self.pending = {
            "decision_id": str(uuid.uuid5(uuid.NAMESPACE_URL, key)),
            "run_id": self.run_id,
            "junction_id": self.junction_id,
            "window_end_s": metrics["window_end_s"],
            "source_emit_ts_ms": metrics["source_emit_ts_ms"],
            "decided_ts_ms": time.time_ns() // 1_000_000,
            "plan_id": plan_id,
            "reason": reason
        }
        self.reset_counters()
        return self.pending.copy()

    def evaluate(self, metrics):
        if metrics.get("control_mode") != "threshold":
            return None
        owner = metrics.get("run_id"), metrics.get("junction_id")
        if not all(isinstance(v, str) and v.strip() for v in owner):
            return None
        if self.run_id is None:
            self.run_id, self.junction_id = owner
        if owner != (self.run_id, self.junction_id):
            return None

        end = metrics.get("window_end_s")
        if not valid_number(end):
            self.reset_counters()
            return None
        if self.last_window_end is not None:
            if end <= self.last_window_end:
                return None
            if end - self.last_window_end != self.window_size:
                self.reset_counters()
        self.last_window_end = end

        # Eksik pencereler ardisik yogunluk sayacini keser
        x, y = metrics.get("x_queue_avg"), metrics.get("y_queue_avg")
        stamp = metrics.get("source_emit_ts_ms")
        if (type(metrics.get("sample_count")) is not int
                or metrics["sample_count"] != self.expected_samples
                or not valid_number(x) or not valid_number(y)
                or type(stamp) is not int or not 0 <= stamp < 2 ** 63
                or not self.can_change_plan(end)):
            self.reset_counters()
            return None

        x_high = self.classify_density(x) == "high" and x - y >= self.min_difference
        y_high = self.classify_density(y) == "high" and y - x >= self.min_difference
        self.x_counter = self.x_counter + 1 if x_high else 0
        self.y_counter = self.y_counter + 1 if y_high else 0

        for plan, count in (("favor_x", self.x_counter), ("favor_y", self.y_counter)):
            if count >= self.required_windows and self.current_plan != plan:
                return self.create_decision(metrics, plan, f"sustained demand x={x} y={y}")

        # Oncelikli yon rahatladiginda sabit plana geri don
        queue = {"favor_x": x, "favor_y": y}.get(self.current_plan)
        below = queue is not None and queue < self.exit_threshold
        self.exit_counter = self.exit_counter + 1 if below else 0
        if self.exit_counter >= self.required_windows:
            return self.create_decision(metrics, "fixed", "demand below exit threshold")
        return None

    def handle_feedback(self, feedback):
        if not self.pending or any(feedback.get(k) != self.pending[k]
                                   for k in ("run_id", "junction_id", "decision_id")):
            return False
        status = feedback.get("status")
        if status == "applied":
            when = feedback.get("applied_sim_s")
            if (feedback.get("actual_plan_id") != self.pending["plan_id"]
                    or not valid_number(when) or when < self.pending["window_end_s"]):
                return False
            self.current_plan = self.pending["plan_id"]
            self.last_applied_time = when
        elif status not in ("rejected", "failed", "timeout"):
            return False
        self.pending = None
        self.reset_counters()
        return True
