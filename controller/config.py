import math
import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    bootstrap: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:29092")
    metrics: str = os.getenv("KAFKA_TOPIC_TRAFFIC_METRICS", "traffic.metrics")
    plans: str = os.getenv("KAFKA_TOPIC_SIGNAL_PLANS", "signal.plans")
    applied: str = os.getenv("KAFKA_TOPIC_SIGNAL_APPLIED", "signal.applied")
    group: str = os.getenv("CONTROLLER_GROUP", "threshold-v1")
    url: str = os.getenv("CLICKHOUSE_URL", "http://127.0.0.1:8123")
    user: str = os.getenv("CLICKHOUSE_USER", "traffic_user")
    database: str = os.getenv("CLICKHOUSE_DB", "traffic_db")
    results: str = os.getenv("RESULTS_DIR", "results")
    window: int = int(os.getenv("WINDOW_S", "5"))
    step: float = float(os.getenv("SUMO_STEP_LENGTH", "1"))
    timeout: float = float(os.getenv("FEEDBACK_TIMEOUT_S", "120"))

    def parameters(self):
        # Pencere tam sayida simulasyon adimi icermeli
        if not (0 < self.step < math.inf and self.window > 0 and 0 < self.timeout < math.inf):
            raise ValueError("Invalid time configuration")
        samples = self.window / self.step
        if not samples.is_integer():
            raise ValueError("WINDOW_S must be divisible by SUMO_STEP_LENGTH")
        return dict(
            high_threshold=float(os.getenv("HIGH_THRESHOLD", "10")),
            low_threshold=float(os.getenv("LOW_THRESHOLD", "5")),
            min_difference=float(os.getenv("MIN_DIFFERENCE", "3")),
            required_windows=int(os.getenv("REQUIRED_WINDOWS", "2")),
            exit_threshold=float(os.getenv("EXIT_THRESHOLD", "7")),
            cooldown=float(os.getenv("COOLDOWN_S", "80")),
            window_size=self.window, expected_samples=int(samples)
        )
