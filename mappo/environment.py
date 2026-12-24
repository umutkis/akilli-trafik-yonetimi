import os
import subprocess
import sys
import tempfile
from pathlib import Path

from .config import CYCLE, END, JUNCTIONS, NETWORK, PLANS, ROOT, WINDOW
from .observations import check_lanes, extra_queues, observations
from .rewards import shared_reward, traffic_reward


def plans_for(actions):
    if len(actions) != len(JUNCTIONS) or any(
            type(a) is not int or not 0 <= a < len(PLANS) for a in actions):
        raise ValueError("Invalid actions")
    return dict(zip(JUNCTIONS, (PLANS[a] for a in actions)))


class TrafficEnvironment:
    def __init__(self, weights=None, trip_output=None, observer=None, extended=False):
        self.extended = extended
        self.scales = (1, 1)
        if weights is None:
            weights = (1, 1) if extended else (1, 1, 1)
        self.trip_output = trip_output
        self.observer = observer
        self.weights = weights
        self.directory = self.connection = None

    def reset(self, scenario, seed):
        self.close()
        try:
            return self.start(scenario, seed)
        except Exception:
            self.close()
            raise

    def start(self, scenario, seed):
        import traci
        from producer.traffic_metrics import junction_metrics

        if scenario not in ("normal", "surge", "side_heavy") or type(seed) is not int:
            raise ValueError("Invalid scenario or seed")

        # Deneylerde kullanilan rota dosyalarini degistirme
        self.directory = tempfile.TemporaryDirectory()
        folder = self.directory.name
        env = dict(os.environ, SCENARIO_OUT_DIR=folder)
        subprocess.run([sys.executable, "-B", "scripts/generate_routes.py",
                        scenario, "--seed", str(seed)], cwd=ROOT, env=env, check=True)
        self.route = Path(folder) / f"{scenario}_s{seed}.rou.xml"
        options = ["--tripinfo-output", str(self.trip_output)] if self.trip_output else []
        traci.start(["sumo", "-n", str(NETWORK / "hewlett.net.xml"),
                     "-a", str(NETWORK / "tls_fixed.add.xml"), "-r", str(self.route),
                     "--seed", str(seed), "--no-warnings", "--no-step-log"] + options)
        self.connection = traci
        self.measure = junction_metrics
        self.time = 0
        self.done = False
        lights = traci.trafficlight
        if not set(JUNCTIONS).issubset(lights.getIDList()) or any(
                lights.getProgram(j) != "fixed" for j in JUNCTIONS):
            raise RuntimeError("Unexpected network or initial plan")

        if self.extended:
            check_lanes(lights, traci.lane.getIDList())

        # Ilk cevrimi sabit planla tamamla
        local, state, info = self.advance()
        return local, state, info

    def apply(self, plans):
        lights = self.connection.trafficlight
        records = {}
        for j, plan in plans.items():
            if lights.getNextSwitch(j) != self.time or lights.getPhase(j) == 0:
                raise RuntimeError("Unexpected cycle boundary")
            lights.setProgram(j, plan)
            lights.setPhase(j, 0)
            actual = lights.getProgram(j)
            duration = lights.getNextSwitch(j) - self.time
            if (actual != plan or lights.getPhase(j) != 0
                    or duration != lights.getPhaseDuration(j)):
                raise RuntimeError("Signal plan failed")
            records[j] = dict(plan_id=plan, actual_plan_id=actual, applied_sim_s=self.time)
        return records

    def advance(self):
        start = self.time
        end = min(start + CYCLE, END)
        # Karar icin cevrim bitmeden onceki son tam pencereyi kullan
        window_end = end - WINDOW if end < END else end
        samples = {j: [] for j in JUNCTIONS}
        waiting = upstream = completed = 0
        while self.time < end:
            self.connection.simulationStep()
            self.time += 1
            completed += self.connection.simulation.getArrivedNumber()
            for j in JUNCTIONS:
                row = self.measure(j)
                if self.observer is not None:
                    self.observer(self.time, j, row)
                # Her duran arac icin sadece bu saniyeyi ekle
                waiting += row["queue_len"]
                if self.extended:
                    extra = extra_queues(j, row, self.connection.lane)
                    upstream += extra[0] + extra[1]
                    row = dict(row, extra=extra)
                if window_end - WINDOW < self.time <= window_end:
                    samples[j].append(row)

        local, state = observations(samples, window_end, self.extended)
        queue = waiting / ((end - start) * len(JUNCTIONS))
        info = dict(start_s=start, end_s=end, window_end_s=window_end,
                    queue_avg=queue, waiting_s=waiting + upstream,
                    upstream_s=upstream, completed=completed)
        return local, state, info

    def step(self, actions):
        if self.connection is None or self.done:
            raise RuntimeError("Call reset first")
        plans = plans_for(actions)
        try:
            records = self.apply(plans)
            local, state, info = self.advance()
            info["applied"] = records
            if self.extended:
                reward = traffic_reward(info["waiting_s"], info["completed"],
                                        self.weights, self.scales)
            else:
                reward = shared_reward(info["queue_avg"], info["waiting_s"],
                                       info["completed"], self.weights)
            self.done = self.time == END
            return local, state, reward, self.done, info
        except Exception:
            self.close()
            raise

    def close(self):
        try:
            if self.connection is not None:
                self.connection.close()
        finally:
            self.connection = None
            if self.directory is not None:
                self.directory.cleanup()
                self.directory = None
