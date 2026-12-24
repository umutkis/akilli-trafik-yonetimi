import json
import math
import os
import subprocess
import sys
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

from mappo.config import JUNCTIONS, PLANS, ROOT
from mappo.environment import TrafficEnvironment


class TestSumo(unittest.TestCase):
    def run_episode(self, fixed):
        env = TrafficEnvironment()
        try:
            rows = []
            from producer.traffic_metrics import junction_metrics

            def record(j):
                row = junction_metrics(j)
                rows.append((env.time, j, row))
                return row


            with patch("producer.traffic_metrics.junction_metrics", record):
                local, state, info = env.reset("normal", 42)
            self.assertEqual((len(local), len(local[0]), len(state)), (3, 8, 24))
            self.assertEqual((info["window_end_s"], info["end_s"]), (75, 80))
            route = ET.tostring(ET.parse(env.route).getroot())
            for i, start in enumerate(range(80, 900, 80)):
                actions = [0, 0, 0] if fixed else [(i + k) % 3 for k in range(3)]
                local, state, reward, done, info = env.step(actions)
                self.assertTrue(all(math.isfinite(x) for x in (*state, reward)))
                self.assertEqual(info["end_s"], min(start + 80, 900))
                self.assertEqual(done, start == 880)
                for j, action in zip(JUNCTIONS, actions):
                    result = info["applied"][j]
                    self.assertEqual(result["actual_plan_id"], PLANS[action])
                    self.assertEqual(result["applied_sim_s"], start)

            self.assertEqual(env.connection.simulation.getTime(), 900)
            if fixed:
                self.compare_producer(env, rows)
            return route, rows
        finally:
            env.close()

    def compare_producer(self, env, rows):
        # Ayni rotada producer tarafindan uretilen olcumleri karsilastir
        settings = dict(os.environ, SCENARIO_OUT_DIR=env.directory.name,
                        PRODUCER_SINK="console", CONTROL_MODE="fixed",
                        STEP_DELAY_S="0", SIM_END_S="900")
        result = subprocess.run([sys.executable, "-B", "producer/producer.py",
                                 "normal", "--seed", "42"], env=settings,
                                cwd=ROOT, check=True, text=True, stdout=subprocess.PIPE)
        data = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]
        self.assertEqual(len(data), 2700)
        self.assertEqual(len(rows), 2700)
        for (time, j, row), sample in zip(rows, data):
            self.assertEqual((time, j), (sample["sim_time"], sample["junction_id"]))
            self.assertEqual(row, {key: sample[key] for key in row})

    def test_fixed(self):
        self.run_episode(True)

    def test_repeat(self):
        self.assertEqual(self.run_episode(False), self.run_episode(False))
