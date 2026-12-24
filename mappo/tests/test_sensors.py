import unittest
from unittest.mock import Mock

from mappo.config import CONNECTOR, JUNCTIONS, UPSTREAM
from mappo.environment import TrafficEnvironment
from mappo.observations import check_lanes, extra_queues
from mappo.rewards import traffic_reward
from mappo.train import reward_for


class TestSensors(unittest.TestCase):
    def test_local_queues(self):
        lane = Mock()
        lane.getLastStepHaltingNumber.side_effect = [12, 31]
        row = dict(lanes=[dict(lane_id=CONNECTOR, queue_len=3)])
        a, b, c = JUNCTIONS
        self.assertEqual(extra_queues(a, row, lane), (12, 31, 0))
        self.assertEqual(extra_queues(b, row, lane), (0, 0, 3))
        self.assertEqual(extra_queues(c, row, lane), (0, 0, 0))
        self.assertEqual(lane.getLastStepHaltingNumber.call_count, 2)

    def test_missing_lane(self):
        with self.assertRaises(ValueError):
            check_lanes(Mock(), UPSTREAM[:1])
        with self.assertRaises(KeyError):
            extra_queues(JUNCTIONS[1], dict(lanes=[]), Mock())

    def test_reward(self):
        stats = dict(weights=(1, 1), reward_scale=[480, 20])
        info = dict(waiting_s=480, completed=8, queue_avg=2)
        self.assertAlmostEqual(reward_for(info, stats), -0.6)
        # Kuyruk zaten durus suresine dahil
        info["queue_avg"] = 100
        self.assertAlmostEqual(reward_for(info, stats), -0.6)
        self.assertAlmostEqual(traffic_reward(120, 2, scales=(480, 20)), -0.15)
        self.assertLess(traffic_reward(121, 2), traffic_reward(120, 2))
        self.assertGreater(traffic_reward(120, 3), traffic_reward(120, 2))
        with self.assertRaises(ValueError):
            traffic_reward(10, 5, scales=(0, 1))

    def test_sumo_counts(self):
        import traci

        rows = {}

        def collect(time, j, row):
            if j == JUNCTIONS[0]:
                # Serit sayimini bagimsiz yol kesimi olcumleriyle dogrula
                near = traci.edge.getLastStepHaltingNumber("-24137623#9")
                far = traci.edge.getLastStepHaltingNumber("-1376113539#8")
                rows[time] = [near, far, 0, 0]
            for lane in row["lanes"]:
                rows[time][3] += lane["queue_len"]
                if lane["lane_id"] == CONNECTOR:
                    rows[time][2] = lane["queue_len"]

        env = TrafficEnvironment(extended=True, observer=collect)
        try:
            local, state, info = env.reset("side_heavy", 101)
            while True:
                start, end = info["start_s"], info["end_s"]
                self.assertEqual((len(local[0]), len(state)), (11, 33))
                window = range(info["window_end_s"] - 4, info["window_end_s"] + 1)
                for i in range(3):
                    self.assertEqual(local[1 if i == 2 else 0][8 + i], sum(rows[t][i] for t in window) / 5)
                interval = range(start + 1, end + 1)
                total = sum(rows[t][0] + rows[t][1] + rows[t][3] for t in interval)
                self.assertEqual(info["waiting_s"], total)
                if env.done:
                    break
                local, state, reward, _, info = env.step([0, 0, 0])
                self.assertEqual(reward, info["completed"] - info["waiting_s"])
            self.assertEqual((start, end), (880, 900))
            for i in range(3):
                self.assertGreater(sum(row[i] for row in rows.values()), 0)
        finally:
            env.close()
