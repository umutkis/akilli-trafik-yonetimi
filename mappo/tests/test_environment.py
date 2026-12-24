import unittest
from unittest.mock import Mock

from mappo.config import GROUPS, JUNCTIONS, PLANS
from mappo.environment import TrafficEnvironment, plans_for
from mappo.observations import observation
from mappo.rewards import shared_reward


class TestEnvironment(unittest.TestCase):
    def setUp(self):
        self.j = JUNCTIONS[0]
        group = GROUPS[self.j]
        lanes = [dict(lane_id=lane, queue_len=1) for lane in group["x"] + group["y"]]
        self.row = dict(lanes=lanes, vehicle_count=6, mean_speed_ms=2,
                        waiting_time_s=8, occupancy_pct=10, program="fixed")

    def test_plans(self):
        self.assertEqual(plans_for([0, 1, 2]), dict(zip(JUNCTIONS, PLANS)))

    def test_invalid_actions(self):
        for actions in ([0], [0, 0, -1], [0, True, 0], [3, 1, 2], [1.0, 0, 1]):
            with self.assertRaises(ValueError):
                plans_for(actions)

    def test_observation(self):
        rows = [self.row] * 4 + [dict(self.row, vehicle_count=12, mean_speed_ms=5)]
        self.assertEqual(observation(self.j, rows, 75), (3, 2, 7.2, 8, 3, 10, 0, 75))

    def test_missing_lane(self):
        self.row["lanes"].pop()
        with self.assertRaises(KeyError):
            observation(self.j, [self.row] * 5, 75)

    def test_incomplete_window(self):
        with self.assertRaises(ValueError):
            observation(self.j, [self.row], 75)

    def test_reward(self):
        self.assertEqual(shared_reward(2, 10, 4, (2, 1, 3)), -2)
        with self.assertRaises(ValueError):
            shared_reward(2, float("nan"), 4)

    def test_close_on_error(self):
        env = TrafficEnvironment()
        connection = env.connection = Mock()
        env.done = False
        env.time = 80
        with self.assertRaises(RuntimeError):
            env.step([0, 0, 0])
        env.close()
        connection.close.assert_called_once()
