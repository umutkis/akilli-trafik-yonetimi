import math
import unittest

import torch

from mappo.config import JUNCTIONS, PLANS
from mappo.environment import TrafficEnvironment
from mappo.mappo import MAPPO


class TestTraining(unittest.TestCase):
    def test_episode(self):
        torch.manual_seed(7)
        model = MAPPO()
        env = TrafficEnvironment()
        try:
            # Karsilastirma icin ayrilan seed degerlerini kullanma
            local, state, info = env.reset("normal", 101)
            done = False
            while not done:
                actions, logs, value = model.act(local, state)
                new_local, new_state, reward, done, info = env.step(actions)
                for j, action in zip(JUNCTIONS, actions):
                    self.assertEqual(info["applied"][j]["actual_plan_id"], PLANS[action])
                model.buffer.add(local, state, actions, logs, value, reward, done)
                local, state = new_local, new_state
            self.assertEqual(info["end_s"], 900)
            self.assertEqual(len(model.buffer), 11)
            result = model.update()
            self.assertTrue(all(math.isfinite(v) for v in result.values()))
            self.assertEqual(len(model.buffer), 0)
        finally:
            env.close()
