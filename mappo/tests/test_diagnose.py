import unittest

import torch

from mappo.config import PLANS
from mappo.diagnose import Approach, change, decisions, sensors
from mappo.mappo import MAPPO


class TestDiagnosis(unittest.TestCase):
    def test_sensor_direction(self):
        rows = sensors()
        self.assertEqual(len({r["lane"] for r in rows}), 14)
        for row in rows:
            if row["axis"] == "unassigned":
                self.assertEqual([row[p] for p in PLANS], [80, 80, 80])
            elif row["axis"] == "x":
                self.assertGreaterEqual(row["favor_x"], row["favor_y"])
            else:
                self.assertGreaterEqual(row["favor_y"], row["favor_x"])

    def test_window(self):
        approach = Approach()
        # Karardan sonraki bes saniyeyi gozleme katma
        approach.samples = [(1, 4, 10)] * 75 + [(8, 8, 8)] * 5
        self.assertEqual(approach.window(75), [1, 4, 10])
        with self.assertRaises(ValueError):
            approach.window(100)

    def test_change(self):
        actions = [1, 1, 1]
        self.assertEqual(change(actions, "A_y"), [2, 1, 1])
        self.assertEqual(change(actions, "C_fixed"), [1, 1, 0])
        self.assertEqual(actions, [1, 1, 1])

    def test_decisions(self):
        model = MAPPO()
        local = [[0.0] * 8 for _ in range(3)]
        stats = dict(mean=torch.zeros(8), std=torch.ones(8))
        approach = Approach()
        approach.samples = [(1, 4, 10)] * 75
        actions, rows = decisions(model, stats, local, 75, approach)
        self.assertEqual(actions, model.predict(local))
        for a, row in zip(actions, rows):
            self.assertAlmostEqual(sum(row["p_" + p] for p in PLANS), 1, places=6)
            self.assertEqual(row["action"], PLANS[a])
            self.assertEqual(row["without_plan"], PLANS[a])
        self.assertEqual(rows[0]["upstream_1"], 4)
        self.assertEqual(rows[1]["upstream_1"], "")
