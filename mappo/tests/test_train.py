import tempfile
import unittest
from pathlib import Path

import torch

from mappo.train import CONFIG, MAPPO, SETTINGS, load, normalize, reward_for, save, train


class TestTrain(unittest.TestCase):
    def setUp(self):
        self.stats = dict(mean=torch.ones(8), std=torch.full((8,), 2.0),
                          weights=(0.5, 0.5, 1.0), reward_scale=[2, 480, 20])

    def test_normalize(self):
        local, state = normalize([[1] * 8, [3] * 8, [5] * 8], self.stats)
        self.assertEqual(local, [[0] * 8, [1] * 8, [2] * 8])
        self.assertEqual(state, local[0] + local[1] + local[2])

    def test_short_interval(self):
        full = dict(start_s=80, end_s=160, queue_avg=2, waiting_s=480, completed=8)
        last = dict(start_s=880, end_s=900, queue_avg=2, waiting_s=120, completed=2)
        self.assertAlmostEqual(reward_for(full, self.stats), -0.6)
        self.assertAlmostEqual(reward_for(last, self.stats), -0.15)

    def test_seeds(self):
        self.assertGreater(CONFIG["calibration_seed"], 44)
        self.assertGreater(CONFIG["first_seed"], CONFIG["calibration_seed"])

    def test_safe_output(self):
        with tempfile.TemporaryDirectory() as folder:
            with self.assertRaises(FileExistsError):
                train(Path(folder), 1)
            with self.assertRaises(ValueError):
                train(Path(folder), 1, resume=True)

    def update(self, model):
        local, state = normalize([[1] * 8, [3] * 8, [5] * 8], self.stats)
        for i in range(3):
            actions, logs, value = model.act(local, state)
            model.buffer.add(local, state, actions, logs, value, i, i == 2)
        return model.update()

    def test_resume(self):
        # Kayittan devam edince sonraki guncelleme de ayni olmali
        torch.set_num_threads(1)
        torch.manual_seed(7)
        model = MAPPO(**SETTINGS)
        first = self.update(model)
        with tempfile.TemporaryDirectory() as folder:
            save(Path(folder), model, self.stats, [first])
            expected = self.update(model)
            restored, stats, history = load(Path(folder) / "update_0001.pt")
            self.assertEqual(history, [first])
            self.assertTrue(torch.equal(stats["std"], self.stats["std"]))
            self.assertEqual(self.update(restored), expected)
            for name in ("actor", "critic"):
                for a, b in zip(getattr(model, name).parameters(), getattr(restored, name).parameters()):
                    self.assertTrue(torch.equal(a, b))
