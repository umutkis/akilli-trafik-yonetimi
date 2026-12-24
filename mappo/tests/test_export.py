import json
import tempfile
import unittest
from pathlib import Path

import torch

from controller.inference import Actor, FIELDS
from mappo.config import ROOT, JUNCTIONS
from mappo.export_actor import export
from mappo.train import load, normalize


class TestExport(unittest.TestCase):
    def test_live_actor(self):
        path = ROOT / "mappo/runs/identity_300/update_0075.pt"
        self.assertTrue(path.is_file(), "Secilen model dosyasi eksik")
        with tempfile.TemporaryDirectory() as folder:
            target = Path(folder) / "actor.json"
            export(path, target)
            self.assertEqual(json.loads(target.read_bytes()),
                             json.loads((ROOT / "mappo/actor_live.json").read_bytes()))
            actor = Actor(target)
        model, stats, _ = load(path)
        for k in range(12):
            local = [[i, k, k + i, 2*k, 3, 7, k % 3, 75, i, k, 0] for i in range(3)]
            obs, _ = normalize(local, stats)
            expected = model.actor(torch.tensor(obs)).probs
            rows = [dict(zip(FIELDS, values), junction_id=j, sample_count=5)
                    for j, values in zip(JUNCTIONS, local)]
            scores = torch.tensor([actor.scores(row) for row in rows])
            torch.testing.assert_close(scores.softmax(-1), expected, atol=1e-5, rtol=1e-5)
