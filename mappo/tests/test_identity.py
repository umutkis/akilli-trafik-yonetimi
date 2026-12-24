import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import torch

from mappo.mappo import MAPPO
from mappo.train import IDENTITY_CONFIG, load, save
from mappo.validation import SCENARIOS, SEEDS, measure, schedule, validate


class TestIdentity(unittest.TestCase):
    def setUp(self):
        self.model = MAPPO(**IDENTITY_CONFIG["settings"])

    def test_actor_inputs(self):
        # Ayni trafik olcumunde sadece kimlikler farkli olmali
        seen = []
        hook = self.model.actor.network[0].register_forward_pre_hook(
            lambda layer, inputs: seen.append(inputs[0]))
        try:
            self.model.actor(torch.zeros(3, 11))
            self.model.actor(torch.zeros(4, 3, 11))
        finally:
            hook.remove()
        self.assertEqual(seen[0].shape, (3, 14))
        self.assertEqual(seen[1].shape, (4, 3, 14))
        torch.testing.assert_close(seen[0][:, 11:], torch.eye(3))
        torch.testing.assert_close(seen[1], seen[0].expand(4, -1, -1))
        self.assertEqual(self.model.critic.network[0].in_features, 33)
        with self.assertRaises(ValueError):
            self.model.actor(torch.zeros(2, 11))

    def test_checkpoint(self):
        inputs = torch.randn(3, 11)
        stats = dict(mean=torch.zeros(11), std=torch.ones(11),
                     reward_scale=[100, 5], weights=[1, 1])
        with tempfile.TemporaryDirectory() as tmp:
            save(Path(tmp), self.model, stats, [{}])
            model, _, _ = load(Path(tmp) / "update_0001.pt")
            self.assertTrue(model.actor.identity)
            torch.testing.assert_close(model.actor(inputs).probs,
                                       self.model.actor(inputs).probs)

    def test_schedule(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            self.assertEqual(schedule(folder, 2), 2)
            self.assertEqual(schedule(folder, None), 2)
            with self.assertRaises(ValueError):
                schedule(folder, 3)

    def test_eval_mode(self):
        def run(model, stats, scenario, seed, mode):
            self.assertFalse(torch.is_grad_enabled())
            self.assertFalse(model.actor.training)
            self.assertFalse(model.critic.training)
            torch.rand(1)
            return scenario, seed

        self.model.critic.eval()
        rng = torch.get_rng_state()
        with patch("mappo.validation.run", run):
            rows = measure(self.model, {})
        self.assertEqual(rows, [(s, n) for s in SCENARIOS for n in SEEDS])
        self.assertTrue(self.model.actor.training)
        self.assertFalse(self.model.critic.training)
        self.assertTrue(torch.equal(rng, torch.get_rng_state()))

    def test_error_restore(self):
        with patch("mappo.validation.run", side_effect=RuntimeError):
            with self.assertRaises(RuntimeError):
                measure(self.model, {})
        self.assertTrue(self.model.actor.training)
        self.assertTrue(self.model.critic.training)

    def test_best(self):
        def rows(score):
            return [dict(scenario=s, seed=n, route_id=str(n), reward=score,
                         wait_s=5, travel_s=60, queue=2, speed_mps=10, completed=100,
                         unfinished=3, not_departed=0) for s in SCENARIOS for n in SEEDS]

        history = [dict(runs=[dict(seed=1001)])]
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            changed = rows(6)
            changed[0]["route_id"] = "different"
            with patch("mappo.validation.measure", side_effect=[rows(3), rows(2), changed]) as mock:
                validate(folder, self.model, {}, history)
                validate(folder, self.model, {}, history)
                self.assertEqual(mock.call_count, 1)
                validate(folder, self.model, {}, history * 2)
                with self.assertRaises(ValueError):
                    validate(folder, self.model, {}, history * 3)
            best = json.loads((folder / "best.json").read_text())
            self.assertEqual(best["checkpoint"], "update_0001.pt")
            self.assertEqual(len(json.loads((folder / "validation.json").read_text())), 2)

    def test_seed_overlap(self):
        history = [dict(runs=[dict(seed=SEEDS[0])])]
        with self.assertRaises(ValueError):
            validate(None, self.model, {}, history)
