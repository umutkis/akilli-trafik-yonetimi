import math
import unittest

import torch

from mappo.buffer import RolloutBuffer
from mappo.mappo import MAPPO, policy_loss

LOCAL = [[float(i)] * 8 for i in range(3)]
STATE = sum(LOCAL, [])


class TestBuffer(unittest.TestCase):
    def setUp(self):
        self.buffer = RolloutBuffer()

    def add(self, value, reward, done):
        self.buffer.add(LOCAL, STATE, [0, 1, 2], [-1.0] * 3, value, reward, done)

    def test_episode_boundary(self):
        self.add(1, 2, False)
        self.add(2, 4, True)
        self.add(3, 100, True)
        advantages, returns = self.buffer.batch(0.5, 0.5)[-2:]
        self.assertEqual(advantages.tolist(), [2.5, 2, 97])
        self.assertEqual(returns.tolist(), [3.5, 4, 100])

    def test_partial_episode(self):
        self.add(2, 1, False)
        with self.assertRaises(ValueError):
            self.buffer.batch(0.5, 1)
        self.assertEqual(self.buffer.batch(0.5, 1, 6)[-1].item(), 4)

    def test_old_logs(self):
        logs = [-1.0] * 3
        self.buffer.add(LOCAL, STATE, [0, 1, 2], logs, 0, 0, True)
        logs[0] = 0
        self.assertEqual(self.buffer.batch(1, 1)[3][0, 0].item(), -1)

    def test_invalid_data(self):
        with self.assertRaises(ValueError):
            self.add(0, float("nan"), True)
        with self.assertRaises(ValueError):
            self.buffer.batch(1, 1)


class TestMAPPO(unittest.TestCase):
    def setUp(self):
        torch.manual_seed(7)
        self.model = MAPPO(epochs=2, batch_size=2)

    def test_policy(self):
        actions, logs, value = self.model.act(LOCAL, STATE)
        policy = self.model.actor(torch.tensor(LOCAL))
        self.assertEqual(policy.probs.shape, (3, 3))
        torch.testing.assert_close(policy.probs.sum(1), torch.ones(3))
        self.assertEqual(policy.log_prob(torch.tensor(actions)).tolist(), logs)
        self.assertTrue(math.isfinite(value))
        self.assertEqual(self.model.predict(LOCAL), policy.probs.argmax(1).tolist())

    def test_clip(self):
        # Pozitif ve negatif avantajda farkli sinirlar devreye girer
        old = torch.full((2, 3), -2.0)
        logs = old + torch.tensor([2.0, 0.5, 1.0]).log()
        advantages = torch.tensor([[1.0], [-1.0]])
        self.assertAlmostEqual(policy_loss(logs, old, advantages, 0.2).item(),
                               (2 + 0.8 + 1 - 1.2 - 0.5 - 1) / 6, places=6)

    def test_update(self):
        model = self.model
        for i in range(5):
            actions, logs, value = model.act(LOCAL, STATE)
            model.buffer.add(LOCAL, STATE, actions, logs, value, i, i == 4)
        networks = (model.actor, model.critic)
        before = [nn_weights(net) for net in networks]
        result = model.update()
        self.assertTrue(all(math.isfinite(v) for v in result.values()))
        self.assertGreater(result["entropy"], 0)
        for net, old in zip(networks, before):
            self.assertFalse(torch.equal(nn_weights(net), old))
        self.assertEqual(len(model.buffer), 0)

    def test_single_step(self):
        actions, logs, value = self.model.act(LOCAL, STATE)
        self.model.buffer.add(LOCAL, STATE, actions, logs, value, 1, False)
        with self.assertRaises(ValueError):
            self.model.update()
        result = self.model.update(STATE)
        self.assertTrue(math.isfinite(result["actor_loss"]))


def nn_weights(network):
    return torch.nn.utils.parameters_to_vector(network.parameters()).detach()
