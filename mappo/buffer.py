import math

import torch

from .config import JUNCTIONS, PLANS


class RolloutBuffer:
    def __init__(self, input_size=8):
        self.input_size = input_size
        self.rows = []

    def __len__(self):
        return len(self.rows)

    def clear(self):
        self.rows.clear()

    def add(self, local, state, actions, log_probs, value, reward, done):
        if (len(actions) != len(JUNCTIONS) or type(done) is not bool
                or any(type(a) is not int or not 0 <= a < len(PLANS) for a in actions)):
            raise ValueError("Invalid transition")

        # Karar anindaki olasiliklari guncelleme boyunca sabit tut
        obs = torch.tensor(local, dtype=torch.float32)
        shared = torch.tensor(state, dtype=torch.float32)
        logs = torch.tensor(log_probs, dtype=torch.float32)
        if (obs.shape != (len(JUNCTIONS), self.input_size) or shared.shape != (obs.numel(),)
                or logs.shape != (len(JUNCTIONS),) or not torch.isfinite(obs).all()
                or not torch.isfinite(shared).all() or not torch.isfinite(logs).all()
                or not math.isfinite(value) or not math.isfinite(reward)):
            raise ValueError("Invalid rollout data")
        self.rows.append((obs, shared, torch.tensor(actions), logs,
                          float(value), float(reward), done))

    def batch(self, gamma, gae_lambda, next_value=None):
        if not self.rows:
            raise ValueError("Empty buffer")
        local, states, actions, logs, values, rewards, dones = zip(*self.rows)
        if not dones[-1] and (next_value is None or not math.isfinite(next_value)):
            raise ValueError("Missing next value")

        # Biten deneyin odulune sonraki deneyin degerini ekleme
        advantages = torch.empty(len(self))
        gae = 0.0
        for i in reversed(range(len(self))):
            if dones[i]:
                next_value = gae = 0.0
            delta = rewards[i] + gamma * next_value - values[i]
            gae = delta + gamma * gae_lambda * gae
            advantages[i] = gae
            next_value = values[i]

        returns = advantages + torch.tensor(values)
        return (torch.stack(local), torch.stack(states), torch.stack(actions),
                torch.stack(logs), advantages, returns)
