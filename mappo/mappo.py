import torch
from torch import nn

from .actor import Actor
from .buffer import RolloutBuffer
from .config import JUNCTIONS
from .critic import Critic


def policy_loss(log_probs, old_logs, advantages, clip):
    # Her ajanin olasilik oranini ayri sinirla
    ratio = (log_probs - old_logs).exp()
    limited = ratio.clamp(1 - clip, 1 + clip)
    return -torch.minimum(ratio * advantages, limited * advantages).mean()


class MAPPO:
    def __init__(self, learning_rate=0.0003, gamma=0.99, gae_lambda=0.95,
                 clip=0.2, entropy_weight=0.01, epochs=4, batch_size=32, input_size=8,
                 identity=False):
        if not (learning_rate > 0 and 0 <= gamma <= 1 and 0 <= gae_lambda <= 1
                and 0 < clip < 1 and entropy_weight >= 0 and epochs > 0 and batch_size > 0):
            raise ValueError("Invalid MAPPO settings")
        self.gamma = gamma
        self.gae_lambda = gae_lambda
        self.clip = clip
        self.entropy_weight = entropy_weight
        self.epochs = epochs
        self.batch_size = batch_size
        self.input_size = input_size
        self.actor = Actor(input_size, identity)
        self.critic = Critic(input_size * len(JUNCTIONS))
        self.actor_optimizer = torch.optim.Adam(self.actor.parameters(), lr=learning_rate)
        self.critic_optimizer = torch.optim.Adam(self.critic.parameters(), lr=learning_rate)
        self.buffer = RolloutBuffer(input_size)

    @torch.no_grad()
    def act(self, local, state):
        policy = self.actor(torch.as_tensor(local, dtype=torch.float32))
        actions = policy.sample()
        value = self.critic(torch.as_tensor(state, dtype=torch.float32))
        return actions.tolist(), policy.log_prob(actions).tolist(), value.item()

    @torch.no_grad()
    def predict(self, local):
        # Canli kararda ortak duruma ihtiyac yok
        policy = self.actor(torch.as_tensor(local, dtype=torch.float32))
        return policy.probs.argmax(dim=-1).tolist()

    def update(self, next_state=None):
        next_value = None
        if next_state is not None:
            with torch.no_grad():
                next_value = self.critic(torch.as_tensor(next_state, dtype=torch.float32)).item()

        local, states, actions, old_logs, advantages, returns = self.buffer.batch(
            self.gamma, self.gae_lambda, next_value)
        if len(advantages) > 1:
            advantages = (advantages - advantages.mean()) / (advantages.std(unbiased=False) + 1e-8)

        totals = dict(actor_loss=0.0, critic_loss=0.0, entropy=0.0)
        size = len(self.buffer)
        for _ in range(self.epochs):
            # Ayni saniyedeki uc karari birlikte isle
            for idx in torch.randperm(size).split(self.batch_size):
                policy = self.actor(local[idx])
                logs = policy.log_prob(actions[idx])
                entropy = policy.entropy().mean()
                loss = policy_loss(logs, old_logs[idx], advantages[idx, None], self.clip)
                actor_loss = loss - self.entropy_weight * entropy
                critic_loss = nn.functional.mse_loss(self.critic(states[idx]), returns[idx])
                if not torch.isfinite(actor_loss + critic_loss):
                    raise ValueError("Invalid loss")

                self.actor_optimizer.zero_grad()
                self.critic_optimizer.zero_grad()
                actor_loss.backward()
                critic_loss.backward()
                nn.utils.clip_grad_norm_(self.actor.parameters(), 0.5, error_if_nonfinite=True)
                nn.utils.clip_grad_norm_(self.critic.parameters(), 0.5, error_if_nonfinite=True)
                self.actor_optimizer.step()
                self.critic_optimizer.step()

                weight = len(idx) / (size * self.epochs)
                totals["actor_loss"] += actor_loss.item() * weight
                totals["critic_loss"] += critic_loss.item() * weight
                totals["entropy"] += entropy.item() * weight

        self.buffer.clear()
        return totals
