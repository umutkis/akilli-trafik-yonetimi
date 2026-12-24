import torch
from torch import nn
from torch.distributions import Categorical

from .config import JUNCTIONS, PLANS


class Actor(nn.Module):
    # Her kavsak ayni agi kendi gozlemiyle kullanir
    def __init__(self, input_size=8, identity=False):
        super().__init__()
        self.identity = identity
        if identity:
            self.register_buffer("ids", torch.eye(len(JUNCTIONS)), persistent=False)
            input_size += len(JUNCTIONS)
        self.network = nn.Sequential(
            nn.Linear(input_size, 128), nn.Tanh(),
            nn.Linear(128, 128), nn.Tanh(),
            nn.Linear(128, len(PLANS))
        )

    def forward(self, observations):
        # Son iki boyut kavsak ve gozlem, oncesinde toplu adimlar olabilir
        if self.identity:
            if observations.ndim < 2 or observations.size(-2) != len(JUNCTIONS):
                raise ValueError("Expected all junctions in network order")
            ids = self.ids.expand(*observations.shape[:-1], -1)
            observations = torch.cat((observations, ids), dim=-1)
        return Categorical(logits=self.network(observations))
