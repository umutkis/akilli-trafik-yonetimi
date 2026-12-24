from torch import nn

from .config import JUNCTIONS


class Critic(nn.Module):
    # Uc kavsagin ortak durumu icin tek deger hesapla
    def __init__(self, input_size=8 * len(JUNCTIONS)):
        super().__init__()
        self.network = nn.Sequential(
            nn.Linear(input_size, 256), nn.Tanh(),
            nn.Linear(256, 128), nn.Tanh(),
            nn.Linear(128, 1)
        )

    def forward(self, states):
        return self.network(states).squeeze(-1)
