import argparse
import hashlib
import json
from pathlib import Path

from .config import JUNCTIONS, PLANS, ROOT
from .train import NEW_FIELDS, load


def export(checkpoint, output):
    model, stats, history = load(checkpoint)
    if not model.actor.identity or model.input_size != len(NEW_FIELDS):
        raise ValueError("Expected an actor with junction identities")
    # Canli servise sadece karar icin gerekli katmanlari aktar
    layers = [dict(weight=layer.weight.tolist(), bias=layer.bias.tolist())
              for layer in model.actor.network if hasattr(layer, "weight")]
    data = dict(fields=NEW_FIELDS, plans=PLANS, junctions=JUNCTIONS, layers=layers,
                mean=stats["mean"].tolist(), std=stats["std"].tolist(),
                update=len(history), source=hashlib.sha256(checkpoint.read_bytes()).hexdigest())
    output.write_text(json.dumps(data, allow_nan=False, separators=(",", ":")))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("--output", type=Path, default=ROOT / "mappo/actor_live.json")
    args = parser.parse_args()
    export(args.checkpoint, args.output)
