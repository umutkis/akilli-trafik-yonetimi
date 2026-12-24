import math


def shared_reward(queue, waiting, completed, weights=(1, 1, 1)):
    a, b, c = weights
    reward = -a * queue - b * waiting + c * completed
    if not math.isfinite(reward):
        raise ValueError("Invalid reward")
    return reward


def traffic_reward(waiting, completed, weights=(1, 1), scales=(1, 1)):
    # Durus maliyeti arac-saniye olarak zaten kuyrugu icerir
    if not all(math.isfinite(x) and x > 0 for x in scales):
        raise ValueError("Invalid reward scale")
    if not all(math.isfinite(x) and x >= 0 for x in (waiting, completed, *weights)):
        raise ValueError("Invalid reward input")
    w, f = weights
    wait_scale, flow_scale = scales
    result = f * completed / flow_scale - w * waiting / wait_scale
    if not math.isfinite(result):
        raise ValueError("Invalid reward")
    return result
