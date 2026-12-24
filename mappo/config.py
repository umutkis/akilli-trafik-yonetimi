import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NETWORK = ROOT / "sumo_network"
SIGNALS = json.loads((NETWORK / "signal_plans.json").read_text())
GROUPS = json.loads((ROOT / "spark_streaming/lane_groups.json").read_text())
JUNCTIONS = tuple(SIGNALS["green_seconds"])
PLANS = ("fixed", "favor_x", "favor_y")
CYCLE = SIGNALS["cycle_s"]
WINDOW = 5
END = 900

# A yan yolundaki iki kesim ve B kavsaginin surekli acik baglantisi
UPSTREAM = ("-24137623#9_0", "-1376113539#8_0")
CONNECTOR = "-420358485#1_0"
EXTRA_FIELDS = ("upstream_near_avg", "upstream_far_avg", "connector_avg")
