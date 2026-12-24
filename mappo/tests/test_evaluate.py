import tempfile
import unittest
from pathlib import Path

from mappo.config import JUNCTIONS
from mappo.evaluate import (METRICS, MODES, Measurements, check_seeds, compare,
                            summary, trip_metrics)


class TestEvaluation(unittest.TestCase):
    def setUp(self):
        self.rows = [dict(scenario="normal", seed=2001, mode=mode, route_id="same",
                          **dict.fromkeys(METRICS, value))
                     for mode, value in zip(MODES, (10, 5, 8))]

    def test_validation_seeds(self):
        history = [dict(runs=[dict(seed=1001)])]
        check_seeds([2001, 2002, 2003], history)
        for seeds in ([42], [1000], [1001], [2001, 2001], []):
            with self.assertRaises(ValueError):
                check_seeds(seeds, history)

    def test_unmatched_routes(self):
        self.rows[-1]["route_id"] = "different"
        with self.assertRaises(ValueError):
            compare(self.rows)
        with self.assertRaises(ValueError):
            compare(self.rows[:2])

    def test_comparison(self):
        self.rows[0]["stops"] = 0
        pairs = {(p["reference"], p["metric"]): p for p in compare(self.rows)}
        self.assertEqual(pairs["fixed", "wait_s"]["improvement"], 20)
        self.assertEqual(pairs["fixed", "speed_mps"]["improvement"], -20)
        self.assertEqual(pairs["threshold", "wait_s"]["improvement"], -60)
        self.assertEqual(pairs["fixed", "stops"]["unit"], "absolute")
        self.assertEqual(pairs["fixed", "stops"]["improvement"], -8)

    def test_variation(self):
        other = [dict(row, seed=2002) for row in self.rows]
        other[-1]["wait_s"] = 10
        row = summary(compare(self.rows + other))[0]
        self.assertEqual(row["mean"], 10)
        self.assertAlmostEqual(row["std"], 200 ** 0.5)

    def test_boundary(self):
        # 80. saniyedeki olcum ilk plani degistiremez
        m = Measurements("threshold")
        j = JUNCTIONS[0]
        m.windows = [(75, j, 14, 3), (80, j, 14, 3)]
        self.assertEqual(m.threshold(80), [0, 0, 0])
        self.assertEqual(m.threshold(160), [1, 0, 0])
        m.feedback({j: dict(actual_plan_id="favor_x", applied_sim_s=160)})
        self.assertEqual(m.controllers[j].current_plan, "favor_x")
        self.assertIsNone(m.controllers[j].pending)

    def test_vehicle_counts(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "trips.xml"
            path.write_text('<tripinfos><tripinfo waitingTime="6" duration="30" '
                            'waitingCount="2"/></tripinfos>')
            row = trip_metrics(path, 10, 7, 1)
            self.assertEqual((row["completed"], row["unfinished"], row["not_departed"]), (1, 6, 3))
            self.assertEqual(row["wait_s"], 6)
            with self.assertRaises(ValueError):
                trip_metrics(path, 10, 7, 2)
