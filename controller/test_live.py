import json
import os
import unittest
import uuid
from pathlib import Path
from unittest.mock import Mock, patch

from inference import Actor, FIELDS, Policy, load_actor
from main import Service, Settings

ROOT = Path(__file__).resolve().parents[1]
FILE = ROOT / "mappo/actor_live.json"


class TestLive(unittest.TestCase):
    def setUp(self):
        self.actor = Actor(FILE)
        self.row = dict.fromkeys(FIELDS, 0)
        self.row.update(run_id=str(uuid.uuid4()), junction_id=self.actor.junctions[0],
                        control_mode="mappo", sample_count=5, cycle_s=75,
                        source_emit_ts_ms=1000, window_end_s=75)

    def test_mode(self):
        cfg = Settings()
        with patch.dict(os.environ, ACTOR_FILE=str(FILE)):
            mappo = Service(cfg, Mock(), Mock(), "mappo")
        threshold = Service(cfg, Mock(), Mock())
        threshold.process(cfg.metrics, self.row)
        mappo.process(cfg.metrics, dict(self.row, control_mode="threshold"))
        mappo.process(cfg.metrics, dict(self.row, control_mode="fixed"))
        self.assertFalse(threshold.states)
        self.assertFalse(mappo.states)

    def test_decision(self):
        policy = Policy(self.actor)
        self.assertIsNone(policy.evaluate(dict(self.row, window_end_s=70)))
        cmd = policy.evaluate(self.row)
        self.assertEqual(cmd["reason"], "mappo update=75")
        self.assertIsNone(policy.evaluate(self.row))
        feedback = dict(cmd, status="applied", actual_plan_id=cmd["plan_id"], applied_sim_s=80)
        self.assertFalse(policy.handle_feedback(dict(feedback, applied_sim_s=81)))
        self.assertTrue(policy.handle_feedback(feedback))
        self.assertIsNone(policy.evaluate(self.row))
        self.assertIsNotNone(policy.evaluate(dict(self.row, window_end_s=155)))

    def test_fallback(self):
        with patch.dict(os.environ, ACTOR_FILE="missing.json"):
            self.assertIsNone(load_actor())
        with self.assertRaises(ValueError):
            Actor(FILE, "invalid")
        self.assertEqual(Policy(None).evaluate(self.row)["plan_id"], "fixed")
        del self.row["connector_avg"]
        self.assertEqual(Policy(self.actor).evaluate(self.row)["plan_id"], "fixed")

    def test_boundaries(self):
        from producer.signal_controller import SignalController
        c = SignalController.__new__(SignalController)
        c.control_mode = "mappo"
        c.tls_ids = self.actor.junctions
        command = Policy(self.actor).evaluate(self.row)
        self.assertTrue(c.check(command, 74))
        self.assertFalse(c.check(command, 80))
        self.assertTrue(c.check(command, 81))
        self.assertTrue(c.check(dict(command, plan_id="unknown"), 75))
        c.pending = {}
        with patch("producer.signal_controller.traci.trafficlight") as lights:
            lights.getNextSwitch.return_value = 96
            lights.getNextSwitch.side_effect = [80, 96] * 3
            lights.getProgram.return_value = "fixed"
            lights.getPhase.return_value = 0
            lights.getAllProgramLogics.return_value = [Mock(programID="fixed", phases=[Mock(duration=16)])]
            c.apply(79)
            lights.setProgram.assert_not_called()
            c.apply(80)
            self.assertEqual(lights.setProgram.call_count, 3)
            for call in lights.setProgram.call_args_list:
                self.assertEqual(call.args[1], "fixed")

    def test_window(self):
        # Spark oturumu acmadan pencere hesabini denetle
        with patch.dict(os.environ, LANE_GROUPS_FILE=str(ROOT / "spark_streaming/lane_groups.json")):
            from spark_streaming.metrics_job import summarize, GROUPS
        from mappo.observations import observations
        samples = {}
        for i, j in enumerate(self.actor.junctions):
            lanes = [dict(lane_id=k, queue_len=1) for k in GROUPS[j]["x"] + GROUPS[j]["y"]]
            samples[j] = [dict(control_mode="mappo", vehicle_count=t, queue_len=3,
                               mean_speed_ms=t / 3, occupancy_pct=0.4, waiting_time_s=4,
                               program="fixed", lanes=lanes, emit_ts_ms=t, extra=[i,t,0])
                          for t in range(1, 6)]
        local, _ = observations(samples, 75, True)
        for i, j in enumerate(self.actor.junctions):
            window = dict(enumerate(samples[j], 71))
            key = self.row["run_id"], j, 75
            self.assertEqual(tuple(summarize(key, window)[k] for k in FIELDS), local[i])
            del window[73]
            self.assertNotIn("vehicle_avg", summarize(key, window))

    def test_last_cycle(self):
        cfg = Settings()
        with patch.dict(os.environ, ACTOR_FILE=str(FILE)):
            service = Service(cfg, Mock(), Mock(), "mappo")
        service.process(cfg.metrics, dict(self.row, sim_end_s=80))
        service.send.assert_not_called()
        service.process(cfg.metrics, dict(self.row, sim_end_s=81))
        service.send.assert_called_once()
