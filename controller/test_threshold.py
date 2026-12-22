import unittest
from unittest.mock import Mock

from main import Service, Settings
from threshold import ThresholdController

RUN = "11111111-1111-4111-8111-111111111111"


def metrics(end, x=14, y=3, **changes):
    data = dict(run_id=RUN, junction_id="C", control_mode="threshold",
                window_end_s=end, source_emit_ts_ms=1000, sample_count=5,
                x_queue_avg=x, y_queue_avg=y)
    data.update(changes)
    return data


class TestThreshold(unittest.TestCase):
    def setUp(self):
        self.c = ThresholdController()

    def decide(self):
        self.assertIsNone(self.c.evaluate(metrics(5)))
        return self.c.evaluate(metrics(10))

    def apply(self):
        msg = self.decide()
        self.assertTrue(self.c.handle_feedback(dict(
            **msg, status="applied", applied_sim_s=80, actual_plan_id="favor_x")))

    def test_density(self):
        self.assertEqual([self.c.classify_density(n) for n in [4, 5, 9, 10]],
                         ["low", "medium", "medium", "high"])

    def test_x(self):
        self.assertEqual(self.decide()["plan_id"], "favor_x")
        self.assertEqual(self.c.current_plan, "fixed")
        self.assertIsNone(self.c.evaluate(metrics(15)))

    def test_y(self):
        self.c.evaluate(metrics(5, 2, 10))
        self.assertEqual(self.c.evaluate(metrics(10, 7, 10))["plan_id"], "favor_y")

    def test_close_queues(self):
        for t in [5, 10, 15]:
            self.assertIsNone(self.c.evaluate(metrics(t, 12, 11)))

    def test_fixed(self):
        for t in [5, 10]:
            self.assertIsNone(self.c.evaluate(metrics(t, control_mode="fixed")))

    def test_gap(self):
        self.c.evaluate(metrics(5))
        self.assertIsNone(self.c.evaluate(metrics(15)))

    def test_duplicate(self):
        self.c.evaluate(metrics(5))
        self.assertIsNone(self.c.evaluate(metrics(5)))
        self.assertEqual(self.c.x_counter, 1)

    def test_incomplete(self):
        self.c.evaluate(metrics(5))
        self.c.evaluate(metrics(10, sample_count=4))
        self.assertIsNone(self.c.evaluate(metrics(15)))

    def test_invalid(self):
        for x in [-1, float("nan"), None, True]:
            self.assertIsNone(self.c.evaluate(metrics(5, x)))
            self.c = ThresholdController()

    def test_cooldown(self):
        self.apply()
        self.assertFalse(self.c.can_change_plan(159))
        self.assertTrue(self.c.can_change_plan(160))

    def test_exit(self):
        self.apply()
        self.c.evaluate(metrics(160, 7, 3))
        self.assertIsNone(self.c.evaluate(metrics(165, 6, 3)))
        self.assertEqual(self.c.evaluate(metrics(170, 6, 3))["plan_id"], "fixed")

    def test_rejected(self):
        msg = self.decide()
        self.assertFalse(self.c.handle_feedback({**msg, "decision_id": "other",
                                                "status": "rejected"}))
        self.assertTrue(self.c.handle_feedback({**msg, "status": "rejected"}))
        self.assertIsNone(self.c.pending)
        self.assertEqual(self.c.current_plan, "fixed")

    def test_isolation_timeout(self):
        cfg = Settings()
        sent = []
        svc = Service(cfg, Mock(), sent.append)
        for j in ["A", "B", "C"]:
            svc.process(cfg.metrics, metrics(5, junction_id=j))
        self.assertFalse(sent)
        svc.process(cfg.metrics, metrics(10))
        self.assertEqual(len(sent), 1)
        svc.deadlines[(RUN, "C")] = 0
        svc.expire()
        self.assertIsNone(svc.states[(RUN, "C")].pending)

    def test_replay(self):
        first = self.decide()
        self.assertEqual(first["decision_id"], self.c.pending_decision_id)
        self.assertEqual(self.c.pending_plan, "favor_x")
        self.c = ThresholdController()
        self.assertEqual(first["decision_id"], self.decide()["decision_id"])

    def test_failed_and_stale(self):
        msg = self.decide()
        self.assertFalse(self.c.handle_feedback(dict(
            **msg, status="applied", applied_sim_s=9, actual_plan_id="favor_x")))
        self.assertTrue(self.c.handle_feedback(dict(**msg, status="failed")))
        self.assertIsNone(self.c.evaluate(metrics(5)))
        self.assertIsNone(self.c.evaluate(metrics(15)))
        self.assertEqual(self.c.evaluate(metrics(20))["plan_id"], "favor_x")

    def test_feedback_service(self):
        for late in (False, True):
            cfg = Settings()
            sent = []
            logger = Mock()
            svc = Service(cfg, logger, sent.append)
            for end in (5, 10):
                svc.process(cfg.metrics, metrics(end))
            key = (RUN, "C")
            msg = dict(**sent[0], status="applied", applied_ts_ms=2000,
                       actual_plan_id="favor_x", applied_sim_s=80)
            svc.process(cfg.applied, {**msg, "actual_plan_id": "fixed"})
            self.assertIn(key, svc.deadlines)
            if late:
                svc.deadlines[key] = 0
            svc.process(cfg.applied, msg)
            svc.process(cfg.applied, msg)
            self.assertNotIn(key, svc.deadlines)
            self.assertEqual(svc.states[key].current_plan, "fixed" if late else "favor_x")
            self.assertEqual(logger.log.call_count, 2)
            self.assertEqual(logger.log.call_args.args[1], "timeout" if late else "applied")

    def test_independent_runs(self):
        other = "22222222-2222-4222-8222-222222222222"
        cfg = Settings()
        sent = []
        svc = Service(cfg, Mock(), sent.append)
        for end in (5, 10):
            svc.process(cfg.metrics, metrics(end))
            svc.process(cfg.metrics, metrics(end, 2, 14, run_id=other))
        self.assertEqual([(m["run_id"], m["plan_id"]) for m in sent],
                         [(RUN, "favor_x"), (other, "favor_y")])
        svc.process(cfg.applied, {**sent[0], "run_id": other, "status": "failed"})
        self.assertEqual(len(svc.deadlines), 2)

    def test_bad_messages(self):
        cfg = Settings()
        sent = []
        svc = Service(cfg, Mock(), sent.append)
        for msg in (None, {}, metrics(5, run_id=[]), metrics(5, junction_id="")):
            svc.process(cfg.metrics, msg)
        self.assertFalse(svc.states)
        for end in (5, 10, 15):
            svc.process(cfg.metrics, metrics(end, source_emit_ts_ms=2 ** 63))
        self.assertFalse(sent)

    def test_cooldown_resets_streak(self):
        self.apply()
        for end in (150, 155, 160):
            self.assertIsNone(self.c.evaluate(metrics(end, 2, 14)))
        self.assertEqual(self.c.evaluate(metrics(165, 2, 14))["plan_id"], "favor_y")

    def test_invalid_config(self):
        for cfg in (Settings(window=5, step=2), Settings(timeout=float("nan"))):
            with self.assertRaises(ValueError):
                cfg.parameters()


if __name__ == "__main__":
    unittest.main()
