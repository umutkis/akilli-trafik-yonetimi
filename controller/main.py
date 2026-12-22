import argparse
import json
import logging
import time
import uuid

from config import Settings
from threshold import ThresholdController
from decision_logger import DecisionLogger
from kafka_client import KafkaClient


class Service:
    def __init__(self, cfg, logger, send):
        self.cfg = cfg
        self.logger = logger
        self.send = send
        self.params = cfg.parameters()
        self.states = {}
        self.deadlines = {}

    def process(self, topic, msg):
        if not isinstance(msg, dict):
            return
        if not isinstance(msg.get("run_id"), str):
            return
        try:
            run = uuid.UUID(msg["run_id"])
        except ValueError:
            return
        junction = msg.get("junction_id")
        if not run.int or not isinstance(junction, str) or not junction.strip():
            return
        key = msg["run_id"], junction
        if topic == self.cfg.applied:
            self.feedback(key, msg)
            return
        if topic != self.cfg.metrics or msg.get("control_mode") != "threshold":
            return
        if key not in self.states:
            self.states[key] = ThresholdController(**self.params)
        decision = self.states[key].evaluate(msg)
        if decision:
            self.logger.log(decision, "requested")
            self.send(decision)
            self.deadlines[key] = time.monotonic() + self.cfg.timeout
            logging.info("Requested %s %s", key, decision["plan_id"])

    def feedback(self, key, msg):
        # Sadece bu servisin bekledigi komutun yanitini kabul et
        state = self.states.get(key)
        if not state or not state.pending:
            return
        if time.monotonic() >= self.deadlines[key]:
            self.expire()
            return
        pending = state.pending
        status = msg.get("status")
        if status not in ("applied", "failed", "rejected"):
            return
        stamp = msg.get("applied_ts_ms")
        if status == "applied" and (type(stamp) is not int or not 0 <= stamp < 2 ** 63):
            return
        if status != "applied" and (stamp is not None or msg.get("applied_sim_s") is not None):
            return
        if not isinstance(msg.get("status_detail", ""), str):
            return
        if msg.get("actual_plan_id") is not None and not isinstance(msg["actual_plan_id"], str):
            return
        if state.handle_feedback(msg):
            self.deadlines.pop(key, None)
            self.logger.log(pending, status, status_detail=msg.get("status_detail", ""),
                            actual_plan_id=msg.get("actual_plan_id"),
                            applied_ts_ms=msg.get("applied_ts_ms"),
                            applied_sim_s=msg.get("applied_sim_s"))
            logging.info("Feedback %s %s", key, status)

    def expire(self):
        # Burada gercek zaman, cooldown icin simulasyon zamani kullanilir
        for key, deadline in list(self.deadlines.items()):
            if time.monotonic() >= deadline:
                state = self.states[key]
                self.logger.log(state.pending, "timeout")
                state.handle_feedback({**state.pending, "status": "timeout"})
                del self.deadlines[key]
                logging.warning("Feedback timeout %s", key)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--import-run", help="SUMO run UUID")
    parser.add_argument("--seconds", type=int)
    args = parser.parse_args()
    cfg = Settings()
    logger = DecisionLogger(cfg)
    if args.import_run:
        if not args.seconds:
            parser.error("--seconds is required")
        print("Imported trips:", logger.import_run(args.import_run, args.seconds))
        return

    client = KafkaClient(cfg)
    service = Service(cfg, logger, client.send)
    ready = False
    try:
        while True:
            batch = client.consumer.poll(timeout_ms=500)
            if not ready and client.consumer.assignment():
                logging.info("Controller ready")
                ready = True
            for records in batch.values():
                for record in records:
                    try:
                        msg = json.loads(record.value)
                    except (ValueError, TypeError):
                        logging.warning("Invalid JSON at offset %s", record.offset)
                        continue
                    service.process(record.topic, msg)
            if batch:
                client.consumer.commit()
            service.expire()
    finally:
        client.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    main()
