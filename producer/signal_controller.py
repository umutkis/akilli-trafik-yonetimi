import json
import os
import time

import traci
from kafka import KafkaConsumer, KafkaProducer, TopicPartition

PLANS_TOPIC = os.getenv("KAFKA_TOPIC_SIGNAL_PLANS", "signal.plans")
APPLIED_TOPIC = os.getenv("KAFKA_TOPIC_SIGNAL_APPLIED", "signal.applied")
MAX_AGE_S = float(os.getenv("PLAN_MAX_AGE_S", "30"))
VALID_PLANS = ("fixed", "favor_x", "favor_y")
FIELDS = (
    "decision_id", "run_id", "junction_id", "window_end_s",
    "source_emit_ts_ms", "decided_ts_ms", "plan_id", "reason",
)


class SignalController:
    def __init__(self, bootstrap, run_id, control_mode, tls_ids):
        self.run_id = run_id
        self.control_mode = control_mode
        self.tls_ids = tls_ids
        self.pending = {}
        self.seen = set()
        self.last_phase = {}
        self.consumer = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False)
        partitions = [TopicPartition(PLANS_TOPIC, p) for p in self.consumer.partitions_for_topic(PLANS_TOPIC)]
        self.consumer.assign(partitions)
        self.consumer.seek_to_end()
        for partition in partitions:
            self.consumer.position(partition)
        self.producer = KafkaProducer(bootstrap_servers=bootstrap)

    def report(self, command, status, detail="", sim_time=None, actual_plan=None):
        message = dict(command)
        applied = status == "applied"
        message.update({
            "status": status,
            "status_detail": detail,
            "applied_ts_ms": int(time.time() * 1000) if applied else None,
            "applied_sim_s": sim_time if applied else None,
            "actual_plan_id": actual_plan,
        })
        key = f"{command.get('run_id')}|{command.get('junction_id')}".encode("utf-8")
        self.producer.send(APPLIED_TOPIC, key=key, value=json.dumps(message).encode("utf-8"))
        print(f"karar {status}: {str(command.get('junction_id'))[-12:]} {command.get('plan_id')} {detail}", flush=True)

    def check(self, command, sim_time):
        if self.control_mode != "threshold":
            return "sabit modda komut uygulanmaz"
        if command["junction_id"] not in self.tls_ids:
            return "bilinmeyen kavsak"
        if command["plan_id"] not in VALID_PLANS:
            return "bilinmeyen plan"
        age = sim_time - command["window_end_s"]
        if age < 0 or age > MAX_AGE_S:
            return "komutun suresi gecmis"
        return ""

    def receive(self, sim_time):
        for records in self.consumer.poll(timeout_ms=0).values():
            for record in records:
                try:
                    command = json.loads(record.value)
                    command = {name: command[name] for name in FIELDS}
                except (ValueError, KeyError, TypeError):
                    print("gecersiz komut atlandi", flush=True)
                    continue
                if command["run_id"] != self.run_id or command["decision_id"] in self.seen:
                    continue
                self.seen.add(command["decision_id"])
                try:
                    problem = self.check(command, sim_time)
                except TypeError:
                    problem = "gecersiz alan tipi"
                if problem:
                    self.report(command, "rejected", problem)
                    continue
                older = self.pending.get(command["junction_id"])
                if older:
                    self.report(older, "rejected", "yeni komut geldi")
                self.pending[command["junction_id"]] = command

    def apply(self, sim_time):
        for tls_id in self.tls_ids:
            phase = traci.trafficlight.getPhase(tls_id)
            cycle_start = phase == 0 and self.last_phase.get(tls_id, 0) != 0
            self.last_phase[tls_id] = phase
            if not cycle_start or tls_id not in self.pending:
                continue
            command = self.pending.pop(tls_id)
            plan = command["plan_id"]
            traci.trafficlight.setProgram(tls_id, plan)
            traci.trafficlight.setPhase(tls_id, 0)
            logic = next(l for l in traci.trafficlight.getAllProgramLogics(tls_id) if l.programID == plan)
            actual = traci.trafficlight.getProgram(tls_id)
            remaining = traci.trafficlight.getNextSwitch(tls_id) - sim_time
            ok = (
                actual == plan
                and traci.trafficlight.getPhase(tls_id) == 0
                and abs(remaining - logic.phases[0].duration) < 0.01
            )
            detail = f"faz0={remaining:.0f}s"
            self.report(command, "applied" if ok else "failed", detail, sim_time, actual)

    def step(self, sim_time):
        self.receive(sim_time)
        self.apply(sim_time)

    def close(self):
        for command in self.pending.values():
            self.report(command, "rejected", "simulasyon bitti")
        self.producer.flush()
        self.consumer.close()