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
        self.ready = {}
        self.timeout = float(os.getenv("SYNC_TIMEOUT_S", "15"))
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
        if self.control_mode not in ("threshold", "mappo"):
            return "sabit modda komut uygulanmaz"
        if command["junction_id"] not in self.tls_ids:
            return "bilinmeyen kavsak"
        if command["plan_id"] not in VALID_PLANS:
            return "bilinmeyen plan"
        end = command["window_end_s"]
        if type(end) is not int or end <= 0:
            return "gecersiz pencere"
        if self.control_mode == "mappo" and (end % 80 != 75 or sim_time > end + 5):
            return "cevrim kacirildi"
        age = sim_time - end
        if age < 0 or age > MAX_AGE_S:
            return "komutun suresi gecmis"
        return ""

    def receive(self, sim_time, timeout=0):
        for records in self.consumer.poll(timeout_ms=timeout).values():
            for record in records:
                try:
                    command = json.loads(record.value)
                    if (not isinstance(command, dict) or command.get("run_id") != self.run_id
                            or command.get("control_mode", "threshold") != self.control_mode):
                        continue
                    junction = command.get("junction_id")
                    if command.get("sync") and self.control_mode == "threshold":
                        if junction in self.tls_ids and command["window_end_s"] <= sim_time:
                            self.ready[junction] = command["window_end_s"]
                        continue
                    command = {name: command[name] for name in FIELDS}
                    if not isinstance(command["decision_id"], str):
                        continue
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
            if sim_time % 80:
                continue
            command = self.pending.pop(tls_id, None)
            if command is None and self.control_mode != "mappo":
                continue
            # Komut gelmezse onceki onceligi sonraki cevrime tasima
            if command is None:
                print(f"MAPPO fallback {sim_time} {tls_id}", flush=True)
            plan = command["plan_id"] if command else "fixed"
            if traci.trafficlight.getNextSwitch(tls_id) != sim_time:
                raise RuntimeError("Unexpected cycle boundary")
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
            if command:
                self.report(command, "applied" if ok else "failed", detail, sim_time, actual)
            if not ok:
                traci.trafficlight.setProgram(tls_id, "fixed")
                traci.trafficlight.setPhase(tls_id, 0)
                raise RuntimeError("SUMO signal verification failed")

    def step(self, sim_time):
        self.receive(sim_time)
        # Spark gecikmesinde simulasyon saatini sinirli sure beklet
        checkpoints = (75,) if self.control_mode == "mappo" else (25, 50, 75)
        stop = int(os.getenv("SIM_END_S", "900"))
        if sim_time % 80 in checkpoints and (sim_time + 79) // 80 * 80 < stop:
            deadline = time.monotonic() + self.timeout
            while time.monotonic() < deadline:
                if self.control_mode == "mappo":
                    if all(j in self.pending for j in self.tls_ids):
                        break
                elif all(self.ready.get(j) == sim_time for j in self.tls_ids):
                    break
                self.receive(sim_time, 50)
            else:
                print(f"Sync timeout {sim_time}", flush=True)
        if sim_time < stop:
            self.apply(sim_time)

    def close(self):
        for command in self.pending.values():
            self.report(command, "rejected", "simulasyon bitti")
        self.producer.close()
        self.consumer.close()