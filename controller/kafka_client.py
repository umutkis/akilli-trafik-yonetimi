import json
import os


class KafkaClient:
    def __init__(self, cfg):
        from kafka import KafkaConsumer, KafkaProducer
        self.cfg = cfg
        # Ilk acilista eski deneylere komut gonderme
        self.consumer = KafkaConsumer(
            cfg.metrics, cfg.applied, bootstrap_servers=cfg.bootstrap,
            group_id=cfg.group, auto_offset_reset="latest",
            enable_auto_commit=False, max_poll_records=100
        )
        self.producer = KafkaProducer(bootstrap_servers=cfg.bootstrap, acks="all")

    def send(self, decision):
        key = f"{decision['run_id']}|{decision['junction_id']}".encode()
        self.producer.send(self.cfg.plans, key=key,
                           value=json.dumps(dict(decision, control_mode=os.getenv("SERVICE_MODE", "threshold"))).encode()).get(timeout=15)

    def close(self):
        self.consumer.close()
        self.producer.close()
