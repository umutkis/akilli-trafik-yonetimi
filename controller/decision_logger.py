import json
import os
import uuid
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen


class DecisionLogger:
    def __init__(self, cfg):
        self.cfg = cfg
        self.password = os.environ["CLICKHOUSE_PASSWORD"]

    def insert(self, table, rows):
        if not rows:
            return
        # Parolayi sorgu metnine veya loglara ekleme
        sql = f"INSERT INTO {self.cfg.database}.{table} FORMAT JSONEachRow"
        data = "\n".join(json.dumps(r, allow_nan=False) for r in rows)
        req = Request(self.cfg.url.rstrip("/") + "/?" + urlencode({"query": sql}),
                      data=data.encode(), headers={"X-ClickHouse-User": self.cfg.user,
                                                  "X-ClickHouse-Key": self.password})
        with urlopen(req, timeout=15) as response:
            response.read()

    def log(self, decision, status, **details):
        self.insert("signal_decisions", [{**decision, **details, "status": status}])

    def import_run(self, run_id, seconds):
        # Ozet dosyasi SUMO kapandiktan sonra yazilir
        root = Path(self.cfg.results)
        run_id = str(uuid.UUID(run_id))
        summary = json.loads((root / f"summary_{run_id}.json").read_text())
        rows = [json.loads(line) for line in
                (root / f"trips_{run_id}.jsonl").read_text().splitlines() if line.strip()]
        if (seconds <= 0 or summary["run_id"] != run_id
                or any(row["run_id"] != run_id for row in rows)
                or len({row["vehicle_id"] for row in rows}) != len(rows)
                or len(rows) != summary["completed"] + summary["unfinished"]
                or len(rows) + summary["not_departed"] != summary["requested"]
                or sum(bool(r["completed"]) for r in rows) != summary["completed"]):
            raise ValueError("Inconsistent trip data")
        self.insert("trip_results", rows)
        self.insert("run_summary", [{**summary, "observation_s": seconds}])
        return len(rows)
