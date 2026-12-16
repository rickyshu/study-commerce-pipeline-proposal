"""Manual local replay. Each DAG run uses a separate Kafka topic."""
from datetime import timedelta
import hashlib
import json
from pathlib import Path
import subprocess

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator, get_current_context

ROOT = Path(__file__).resolve().parents[1]


def execute_step(action, batch):
    run = get_current_context()["run_id"]
    topic = "retail.airflow." + hashlib.sha256(run.encode()).hexdigest()[:20]
    cmd = [str(ROOT / ".venv/bin/python"), "scripts/stream.py", action,
           "--topic", topic, "--batch", batch]
    result = subprocess.run(cmd, cwd=ROOT, check=True, stdout=subprocess.PIPE,
                            text=True, timeout=240)
    report = json.loads(result.stdout.splitlines()[-1])
    print(json.dumps(report))
    if action == "consume":
        factor = 1 if batch == "first" else 2
        expected = dict(confirmed=10000*factor, received=10000*factor,
                        unique_ids=9804, rejected=46*factor, accepted_unique=9758, conflicts=0)
        for key, value in expected.items():
            if report[key] != value:
                raise ValueError(f"{key}: expected {value}, received {report[key]}")
    return report


with DAG("retail_replay", schedule=None, catchup=False, max_active_runs=1,
         start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Seoul"),
         dagrun_timeout=timedelta(minutes=20), tags=["local", "retail"]) as dag:
    previous = None
    for batch in ("first", "second"):
        for action in ("send", "consume"):
            step = PythonOperator(task_id=f"{action}_{batch}", python_callable=execute_step,
                                  op_args=[action, batch])
            if previous is not None:
                previous >> step
            previous = step
