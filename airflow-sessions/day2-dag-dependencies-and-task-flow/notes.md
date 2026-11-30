# Day 2 — Writing DAGs and Scheduling

## What You Will Learn

1. **DAG file structure** — the anatomy of every DAG file
2. **Task dependencies** — wiring tasks together with `>>`
3. **Scheduling** — when and how often a DAG runs
4. **Running the DAG** — trigger, test, and watch it in the UI

---

## Concept 1 — DAG File Structure

Every DAG file has the same 4 parts:

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# Part 1 — default_args: settings applied to every task
default_args = {
    'owner': 'hariom',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

# Part 2 — DAG definition: the pipeline metadata
with DAG(
    dag_id='my_dag',
    default_args=default_args,
    schedule='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    # Part 3 — Tasks: the actual work
    task_a = PythonOperator(task_id='task_a', python_callable=lambda: print("A"))
    task_b = PythonOperator(task_id='task_b', python_callable=lambda: print("B"))

    # Part 4 — Dependencies: the order tasks run in
    task_a >> task_b
```

---

## Concept 2 — Task Dependencies

The `>>` operator means "runs after". Read it left to right:

```python
# A then B then C — sequential
task_a >> task_b >> task_c

# A triggers B and C in parallel — fan-out
task_a >> [task_b, task_c]

# B and C must both finish before D — fan-in
[task_b, task_c] >> task_d

# Diamond — fan-out then fan-in
task_a >> [task_b, task_c] >> task_d
```

```
# Diamond in the UI Graph view:
      task_a
     /      \
 task_b    task_c
     \      /
      task_d
```

---

## Concept 3 — Scheduling

The `schedule` parameter controls when the DAG runs. Two formats:

### Shorthand

| Schedule | When it runs |
|---|---|
| `'@daily'` | Every day at midnight UTC |
| `'@hourly'` | Every hour |
| `'@weekly'` | Every Sunday midnight |
| `'@monthly'` | First day of each month |
| `'@once'` | Exactly once |
| `None` | Never — only manual trigger |

### Cron expression

```
'0 6 * * *'      →  6:00 AM every day
'0 6 * * 1-5'    →  6:00 AM Monday–Friday only
'0 */4 * * *'    →  Every 4 hours
'30 8 1 * *'     →  8:30 AM on the 1st of every month
```

Cron format: `minute  hour  day-of-month  month  day-of-week`

### Key DAG parameters

| Parameter | What it does |
|---|---|
| `start_date` | Earliest date the DAG can run for |
| `catchup=False` | Do NOT backfill missed runs since `start_date` — only run from now |
| `retries` | How many times to retry a failed task |
| `retry_delay` | How long to wait before retrying |

> **Always set `catchup=False`** unless you explicitly need backfilling. Without it, Airflow will create one run for every missed interval since `start_date`.

---

## Concept 4 — Day 2 DAG File

File location: `airflow-project/dags/day2_simple_dag.py`

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'hariom',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    dag_id='day2_simple_dag',
    default_args=default_args,
    description='Day 2 — simple 3-task pipeline with scheduling',
    schedule='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['day2'],
) as dag:

    def extract():
        print("Extracting data from source...")

    def transform():
        print("Transforming data...")

    def load():
        print("Loading data to destination...")

    task_extract = PythonOperator(task_id='extract', python_callable=extract)
    task_transform = PythonOperator(task_id='transform', python_callable=transform)
    task_load = PythonOperator(task_id='load', python_callable=load)
    task_notify = BashOperator(task_id='notify',
                               bash_command='echo "Pipeline finished at $(date)"')

    task_extract >> task_transform >> task_load >> task_notify
```

**What this DAG does:**
```
extract  →  transform  →  load  →  notify
```
Runs every day at midnight. Each step runs only after the previous one succeeds.

---

## Concept 5 — Running the DAG

### Step 1 — Place the DAG file in the right folder

The Scheduler reads from `$AIRFLOW_HOME/dags/` which is:

```
airflow-project/airflow-home/dags/
```

Save your DAG file there. The file is already in place:

```
airflow-project/airflow-home/dags/day2_simple_dag.py
```

> **The DAG does not appear instantly.** The Scheduler polls the `dags/` folder every ~30 seconds. After saving a new file, wait 30–60 seconds then refresh `http://localhost:8080` — it will appear. This is normal behaviour, not an error.

### Step 2 — Test a single task (no DB record)

```bash
airflow tasks test day2_simple_dag extract 2024-01-01
```

You will see the task's print output directly in the terminal. Use this every time you write a new task.

### Step 3 — Trigger the full DAG

```bash
airflow dags unpause day2_simple_dag
airflow dags trigger day2_simple_dag
```

### Step 4 — Watch it in the UI

Open `http://localhost:8080` → click `day2_simple_dag` → Grid view → green squares = success.

Click any square → **Log** to see the print output from that task.

---

## File Structure

```
airflow-project/
├── airflow-env/              ← Python virtualenv
├── airflow-home/             ← AIRFLOW_HOME (airflow.cfg dags_folder points here)
│   ├── airflow.cfg
│   ├── airflow.db
│   ├── logs/
│   └── dags/                 ← Scheduler reads from here — put DAGs here
│       └── day2_simple_dag.py  ✓
└── dags/                     ← Source DAG files edited in VS Code
    └── day2_simple_dag.py
```

**Workflow:** Edit DAG in `airflow-project/dags/` using VS Code → copy to `airflow-project/airflow-home/dags/` → wait 30 seconds → appears in UI.

---

## Summary

| Concept | Key takeaway |
|---|---|
| DAG file structure | 4 parts: imports → default_args → DAG definition → tasks + dependencies |
| `>>` operator | `A >> B` means B runs after A succeeds |
| `[B, C]` in dependencies | Fan-out (A triggers both) or fan-in (both must finish before D) |
| `schedule='@daily'` | Runs once per day at midnight UTC |
| Cron syntax | `'0 6 * * *'` = 6 AM daily, `'0 6 * * 1-5'` = 6 AM weekdays only |
| `catchup=False` | Never backfill — only run from now forward |
| `airflow tasks test` | Run one task immediately from CLI, no DB record — use during development |
| `airflow dags trigger` | Manually trigger a full DAG run |
