# Day 2 — Interview Solutions: Writing DAGs and Scheduling

---

**A1** — Every DAG file has four parts in this order:

1. **Imports** — `from airflow import DAG`, operators, `datetime`
2. **`default_args`** — a dict of settings applied to every task (owner, retries, retry_delay)
3. **DAG definition** — the `with DAG(...)` block with `dag_id`, `schedule`, `start_date`, `catchup`
4. **Tasks + dependencies** — `PythonOperator`, `BashOperator`, etc., and the `>>` chain

---

**A2** — `default_args` is a dictionary passed to the DAG that applies its values to every task as defaults. Each task can override them individually if needed.

Three common keys:

| Key | What it controls |
|---|---|
| `owner` | Who owns this DAG — shown in the UI, used for filtering |
| `retries` | How many times to retry a failed task before marking it permanently failed |
| `retry_delay` | How long to wait between retry attempts (`timedelta(minutes=5)`) |

Other valid keys: `email`, `email_on_failure`, `email_on_retry`, `depends_on_past`.

---

**A3** — `task_a >> task_b` sets `task_b` as downstream of `task_a` — `task_b` runs only after `task_a` succeeds.

Four-task chain:
```python
extract >> transform >> load >> notify
```

---

**A4** — Fan-out from `transform` to two parallel tasks, then fan-in to `notify`:

```python
extract >> transform >> [load_snowflake, load_s3] >> notify
```

`[load_snowflake, load_s3]` means both run in parallel after `transform`. `notify` waits for **both** to succeed before running.

---

**A5** — `catchup` controls whether Airflow creates runs for every missed schedule interval between `start_date` and now when a DAG is first enabled.

- `catchup=False` — only create runs going forward from now. **Use this by default.**
- `catchup=True` — create one run for every interval since `start_date`

With `start_date=datetime(2023, 1, 1)` and `schedule='@daily'`, enabling the DAG today (roughly 2 years later) with `catchup=True` would trigger ~730 DAG runs simultaneously. This floods the Executor, hammers the Metadata DB, and likely crashes downstream systems.

If you genuinely need historical backfilling, use `airflow dags backfill --start-date X --end-date Y` to control it explicitly.

---

**A6** — Both schedule a daily run, but:

- `'@daily'` — shorthand for `'0 0 * * *'` — runs at **midnight UTC** every day, no flexibility
- `'0 6 * * *'` — cron expression — runs at **6:00 AM UTC** every day, full control over timing

Use cron syntax when:
- You need a specific time other than midnight/top-of-hour
- You need day-of-week restrictions (`0 6 * * 1-5` = weekdays only)
- You need multiple times per day (`0 6,18 * * *` = 6am and 6pm)

---

**A7** — Cron translations:

| Expression | Meaning |
|---|---|
| `0 6 * * *` | 6:00 AM every day |
| `0 6 * * 1-5` | 6:00 AM Monday through Friday only |
| `0 */4 * * *` | Every 4 hours (midnight, 4am, 8am, noon, 4pm, 8pm) |
| `30 8 1 * *` | 8:30 AM on the 1st of every month |

Cron format: `minute  hour  day-of-month  month  day-of-week`

---

**A8** — Two most likely causes:

**1. The Scheduler hasn't polled yet**
The Scheduler polls the dags folder every ~30 seconds. If you check at 10 seconds, it simply hasn't picked it up yet. Wait 60 seconds and refresh.

Diagnose: run `airflow dags list` from the CLI — if the DAG appears there but not in the UI, it's just a browser cache issue. Force-refresh.

**2. The DAG file has a syntax or import error**
If there's a Python error in the file, the Scheduler silently skips it. The DAG never appears.

Diagnose: run `python your_dag_file.py` directly — if it throws an exception, that's the error. Also check the Scheduler logs at `$AIRFLOW_HOME/logs/scheduler/`.

---

**A9** — With `task_a >> [task_b, task_c] >> task_d`:

- `task_b` fails → enters `failed` state
- `task_c` is **not affected** — it runs independently of `task_b`. It will succeed or fail on its own.
- `task_d` enters `upstream_failed` — it requires **both** `task_b` and `task_c` to succeed. Since `task_b` failed, `task_d` never runs.

This is the fan-in behaviour: `task_d` has two upstream dependencies and both must succeed.

---

**A10** —

| Command | What it does |
|---|---|
| `airflow dags unpause my_dag` | Removes the paused flag — the DAG will now run on its schedule |
| `airflow dags trigger my_dag` | Creates an immediate manual run right now, regardless of schedule |

A DAG **cannot run on its schedule while paused**. New DAGs are always created in a paused state. You must unpause first before the Scheduler will create scheduled runs for it.

`trigger` creates a one-off run at any time — it does not unpause the DAG. You can trigger a paused DAG manually but it will still not run on schedule.

---

**A11** — The first scheduled run executes at **midnight on Jan 2, 2024** (00:00 UTC Jan 2), not Jan 1.

Airflow uses **interval-based scheduling**. A `@daily` DAG with `start_date=2024-01-01` represents the interval `[2024-01-01, 2024-01-02)`. The run for that interval is triggered at the **end** of the interval — midnight Jan 2 — and gets `execution_date=2024-01-01`.

This is the most common Airflow gotcha: `start_date` is the start of the first interval, not when the first run fires. The first scheduled run always fires one interval after `start_date`.

---

**A12** — `airflow tasks test <dag_id> <task_id> <date>` runs a single task immediately in your terminal.

Two reasons to use it during development:

1. **Fast feedback loop** — no waiting for the Scheduler, no queuing through the Executor. You see output instantly in your terminal. Great for catching `print()` output or exceptions the moment you write the task.

2. **No side effects on the DB** — the run is not recorded in the Metadata Database, so it doesn't create phantom run history in the UI. You can run it 20 times while debugging without polluting the Grid View.

---

**A13** — Colour meanings:

| Task | Colour | Meaning |
|---|---|---|
| `extract` | Green | Succeeded |
| `transform` | Red | Failed — raised an exception |
| `load` | Orange-red | `upstream_failed` — never ran because `transform` failed |
| `notify` | Orange-red | `upstream_failed` — same reason |

**What to do next:**
1. Click the red `transform` square → click **Log** → find the exception and traceback
2. Fix the root cause in the DAG file
3. Click the red `transform` task → **Clear Task** → Airflow resets `transform` and all downstream `upstream_failed` tasks
4. The tasks re-run automatically

Always fix the root `failed` task. Never try to clear only the `upstream_failed` tasks — they will just fail again because their upstream is still broken.

---

**A14** — The problem is three `PythonOperator` instances all with `task_id='process'`. Task IDs must be unique within a DAG.

What happens: Airflow raises a `DuplicateTaskIdFound` exception when loading the DAG file. The DAG fails to import and never appears in the UI. The Scheduler logs will show the import error.

Fix — use unique task IDs:
```python
for i in range(3):
    PythonOperator(
        task_id=f'process_{i}',    # process_0, process_1, process_2
        python_callable=process,
    )
```

---

**A15** — Use `ExternalTaskSensor`. It makes DAG B wait until a specific task in DAG A has completed successfully before proceeding.

```python
from airflow.sensors.external_task import ExternalTaskSensor

wait_for_dag_a = ExternalTaskSensor(
    task_id='wait_for_dag_a',
    external_dag_id='dag_a',
    external_task_id='final_task',   # the last task in DAG A
    mode='poke',                     # checks every poke_interval seconds
    poke_interval=60,                # check every 60 seconds
    timeout=3600,                    # give up after 1 hour
)

wait_for_dag_a >> do_actual_work
```

DAG B starts at 6am but its first task (`wait_for_dag_a`) simply waits until DAG A's `final_task` shows `success` for the same `execution_date`. Once that happens, DAG B proceeds.
