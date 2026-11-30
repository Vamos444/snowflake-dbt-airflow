# Day 2 — Practice Exercises: Writing DAGs and Scheduling

> All exercises use the DAG file at `airflow-project/airflow-home/dags/`.
> Estimated total time: 60–75 minutes.

---

## Pre-Check

Confirm Airflow is running:

```bash
# In WSL — activate venv and set AIRFLOW_HOME
source /mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-env/bin/activate
export AIRFLOW_HOME=/mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-home

airflow dags list
```

Open `http://localhost:8080` and confirm the UI loads.

---

## Exercise 1 — Run the Day 2 DAG

The file `day2_simple_dag.py` is already in `airflow-home/dags/`.

### Step 1: Verify it appears in the UI

Wait up to 60 seconds after Airflow starts, then refresh `http://localhost:8080`. You should see `day2_simple_dag` in the list.

### Step 2: Test each task individually

```bash
airflow tasks test day2_simple_dag extract 2024-01-01
airflow tasks test day2_simple_dag transform 2024-01-01
airflow tasks test day2_simple_dag load 2024-01-01
```

**Checkpoint:** Each task prints its message and exits cleanly. No errors. These runs do not appear in the UI.

### Step 3: Trigger the full DAG

```bash
airflow dags unpause day2_simple_dag
airflow dags trigger day2_simple_dag
```

### Step 4: Watch the Grid View

Go to `http://localhost:8080` → click `day2_simple_dag` → Grid tab → watch all 4 squares turn green.

Click any green square → Log → confirm you see the `print()` output from that task.

**Checkpoint:** All 4 tasks show green. Logs show the print messages.

---

## Exercise 2 — Change the Schedule

### Step 1: Open the DAG file in VS Code

File: `airflow-project/airflow-home/dags/day2_simple_dag.py`

### Step 2: Change the schedule to run every 2 minutes (for testing)

```python
schedule='*/2 * * * *',   # every 2 minutes
```

Save the file. Wait ~30 seconds for the Scheduler to reload it.

### Step 3: Verify the schedule changed in the UI

In the DAG list, the Schedule column for `day2_simple_dag` should now show `*/2 * * * *`.

### Step 4: Wait and watch

Wait 2–4 minutes. Without triggering manually, the DAG should auto-run on the schedule. Watch new run columns appear in the Grid View.

### Step 5: Change it back

Revert to `schedule='@daily'` when done.

**Checkpoint:** The DAG ran at least once automatically on the 2-minute schedule without manual triggering.

---

## Exercise 3 — Add a Parallel Branch

Modify `day2_simple_dag.py` to load data to two destinations in parallel after transform, then notify after both finish.

### Target dependency graph:
```
extract → transform → load_snowflake ─┐
                                       ├→ notify
                    → load_s3        ─┘
```

### Step 1: Add two new task functions

```python
def load_snowflake():
    print("Loading data to Snowflake...")

def load_s3():
    print("Loading data to S3...")
```

### Step 2: Create the two new operators

```python
task_load_snowflake = PythonOperator(
    task_id='load_snowflake',
    python_callable=load_snowflake,
)

task_load_s3 = PythonOperator(
    task_id='load_s3',
    python_callable=load_s3,
)
```

### Step 3: Update the dependency chain

Replace:
```python
task_extract >> task_transform >> task_load >> task_notify
```

With:
```python
task_extract >> task_transform >> [task_load_snowflake, task_load_s3] >> task_notify
```

Remove the old `task_load` task entirely.

### Step 4: Trigger and verify

```bash
airflow dags trigger day2_simple_dag
```

In the UI → Graph tab: confirm `load_snowflake` and `load_s3` both branch from `transform` and converge into `notify`.

**Checkpoint:** Graph View shows the diamond pattern. Grid View shows 5 green squares. `load_snowflake` and `load_s3` run at the same time.

---

## Exercise 4 — Intentionally Break a Task and Observe Failure Cascade

### Step 1: Add a failure to the transform task

```python
def transform():
    print("Transforming data...")
    raise ValueError("Simulated failure in transform!")
```

Save the file and trigger the DAG:

```bash
airflow dags trigger day2_simple_dag
```

### Step 2: Observe the failure cascade in Grid View

- `extract` → green (success)
- `transform` → red (failed)
- `load_snowflake` → orange-red (upstream_failed)
- `load_s3` → orange-red (upstream_failed)
- `notify` → orange-red (upstream_failed)

### Step 3: Read the error log

Click the red `transform` square → Log → find the `ValueError: Simulated failure in transform!` traceback.

### Step 4: Fix the task

Revert `transform` back to the working version.

### Step 5: Clear and re-run

Click the red `transform` task in the Grid → **Clear Task** → confirm. Airflow resets `transform` and all downstream tasks and re-runs them.

**Checkpoint:** After clearing, all tasks turn green.

---

## Exercise 5 — Add Retries to a Task

### Step 1: Set retries on the transform task only (overrides default_args)

```python
task_transform = PythonOperator(
    task_id='transform',
    python_callable=transform,
    retries=2,
    retry_delay=timedelta(seconds=10),  # short delay for testing
)
```

### Step 2: Add a counter to simulate intermittent failure

```python
attempt_count = 0

def transform():
    global attempt_count
    attempt_count += 1
    print(f"Transform attempt {attempt_count}")
    if attempt_count < 3:
        raise ValueError(f"Failing on attempt {attempt_count}")
    print("Transform succeeded on attempt 3!")
    attempt_count = 0
```

### Step 3: Trigger and watch

Trigger the DAG and watch `transform` in the Grid View:
- It will show orange (`up_for_retry`) twice, then green on the third attempt
- Each retry waits 10 seconds

**Checkpoint:** `transform` shows green after retries. The Log for `transform` shows all three attempts including the two failures.

---

## Exercise 6 — Explore the CLI

Run these commands and observe what each returns:

```bash
# List all DAGs and their schedules
airflow dags list

# List all tasks in the DAG
airflow tasks list day2_simple_dag

# Show run history
airflow dags list-runs --dag-id day2_simple_dag

# Pause the DAG (stops scheduled runs)
airflow dags pause day2_simple_dag

# Confirm it is paused — check the UI toggle
# Unpause it again
airflow dags unpause day2_simple_dag
```

**Checkpoint:** You can list tasks, see run history, and pause/unpause from the CLI without touching the UI.

---

## Stretch Goals

1. **Add `email_on_failure=True`** to `default_args` and add an SMTP connection in the UI (Admin → Connections). Trigger a failure and check if Airflow tries to send an alert.

2. **Use `depends_on_past=True`** — Add `'depends_on_past': True` to `default_args`. Trigger two manual runs quickly. Observe that the second run waits for the first to finish before starting.

3. **Explore `airflow.cfg`** — Open `airflow-home/airflow.cfg` and find:
   - `dags_folder` — confirm it points to your dags directory
   - `executor` — what executor is configured?
   - `sql_alchemy_conn` — what database is Airflow using?

4. **Add a task that actually writes a file** — Replace the `load` task's `print` with:
   ```python
   def load():
       with open('/tmp/output.txt', 'w') as f:
           f.write("pipeline ran successfully")
       print("Written to /tmp/output.txt")
   ```
   After the DAG runs, check `/tmp/output.txt` exists in WSL.
