# Day 1 — Practice Exercises: Airflow Introduction and Setup

> All exercises build toward a working local Airflow installation with your first DAG running.
> Estimated total time: 60–75 minutes.

---

## Pre-Check

Confirm Python is installed:

```bash
python --version
# Expected: Python 3.8 – 3.12
```

---

## Exercise 1 — Install Airflow

### Step 1: Create and activate a virtual environment

```bash
# Windows (PowerShell)
python -m venv airflow-env
airflow-env\Scripts\activate

# Mac / Linux
python -m venv airflow-env
source airflow-env/bin/activate
```

You should see `(airflow-env)` prefix in your terminal prompt.

### Step 2: Set the Airflow home directory

```bash
# Windows (PowerShell)
$env:AIRFLOW_HOME = "C:\Users\<your-username>\airflow"
mkdir $env:AIRFLOW_HOME

# Mac / Linux
export AIRFLOW_HOME=~/airflow
mkdir -p $AIRFLOW_HOME
```

### Step 3: Install Airflow with constraints

```bash
pip install "apache-airflow==2.10.4" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.4/constraints-3.11.txt"
```

Replace `3.11` with your Python minor version. This takes 3–5 minutes.

### Step 4: Initialize the database

```bash
airflow db migrate
```

### Step 5: Create an admin user

```bash
airflow users create \
  --username admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com \
  --password admin
```

### Step 6: Verify

```bash
airflow version
airflow dags list
```

**Checkpoint:** `airflow version` prints `2.10.4`. `airflow dags list` shows example DAGs (if examples are enabled in config).

---

## Exercise 2 — Start Airflow Services

You need two separate terminal windows, both with the virtual environment activated and `AIRFLOW_HOME` set.

### Terminal 1 — Scheduler

```bash
airflow scheduler
```

Leave it running. You will see log lines like:
```
[2024-01-01 06:00:00] INFO - Starting the scheduler
[2024-01-01 06:00:00] INFO - Processing file ...
```

### Terminal 2 — Web Server

```bash
airflow webserver --port 8080
```

Open `http://localhost:8080` and log in with `admin` / `admin`.

**Checkpoint:** The Airflow UI loads. You see the DAG list page (may show example DAGs or be empty).

---

## Exercise 3 — Write Your First DAG

### Step 1: Create the dags folder

```bash
mkdir -p $AIRFLOW_HOME/dags
```

### Step 2: Create the DAG file

Create `$AIRFLOW_HOME/dags/day1_hello_pipeline.py` with this content:

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'data-team',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    dag_id='day1_hello_pipeline',
    default_args=default_args,
    description='First DAG — three tasks in sequence',
    schedule='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['day1', 'example'],
) as dag:

    def extract():
        print("Step 1: Extracting data from source...")
        print("Imagine this connects to an API or database.")
        return "extracted_data"

    def transform():
        print("Step 2: Transforming data...")
        print("Imagine this cleans and reshapes the extracted data.")

    def load():
        print("Step 3: Loading data to destination...")
        print("Imagine this writes to Snowflake or S3.")

    task_extract = PythonOperator(
        task_id='extract',
        python_callable=extract,
    )

    task_transform = PythonOperator(
        task_id='transform',
        python_callable=transform,
    )

    task_load = PythonOperator(
        task_id='load',
        python_callable=load,
    )

    task_notify = BashOperator(
        task_id='notify',
        bash_command='echo "Pipeline complete at $(date)"',
    )

    task_extract >> task_transform >> task_load >> task_notify
```

### Step 3: Wait for the Scheduler to pick it up

Wait 30–60 seconds, then refresh the UI.

**Checkpoint:** `day1_hello_pipeline` appears in the DAG list.

---

## Exercise 4 — Test a Single Task from the CLI

Before triggering the full DAG, test each task individually.

### Open a third terminal (with venv activated and AIRFLOW_HOME set)

```bash
# Test the extract task
airflow tasks test day1_hello_pipeline extract 2024-01-01
```

Expected output in your terminal:
```
[2024-01-01] INFO - Executing <Task(PythonOperator): extract>
Step 1: Extracting data from source...
Imagine this connects to an API or database.
[2024-01-01] INFO - Done. Returned value was: extracted_data
```

```bash
# Test the transform task
airflow tasks test day1_hello_pipeline transform 2024-01-01

# Test the load task
airflow tasks test day1_hello_pipeline load 2024-01-01
```

**Checkpoint:** All three tasks run and print their messages. No errors. These runs do NOT appear in the UI — that is expected.

---

## Exercise 5 — Trigger the Full DAG and Watch It Run

### Step 1: Unpause the DAG (new DAGs are paused by default)

```bash
airflow dags unpause day1_hello_pipeline
```

Or click the toggle switch next to `day1_hello_pipeline` in the UI.

### Step 2: Trigger a manual run

```bash
airflow dags trigger day1_hello_pipeline
```

Or click the ▶ button in the UI.

### Step 3: Watch the Grid View

In the UI:
1. Click `day1_hello_pipeline`
2. Click the **Grid** tab
3. Watch the task squares turn green one by one (extract → transform → load → notify)

### Step 4: Read the task logs

Click any green task square → click **Log** → read the full output including your `print()` statements.

**Checkpoint:** All 4 tasks show green (success) in the Grid View. Logs show the print messages from each task.

---

## Exercise 6 — Intentionally Break a Task and Observe Failure

### Step 1: Edit the DAG to introduce a failure

In `day1_hello_pipeline.py`, change the `transform` function:

```python
def transform():
    print("Step 2: Transforming data...")
    raise ValueError("Simulated transform failure!")
```

Save the file and wait ~30 seconds for the Scheduler to reload it.

### Step 2: Trigger the DAG again

```bash
airflow dags trigger day1_hello_pipeline
```

### Step 3: Observe the failure cascade in the UI

In Grid View:
- `extract` → green (success)
- `transform` → red (failed) — after retries
- `load` → orange-red (upstream_failed)
- `notify` → orange-red (upstream_failed)

### Step 4: Read the failure log

Click the red `transform` square → click **Log** → find the `ValueError: Simulated transform failure!` traceback.

### Step 5: Fix the task

Revert the `transform` function back to the working version:

```python
def transform():
    print("Step 2: Transforming data...")
    print("Imagine this cleans and reshapes the extracted data.")
```

### Step 6: Clear the failed run and re-run

In the UI: click the failed `transform` task → click **Clear Task** → confirm. Airflow resets the task and all downstream `upstream_failed` tasks, then re-runs them.

**Checkpoint:** After clearing, all 4 tasks turn green.

---

## Exercise 7 — Add a Parallel Branch

Modify the DAG to run `load_snowflake` and `load_s3` in **parallel** after `transform`, then run `notify` after both finish.

```python
task_extract >> task_transform >> [task_load_snowflake, task_load_s3] >> task_notify
```

### Add two new tasks to your DAG:

```python
def load_snowflake():
    print("Loading to Snowflake...")

def load_s3():
    print("Loading to S3...")

task_load_snowflake = PythonOperator(
    task_id='load_snowflake',
    python_callable=load_snowflake,
)

task_load_s3 = PythonOperator(
    task_id='load_s3',
    python_callable=load_s3,
)
```

### Update the dependency chain:

```python
task_extract >> task_transform >> [task_load_snowflake, task_load_s3] >> task_notify
```

Save the file, wait for reload, trigger the DAG.

### In Graph View:

```
extract → transform → load_snowflake ─┐
                   → load_s3         ─┴→ notify
```

**Checkpoint:** In Grid View, `load_snowflake` and `load_s3` both show green. In Graph View, both run in parallel (branching from `transform`). `notify` only runs after both complete.

---

## Stretch Goals

1. **Add `email_on_failure=True`** to `default_args` and configure an SMTP connection in the Airflow UI (Admin → Connections). Trigger a failure and see if Airflow attempts to send an alert email.

2. **Use cron syntax** — Change `schedule='@daily'` to `schedule='0 6 * * 1-5'` (runs at 6am Monday–Friday). Verify the schedule string is correct using [crontab.guru](https://crontab.guru).

3. **Explore `airflow.cfg`** — Open `$AIRFLOW_HOME/airflow.cfg` and find these settings:
   - `executor` — what executor is currently configured?
   - `sql_alchemy_conn` — what database is Airflow using?
   - `dags_folder` — where does Airflow look for DAG files?

4. **Check the Metadata DB** — Open the SQLite database with any SQLite viewer and browse the `dag_run` and `task_instance` tables. Find the rows for your DAG runs and see the raw state values stored there.
