# PySpark Optimization Practice

## Dataset overview

Three related CSV files in the **e-commerce** domain (~90.5M rows total):

| File | Rows | Size (est.) | Role |
|---|---|---|---|
| `data/products.csv` | 500,000 | ~60 MB | Small dimension — broadcast join candidate |
| `data/customers.csv` | 10,000,000 | ~1.2 GB | Large dimension |
| `data/transactions.csv` | 80,000,000 | ~9 GB | Fact table |

### Relationships

```
customers (customer_id) ──< transactions >── products (product_id)
```

### Intentional data characteristics

| Characteristic | Where | Purpose |
|---|---|---|
| **Data skew** | `transactions.product_id` | First 50 products are "mega-sellers" with ~30 % of all rows |
| **Country skew** | `customers.country` / `transactions.shipping_country` | US = ~40 %, IN = ~25 %, rest split across 16 countries |
| **Large fact table** | `transactions.csv` | 80M rows — exercises reading strategy & schema declaration |
| **Small dimension** | `products.csv` | 500K rows — perfect broadcast join candidate |

---

## Setup

```bash
# 1 — generate the data (takes ~15–30 min depending on hardware)
python generate_data.py

# 2 — run exercises (needs PySpark installed)
pip install pyspark
spark-submit exercises.py
# or open exercises.py in a Jupyter/Databricks notebook
```

---

## Exercises

### Exercise 1 — Reading a Large CSV Efficiently
**File:** `exercises.py → exercise_1_read_large_csv()`

**Scenario:** You receive an 80M-row CSV. The naive `inferSchema=True` triggers two full scans.

**What to learn:**
- Always declare an explicit `StructType` schema
- `inferSchema=True` → 2× scan cost on large files
- Options: `dateFormat`, `mode=DROPMALFORMED`, `columnNameOfCorruptRecord`

**Key metric:** wall-clock time difference between both reads.

---

### Exercise 2 — Broadcast Join
**File:** `exercises.py → exercise_2_broadcast_join()`

**Scenario:** Join 80M transactions with the 500K-product dimension.

**What to learn:**
- Default join → `SortMergeJoin` (shuffle both sides)
- `F.broadcast(small_df)` → `BroadcastHashJoin` (no shuffle on small side)
- `spark.sql.autoBroadcastJoinThreshold` to auto-broadcast under a size limit
- Read the physical plan with `.explain(mode="formatted")`

**Key metric:** shuffle bytes in Spark UI before vs. after broadcast hint.

---

### Exercise 3 — Data Shuffling & Partitioning
**File:** `exercises.py → exercise_3_shuffling_and_partitioning()`

**Scenario:** Aggregate 80M transactions by `shipping_country`. Default 200 shuffle partitions cause many tiny tasks and one slow US-bucket task.

**What to learn:**
- `df.repartition(n, "key")` before `groupBy` colocates data, cuts inter-stage shuffle
- `spark.sql.shuffle.partitions` global knob vs. per-query repartition
- `coalesce(1)` before writing to avoid thousands of tiny output files
- AQE `coalescePartitions` merges small post-shuffle partitions automatically

**Key metric:** shuffle read/write bytes in stage details.

---

### Exercise 4 — Diagnosing & Fixing Data Skew
**File:** `exercises.py → exercise_4_data_skew()`

**Scenario:** `groupBy("product_id")` — 50 products hold 30 % of rows, so 50 tasks run 10–50× longer than the rest.

**What to learn:**
- Identify skew: `groupBy(key).count().orderBy(desc("count")).show(50)`
- **Salting:** append a random int `[0, N)` to the key, aggregate twice (phase-1 on salted key, phase-2 to collapse salt)
- AQE skew-join detection: `spark.sql.adaptive.skewJoin.enabled=true`
- When to salt manually vs. rely on AQE

**Key metric:** max task duration in stage timeline (should drop dramatically after salting).

---

### Exercise 5 — Full Optimized Pipeline
**File:** `exercises.py → exercise_5_full_pipeline()`

**Scenario:** Build a country×category revenue dashboard for 2024 completed orders.

**Combines all techniques:**
1. Explicit schema reads
2. Early predicate pushdown (filter before joins)
3. Broadcast join for the small products dimension
4. `repartition("customer_id")` before the large-to-large join
5. Skew-aware aggregation
6. Write output as Parquet partitioned by country

**Key metric:** total job duration and Spark UI SQL plan showing only `BroadcastHashJoin` for the product join.

---

## Spark UI tips

| What to look for | Where in Spark UI |
|---|---|
| Join strategy (broadcast vs. sort-merge) | SQL → query plan graph |
| Shuffle bytes | Stages → "Shuffle Read / Write" column |
| Skewed tasks | Stages → Timeline tab (one very tall blue bar) |
| Partition imbalance | Stages → Task Metrics → Input Size distribution |
| AQE decisions | SQL → AQE badges on nodes |
