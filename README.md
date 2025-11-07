Perfect, Vishu — that’s *exactly* what a professional open-source or internal engineering project needs 💯.
Below is a complete, ready-to-use **README.md** for your `QueueCTL` system that explains **everything** — from architecture and logic to testing, automation, and edge-case handling.

You can copy-paste this directly into a file named **`README.md`** in your project root (`FLAM_Backend/README.md`).

---

# 🧠 QueueCTL — Advanced Background Job Queue System

**QueueCTL** is a lightweight Python-based **job queue manager** built for background task execution, prioritization, retries, and fault-tolerant scheduling.
It supports:

* ✅ **Multiple worker processes**
* 🔁 **Automatic retry with exponential backoff**
* 🕓 **Scheduled/future execution**
* ⚖️ **Job prioritization**
* ☠️ **Dead Letter Queue (DLQ)**
* 🧪 **Automated edge-case testing**

---

## 🚀 Features

| Category           | Description                                                            |
| ------------------ | ---------------------------------------------------------------------- |
| **Job Scheduling** | Queue jobs with command, priority, and delay or schedule (`run_at`)    |
| **Workers**        | Background or foreground execution, multi-worker concurrency supported |
| **Retries**        | Failed jobs automatically retried with exponential backoff             |
| **Timeouts**       | Jobs killed after specified timeout                                    |
| **DLQ**            | Failed jobs (after max retries) are moved to a Dead Letter Queue       |
| **Logging**        | Each job has its own log file (`logs/job_id.log`)                      |
| **CLI Tools**      | Intuitive CLI for enqueueing, viewing, and clearing jobs               |
| **Testing Suite**  | Fully automated testing for success, retry, scheduling, and fairness   |

---

## ⚙️ Project Structure

```
FLAM_Backend/
│
├── queuectl.py              # Main CLI entry point
├── worker.py                # Worker logic for job processing
├── store.py                 # SQLite-backed job store implementation
├── config.py                # Configuration and constants
├── utils.py                 # Utility functions (time, ID, etc.)
├── logs/                    # Per-job logs (auto-generated)
├── queuectl.db              # SQLite database (auto-generated)
├── test_edge_cases.py       # Automated end-to-end test suite
└── README.md                # This documentation file
```

---

## 🧩 How It Works — Core Logic

### 1. Enqueueing Jobs

Each job is a JSON payload like:

```json
{
  "command": "echo Hello World",
  "id": "job_1",
  "priority": 2,
  "timeout": 10,
  "max_retries": 3,
  "run_at": "2025-11-07T10:30:00"
}
```

Jobs are stored in `queuectl.db` (SQLite). Higher priority = earlier execution.

---

### 2. Worker Execution

Each worker:

* Picks one pending job.
* Runs its shell command.
* Logs the result to `logs/<job_id>.log`.
* Marks the job as:

  * ✅ `completed` if success (exit code 0)
  * ⚠️ `pending` if failed (retry scheduled)
  * ☠️ `dead` if retries exhausted (moved to DLQ)

Workers can be started as:

```bash
python queuectl.py worker start --count 1 --foreground
```

or multiple in parallel:

```bash
python queuectl.py worker start --count 3
```

---

### 3. Retry & Backoff

If a job fails, it is retried after a delay:

```
delay = backoff_base ** attempts
```

For example, with base = 2 and 3 attempts:

```
Attempt 1 → 2s delay
Attempt 2 → 4s delay
Attempt 3 → move to DLQ
```

---

### 4. Dead Letter Queue (DLQ)

Failed jobs after all retries are stored as **dead**.

You can inspect or retry them:

```bash
python queuectl.py dlq list
python queuectl.py dlq retry job_fail
```

---

## 🧱 Command Reference

| Command                                                  | Description                       |
| -------------------------------------------------------- | --------------------------------- |
| `python queuectl.py enqueue '{"command": "echo hi"}'`    | Add new job                       |
| `python queuectl.py worker start --count 1`              | Start background worker(s)        |
| `python queuectl.py worker start --count 3 --foreground` | Run 3 live workers in parallel    |
| `python queuectl.py worker stop`                         | Stop all workers                  |
| `python queuectl.py list --state pending`                | View jobs by state                |
| `python queuectl.py dlq list`                            | View dead jobs                    |
| `python queuectl.py dlq retry job_id`                    | Move job back to queue            |
| `python queuectl.py metrics`                             | Show queue statistics             |
| `python queuectl.py clear`                               | Clear all jobs, logs, and workers |

---

## 🧪 Test Suite Overview

File: **`test_edge_cases.py`**

This script automatically runs **end-to-end tests** for all queue scenarios.
It validates:

| Test Name                 | Description                                   |
| ------------------------- | --------------------------------------------- |
| `Reset Environment`       | Clears DB and logs                            |
| `Normal Job Success`      | Tests successful command execution            |
| `Failed Job + DLQ`        | Ensures failed jobs move to DLQ after retries |
| `DLQ Retry Flow`          | Retries a dead job and verifies it runs again |
| `Scheduled Job Execution` | Verifies `run_at` scheduling works            |
| `Priority Ordering`       | Ensures higher priority jobs run first        |
| `Timeout Handling`        | Confirms job timeout logic works              |
| `Multi-Worker Fairness`   | Ensures multiple workers share jobs fairly    |

---

### 🧭 Phase-Based Execution

#### **Phase 1 — Single-Worker Edge Cases**

Runs all individual tests using one worker.

#### **Phase 2 — Multi-Worker Fairness**

Spawns multiple concurrent workers to ensure scheduling distribution.

Each phase prints its own summary and timing.

---

## 🧰 How to Run Tests

### 🔹 1. Run All Tests (Automated)

```bash
python test_edge_cases.py
```

This:

* Clears environment.
* Runs all phases.
* Prints colored summaries like:

```
PASS Normal Job Success     0.68s
PASS Timeout Handling       3.12s
PASS Multi-Worker Fairness  5.01s
✅ Passed: 8   ❌ Failed: 0   ⏱ Total: 19.34s
```

---

### 🔹 2. Run Manually (Step by Step)

#### Step 1 — Clear Environment

```bash
python queuectl.py clear
```

#### Step 2 — Enqueue Jobs

```bash
python queuectl.py enqueue "{\"command\": \"echo Manual Test\", \"id\": \"job_manual\", \"priority\": 3}"
```

#### Step 3 — Start Worker

```bash
python queuectl.py worker start --count 1 --foreground
```

#### Step 4 — Check Logs & Status

```bash
python queuectl.py status
python queuectl.py list
```

#### Step 5 — Inspect Dead Letter Queue

```bash
python queuectl.py dlq list
```

---

## ⚙️ How to Check Edge Cases

### ✅ Timeout Example

```bash
python queuectl.py enqueue "{\"command\": \"timeout /t 5\", \"id\": \"job_timeout\", \"timeout\": 2}"
python queuectl.py worker start --count 1 --foreground
```

→ Should fail after 2 seconds and move to DLQ after retries.

---

### ✅ Priority Example

```bash
python queuectl.py enqueue "{\"command\": \"echo Low\", \"id\": \"low\", \"priority\": 1}"
python queuectl.py enqueue "{\"command\": \"echo High\", \"id\": \"high\", \"priority\": 5}"
python queuectl.py worker start --count 1 --foreground
```

→ Job “High” should execute before “Low”.

---

### ✅ Multi-Worker Example

```bash
python queuectl.py enqueue "{\"command\": \"echo Job 1\", \"id\": \"job1\"}"
python queuectl.py enqueue "{\"command\": \"echo Job 2\", \"id\": \"job2\"}"
python queuectl.py enqueue "{\"command\": \"echo Job 3\", \"id\": \"job3\"}"

python queuectl.py worker start --count 3 --foreground
```

→ Multiple workers (different PIDs) should each process part of the queue.

---

## 📊 How to Interpret Logs

Each job creates a log file:

```
logs/<job_id>.log
```

Example:

```
===== 2025-11-07T09:10:22 =====
Worker: worker-14200
Command: echo Successful job!
Exit code: 0
Runtime: 0.002s

STDOUT:
Successful job!
```

---

## 🧠 Internals — Logic Flow Diagram

```
[ Enqueue Job ] 
      ↓
[ Store in SQLite ]
      ↓
[ Worker Loop ]
  ├── Pick next pending job (by priority)
  ├── Execute → Success → Completed ✅
  ├── Execute → Failure → Retry 🔁
  └── Retries exhausted → DLQ ☠️
```

---

## 🧩 Configuration (via CLI)

| Config         | Description                  | Example                                        |
| -------------- | ---------------------------- | ---------------------------------------------- |
| `backoff_base` | Retry delay base (default 2) | `python queuectl.py config set backoff_base 3` |
| `max_retries`  | Default retry attempts       | `python queuectl.py config set max_retries 5`  |
| `timeout`      | Default per-job timeout      | `python queuectl.py config set timeout 10`     |

---

## 🧱 Requirements

| Dependency    | Description              |
| ------------- | ------------------------ |
| Python ≥ 3.8  | Required                 |
| Click         | CLI framework            |
| SQLite3       | Default database backend |
| Windows/Linux | Supported OS             |

Install dependencies:

```bash
pip install click
```

---

## 🧪 Developer Notes

* To inspect the job queue manually:

  ```bash
  sqlite3 queuectl.db "SELECT id, state, priority, attempts FROM jobs;"
  ```

* Logs are safe to delete anytime; system regenerates the folder on the next run.

* On Windows, you can view running worker PIDs with:

  ```bash
  tasklist | find "python"
  ```

---

## 🏁 Conclusion

**QueueCTL** is a complete background processing engine for Python developers who want:

* Simple, fast job scheduling
* Reliable retry/backoff logic
* Multi-worker concurrency
* Robust test coverage with reproducible results

The automated test suite (`test_edge_cases.py`) ensures full reliability for both **single** and **multi-worker** scenarios.

---

### 💡 Maintained by:

**Surya Vishwanth Karri**
Computer Science Engineer | Software Developer
Amrita Vishwa Vidyapeetham
suryavishwanth8055@gmail.com

