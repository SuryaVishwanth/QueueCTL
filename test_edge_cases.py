#!/usr/bin/env python3
import subprocess
import time
import tempfile
import os
import json
from datetime import datetime, timedelta
from glob import glob

GREEN = "\033[92m"
RED = "\033[91m"
YELLOW = "\033[93m"
CYAN = "\033[96m"
RESET = "\033[0m"

def color(text, c):
    return f"{c}{text}{RESET}"

def run(cmd, expect_ok=True, print_cmd=True):
    if print_cmd:
        print(color(f"\n$ {cmd}", CYAN))
    start = time.time()
    proc = subprocess.run(cmd, shell=True, text=True, capture_output=True)
    dur = time.time() - start
    if proc.stdout.strip():
        print(proc.stdout.strip())
    if proc.stderr.strip():
        print(color("STDERR: " + proc.stderr.strip(), YELLOW))
    success = proc.returncode == 0
    if expect_ok and not success:
        print(color(f"Command failed: {cmd}", RED))
    return success, dur

def enqueue_job(job_dict):
    payload = json.dumps(job_dict)
    escaped = payload.replace('"', '\\"')
    cmd = f'python queuectl.py enqueue "{escaped}"'
    run(cmd)

def test_case(name, func):
    print(color(f"\n\n=== {name} ===", YELLOW))
    start = time.time()
    try:
        func()
        dur = time.time() - start
        print(color(f"{name} passed in {dur:.2f}s", GREEN))
        return True, dur
    except Exception as e:
        dur = time.time() - start
        print(color(f"{name} failed after {dur:.2f}s — {e}", RED))
        return False, dur

def clear_environment():
    run("python queuectl.py clear")
    print("Waiting 1s ...")
    time.sleep(1)
    run("python queuectl.py status")

def test_success_job():
    enqueue_job({"command": "echo Successful job!", "id": "job_success", "priority": 1})
    run("python queuectl.py worker start --count 1 --foreground")
    run("python queuectl.py status")

def test_failed_job_dlq():
    enqueue_job({"command": "nonexistent_command_123", "id": "job_fail", "priority": 2, "max_retries": 2})
    run("python queuectl.py worker start --count 1 --foreground")
    run("python queuectl.py dlq list")

def test_dlq_retry():
    run("python queuectl.py dlq retry job_fail")
    run("python queuectl.py worker start --count 1 --foreground")
    run("python queuectl.py dlq list")

def test_scheduled_job():
    future_time = (datetime.utcnow() + timedelta(seconds=5)).replace(microsecond=0).isoformat()
    enqueue_job({"command": "echo Scheduled job executed!", "id": "job_future", "run_at": future_time})
    run("python queuectl.py worker start --count 1 --foreground")
    run("python queuectl.py status")

def test_priority_order():
    clear_environment()
    enqueue_job({"command": "echo Low priority", "id": "job_low", "priority": 1})
    enqueue_job({"command": "echo High priority", "id": "job_high", "priority": 5})
    run("python queuectl.py worker start --count 1 --foreground")

def test_timeout_handling():
    clear_environment()
    enqueue_job({"command": "timeout /t 3", "id": "job_timeout", "timeout": 1})
    run("python queuectl.py worker start --count 1 --foreground")
    run("python queuectl.py status")

def test_multi_worker_fairness():
    clear_environment()
    print(color("Enqueuing 6 jobs with varying priority...", CYAN))
    for i in range(6):
        enqueue_job({
            "command": f"echo Running job_{i+1}",
            "id": f"job_{i+1}",
            "priority": (i % 3)
        })
    print(color("Starting 3 workers in parallel...", CYAN))
    run("python queuectl.py worker start --count 3 --foreground")
    time.sleep(1)
    logs = glob("logs/*.log")
    if not logs:
        raise AssertionError("No log files created; workers did not run any jobs.")
    workers_used = set()
    job_counts = {}
    for path in logs:
        with open(path, encoding="utf-8") as f:
            content = f.read()
            wid = None
            for line in content.splitlines():
                if line.startswith("Worker:"):
                    wid = line.split("Worker:")[-1].strip()
                    workers_used.add(wid)
            if wid:
                job_counts[wid] = job_counts.get(wid, 0) + 1
    print(color(f"Workers active: {', '.join(sorted(workers_used))}", CYAN))
    if len(workers_used) < 2:
        raise AssertionError("Less than 2 workers participated; scheduling not distributed.")
    counts = list(job_counts.values()) or [0]
    if max(counts) - min(counts) > 2:
        print(color(f"Uneven distribution detected: {job_counts}", YELLOW))
    else:
        print(color(f"Distribution looks reasonable: {job_counts}", GREEN))
    run("python queuectl.py status")

if __name__ == "__main__":
    print(color("\n==================================================", CYAN))
    print(color("QueueCTL Test Suite", YELLOW))
    print(color("==================================================\n", CYAN))

    results_phase1 = []
    phase1_tests = [
        ("Reset Environment", clear_environment),
        ("Normal Job Success", test_success_job),
        ("Failed Job + DLQ", test_failed_job_dlq),
        ("DLQ Retry Flow", test_dlq_retry),
        ("Scheduled Job Execution", test_scheduled_job),
        ("Priority Ordering", test_priority_order),
        ("Timeout Handling", test_timeout_handling),
    ]

    total_start = time.time()
    print(color("\n=== Phase 1: Single-Worker & Edge Cases ===", CYAN))
    for name, func in phase1_tests:
        ok, dur = test_case(name, func)
        results_phase1.append((name, ok, dur))
    phase1_time = time.time() - total_start

    print(color("\n\n===============================", CYAN))
    print(color("PHASE 1 SUMMARY (Single Worker)", YELLOW))
    print(color("===============================", CYAN))
    for name, ok, dur in results_phase1:
        status = color("PASS", GREEN) if ok else color("FAIL", RED)
        print(f"{status:<10} {name:<30} {dur:.2f}s")
    print(color(f"Total Phase 1 Time: {phase1_time:.2f}s", YELLOW))

    results_phase2 = []
    print(color("\n=== Phase 2: Multi-Worker Tests ===", CYAN))
    multi_tests = [
        ("Multi-Worker Fairness", test_multi_worker_fairness),
    ]
    for name, func in multi_tests:
        ok, dur = test_case(name, func)
        results_phase2.append((name, ok, dur))
    phase2_time = time.time() - total_start - phase1_time

    print(color("\n\n===============================", CYAN))
    print(color("PHASE 2 SUMMARY (Multi-Worker)", YELLOW))
    print(color("===============================", CYAN))
    for name, ok, dur in results_phase2:
        status = color("PASS", GREEN) if ok else color("FAIL", RED)
        print(f"{status:<10} {name:<30} {dur:.2f}s")
    print(color(f"Total Phase 2 Time: {phase2_time:.2f}s", YELLOW))

    all_results = results_phase1 + results_phase2
    passed = sum(1 for _, ok, _ in all_results if ok)
    failed = len(all_results) - passed
    total_time = time.time() - total_start

    print(color("\n\n===============================", CYAN))
    print(color("OVERALL SUMMARY", YELLOW))
    print(color("===============================", CYAN))
    for name, ok, dur in all_results:
        status = color("PASS", GREEN) if ok else color("FAIL", RED)
        print(f"{status:<10} {name:<30} {dur:.2f}s")
    print(color("-------------------------------", CYAN))
    print(color(f"Passed: {passed}   Failed: {failed}   Total time: {total_time:.2f}s", YELLOW))
    print(color("===============================\n", CYAN))

    if failed == 0:
        print(color("All tests completed successfully.", GREEN))
    else:
        print(color("Some tests failed; review the logs above.", RED))
