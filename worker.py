# worker.py
import os
import signal
import time
import subprocess
import traceback
from datetime import datetime, timedelta
import threading
import sys
import argparse

from store import JobStore
from utils import now_iso
from config import WORKER_POLL_INTERVAL, DEFAULT_TIMEOUT, LOG_DIR, DEFAULT_DB, DEFAULT_BACKOFF_BASE


def _ensure_utf8():
    enc = getattr(sys.stdout, "encoding", None)
    if enc and enc.lower() != "utf-8":
        try:
            sys.stdout.reconfigure(encoding="utf-8")
            sys.stderr.reconfigure(encoding="utf-8")
        except Exception:
            pass


_ensure_utf8()


def _iso_after(seconds: float):
    return (datetime.utcnow() + timedelta(seconds=seconds)).replace(microsecond=0).isoformat()


class Worker:
    def __init__(self, worker_id: str, db_path: str, backoff_base: int):
        self.worker_id = worker_id
        self.store = JobStore(db_path)
        self.backoff_base = backoff_base
        self._stop = threading.Event()
        os.makedirs(LOG_DIR, exist_ok=True)

    def stop(self):
        self._stop.set()

    def _log_job_output(self, job_id: str, command: str, exit_code: int, stdout: str, stderr: str, runtime_sec: float, attempts: int):
        path = os.path.join(LOG_DIR, f"{job_id}.log")
        try:
            with open(path, "a", encoding="utf-8") as f:
                f.write(f"===== {now_iso()} =====\n")
                f.write(f"Worker: {self.worker_id}\n")
                f.write(f"Command: {command}\n")
                f.write(f"Attempts: {attempts}\n")
                f.write(f"Exit code: {exit_code}\n")
                f.write(f"Runtime: {runtime_sec:.3f}s\n\n")
                f.write("STDOUT:\n")
                f.write(stdout or "")
                f.write("\n\nSTDERR:\n")
                f.write(stderr or "")
                f.write("\n\n")
        except Exception:
            print(f"[{self.worker_id}] failed to write job log for {job_id}: {traceback.format_exc()}", flush=True)

    def run_once(self):
        job = self.store.pickup_job(self.worker_id)
        if not job:
            return False

        job_id = job["id"]
        cmd = job["command"]
        attempts = job.get("attempts", 0)
        max_retries = job.get("max_retries", 3)
        timeout = job.get("timeout") or DEFAULT_TIMEOUT

        print(f"[{self.worker_id}] picked {job_id}", flush=True)

        attempts += 1
        start = time.time()
        try:
            proc = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
            exit_code = proc.returncode
            stdout = proc.stdout or ""
            stderr = proc.stderr or ""
        except subprocess.TimeoutExpired as te:
            exit_code = 124
            stdout = te.stdout or ""
            stderr = f"Timeout after {timeout}s"
        except Exception as e:
            exit_code = 1
            stdout = ""
            stderr = f"Exception running command: {e}\n{traceback.format_exc()}"

        runtime = time.time() - start
        self._log_job_output(job_id, cmd, exit_code, stdout, stderr, runtime, attempts)

        if exit_code == 0:
            self.store.update_job_result(job_id, attempts, "completed", exit_code, stdout, stderr)
            print(f"[{self.worker_id}] completed {job_id}", flush=True)
        else:
            if attempts >= max_retries:
                self.store.update_job_result(job_id, attempts, "dead", exit_code, stdout, stderr)
                print(f"[{self.worker_id}] failed {job_id} -> moved to DLQ", flush=True)
            else:
                delay = self.backoff_base ** attempts
                next_attempt = _iso_after(delay)
                self.store.update_job_result(job_id, attempts, "pending", exit_code, stdout, stderr, next_attempt_at=next_attempt)
                print(f"[{self.worker_id}] failed {job_id}, retrying in {delay}s (attempt {attempts}/{max_retries})", flush=True)

        return True

    def run_loop(self):
        while not self._stop.is_set():
            try:
                did = self.run_once()
                if not did:
                    pending = self.store.count_pending()
                    if pending == 0:
                        print(f"[{self.worker_id}] exiting", flush=True)
                        break
                    time.sleep(WORKER_POLL_INTERVAL)
            except Exception as e:
                print(f"[{self.worker_id}] loop exception: {e}\n{traceback.format_exc()}", flush=True)
                time.sleep(1)


def run_worker_process(db_path: str, backoff_base: int):
    pid = os.getpid()
    worker_id = f"worker-{pid}"
    w = Worker(worker_id, db_path, backoff_base)

    def handle_sig(sig, frame):
        print(f"[{worker_id}] received signal {sig}, shutting down gracefully...", flush=True)
        w.stop()

    signal.signal(signal.SIGTERM, handle_sig)
    signal.signal(signal.SIGINT, handle_sig)

    print(f"[{worker_id}] starting", flush=True)
    try:
        w.run_loop()
    except Exception as e:
        print(f"[{worker_id}] exception: {e}\n{traceback.format_exc()}", flush=True)
    print(f"[{worker_id}] exiting", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Queue worker")
    parser.add_argument("--db", default=DEFAULT_DB)
    parser.add_argument("--backoff-base", type=int, default=DEFAULT_BACKOFF_BASE)
    args = parser.parse_args()
    run_worker_process(args.db, args.backoff_base)
