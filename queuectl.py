#!/usr/bin/env python3

import json
import multiprocessing
import os
import platform
import signal
import subprocess
import sys
import time

import click

from config import DEFAULT_DB, PID_FILE, LOG_DIR, DEFAULT_BACKOFF_BASE, DEFAULT_TIMEOUT
from store import JobStore
from utils import gen_id
from worker import run_worker_process


def _ensure_utf8():
    enc = getattr(sys.stdout, "encoding", None)
    if enc and enc.lower() != "utf-8":
        try:
            sys.stdout.reconfigure(encoding="utf-8")
            sys.stderr.reconfigure(encoding="utf-8")
        except Exception:
            pass


_ensure_utf8()


def _write_pids(pids):
    os.makedirs(os.path.dirname(PID_FILE) or ".", exist_ok=True)
    with open(PID_FILE, "w", encoding="utf-8") as f:
        f.write("\n".join(str(p) for p in pids))


def _read_pids():
    if not os.path.exists(PID_FILE):
        return []
    with open(PID_FILE, "r", encoding="utf-8") as f:
        return [int(line.strip()) for line in f if line.strip()]


@click.group()
@click.option("--db", default=DEFAULT_DB, help="SQLite DB path")
@click.pass_context
def cli(ctx, db):
    ctx.obj = {}
    ctx.obj["db"] = db
    ctx.obj["store"] = JobStore(db)


@cli.command()
@click.argument("json_payload", nargs=1)
@click.pass_context
def enqueue(ctx, json_payload):
    store: JobStore = ctx.obj["store"]
    try:
        data = json.loads(json_payload)
    except json.JSONDecodeError:
        click.echo("Invalid JSON")
        return

    if "id" not in data:
        data["id"] = gen_id()
    if "command" not in data:
        click.echo("Job must include 'command'")
        return

    data.setdefault("max_retries", int(store.get_config("max_retries") or 3))
    data.setdefault("timeout", data.get("timeout", DEFAULT_TIMEOUT))
    data.setdefault("priority", data.get("priority", 0))

    store.enqueue(data)
    click.echo(f"Enqueued job {data['id']}")


@cli.group()
def worker():
    pass


@worker.command("start")
@click.option("--count", default=1, help="Number of worker processes")
@click.option("--db", default=DEFAULT_DB, help="DB path override")
@click.option("--backoff-base", default=None, type=int, help="Exponential backoff base override")
@click.option("--foreground", is_flag=True, help="Run worker(s) in foreground mode")
def worker_start(count, db, backoff_base, foreground):
    store = JobStore(db)
    if backoff_base is None:
        backoff_base = int(store.get_config("backoff_base") or DEFAULT_BACKOFF_BASE)

    if foreground:
        click.echo(f"Starting {count} worker(s) in foreground mode...")
        procs = []
        for _ in range(count):
            p = subprocess.Popen(
                [sys.executable, __file__, "worker", "run-standalone", "--db", db, "--backoff-base", str(backoff_base)],
                stdout=sys.stdout,
                stderr=sys.stderr,
                text=True
            )
            procs.append(p)
        try:
            for p in procs:
                p.wait()
        except KeyboardInterrupt:
            click.echo("Interrupt received, stopping workers...")
            for p in procs:
                p.terminate()
            for p in procs:
                p.wait()
        return

    procs = []
    for _ in range(count):
        p = multiprocessing.Process(target=run_worker_process, args=(db, backoff_base))
        p.start()
        procs.append(p)

    pids = [p.pid for p in procs if p.pid]
    _write_pids(pids)
    click.echo(f"Started {count} worker(s) with PID(s): {pids}")

    try:
        for p in procs:
            p.join()
    except KeyboardInterrupt:
        click.echo("Interrupt received, terminating workers...")
        for p in procs:
            p.terminate()
        for p in procs:
            p.join()


@worker.command("run-standalone")
@click.option("--db", default=DEFAULT_DB)
@click.option("--backoff-base", default=DEFAULT_BACKOFF_BASE, type=int)
def worker_run_standalone(db, backoff_base):
    run_worker_process(db, backoff_base)


@worker.command("stop")
def worker_stop():
    pids = _read_pids()
    if not pids:
        click.echo("No active workers found.")
        return

    system = platform.system().lower()
    for pid in pids:
        try:
            if "windows" in system:
                subprocess.run(["taskkill", "/PID", str(pid), "/F"], capture_output=True)
                click.echo(f"TASKKILL sent to {pid}")
            else:
                os.kill(pid, signal.SIGTERM)
                click.echo(f"SIGTERM sent to {pid}")
        except ProcessLookupError:
            click.echo(f"Process {pid} not found")
        except Exception as e:
            click.echo(f"Error stopping {pid}: {e}")

    try:
        os.remove(PID_FILE)
        click.echo("PID file removed")
    except Exception:
        pass

    time.sleep(1)
    click.echo("Workers stop issued")


@cli.command()
@click.pass_context
def status(ctx):
    store: JobStore = ctx.obj["store"]
    summary = store.get_summary()
    click.echo("Jobs summary:")
    for k, v in summary.items():
        click.echo(f"  {k}: {v}")
    pids = _read_pids()
    click.echo(f"Active workers: {pids}")
    click.echo(f"Logs: {os.path.abspath(LOG_DIR)}")


@cli.command(name="list")
@click.option("--state", default=None, help="Filter by job state")
@click.pass_context
def list_jobs(ctx, state):
    store: JobStore = ctx.obj["store"]
    rows = store.list_jobs(state)
    for r in rows:
        click.echo(json.dumps(r, indent=2))


@cli.group()
def dlq():
    pass


@dlq.command("list")
@click.pass_context
def dlq_list(ctx):
    store: JobStore = ctx.obj["store"]
    rows = store.list_jobs("dead")
    for r in rows:
        click.echo(json.dumps(r, indent=2))


@dlq.command("retry")
@click.argument("job_id")
@click.pass_context
def dlq_retry(ctx, job_id):
    store: JobStore = ctx.obj["store"]
    ok = store.retry_from_dlq(job_id)
    if ok:
        click.echo(f"Job {job_id} moved to pending")
    else:
        click.echo(f"Job {job_id} not found in DLQ")


@cli.group()
def config():
    pass


@config.command("set")
@click.argument("key")
@click.argument("value")
@click.pass_context
def config_set(ctx, key, value):
    store: JobStore = ctx.obj["store"]
    store.set_config(key, value)
    click.echo(f"{key}={value}")


@config.command("get")
@click.argument("key")
@click.pass_context
def config_get(ctx, key):
    store: JobStore = ctx.obj["store"]
    val = store.get_config(key)
    click.echo(f"{key} = {val}")


@cli.command()
@click.pass_context
def metrics(ctx):
    store: JobStore = ctx.obj["store"]
    m = store.metrics()
    click.echo("Metrics:")
    click.echo(f"  Total jobs: {m['total']}")
    click.echo(f"  Completed: {m['completed']}")
    click.echo(f"  Dead: {m['dead']}")
    click.echo(f"  Avg attempts: {m['avg_attempts']:.3f}")
    sr = m["success_ratio"]
    click.echo(f"  Success ratio: {'N/A' if sr is None else f'{sr * 100:.2f}%'}")


@cli.command()
@click.pass_context
def clear(ctx):
    import shutil

    store: JobStore = ctx.obj["store"]
    db_path = store.db_path

    click.echo("Clearing workers, DB, and logs...")

    pids = _read_pids()
    if pids:
        for pid in pids:
            try:
                if "windows" in platform.system().lower():
                    subprocess.run(["taskkill", "/PID", str(pid), "/F"], capture_output=True)
                    click.echo(f"TASKKILL sent to {pid}")
                else:
                    os.kill(pid, signal.SIGTERM)
                    click.echo(f"SIGTERM sent to {pid}")
            except Exception:
                pass
        time.sleep(1)
    else:
        click.echo("No workers found")

    del store
    time.sleep(0.5)

    if os.path.exists(db_path):
        try:
            os.remove(db_path)
            click.echo(f"DB removed: {db_path}")
        except PermissionError:
            click.echo("DB locked, retrying...")
            time.sleep(1)
            try:
                os.remove(db_path)
                click.echo(f"DB removed on retry: {db_path}")
            except Exception as e:
                click.echo(f"Could not delete DB: {e}")
    else:
        click.echo("No DB file")

    if os.path.exists(LOG_DIR):
        shutil.rmtree(LOG_DIR, ignore_errors=True)
        click.echo("Logs removed")

    if os.path.exists(PID_FILE):
        os.remove(PID_FILE)
        click.echo("PID file removed")

    click.echo("Clear complete. Run 'python queuectl.py status' to reinitialize.")


if __name__ == "__main__":
    cli()
