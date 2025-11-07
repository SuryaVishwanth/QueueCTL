# store.py
import os
import json
import sqlite3
from typing import Optional, List, Dict, Any
from datetime import datetime

from config import DEFAULT_DB, DEFAULT_MAX_RETRIES, DEFAULT_BACKOFF_BASE


def _utc_now():
    return datetime.utcnow().replace(microsecond=0).isoformat()


class JobStore:
    def __init__(self, db_path: str = DEFAULT_DB):
        self.db_path = db_path
        os.makedirs(os.path.dirname(db_path) or ".", exist_ok=True)
        self._init_db()

    def _conn(self):
        conn = sqlite3.connect(self.db_path, timeout=30, isolation_level=None, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self):
        with self._conn() as conn:
            cur = conn.cursor()
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY,
                    command TEXT NOT NULL,
                    state TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    max_retries INTEGER NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    worker_id TEXT,
                    next_attempt_at TEXT,
                    stdout TEXT,
                    stderr TEXT,
                    exit_code INTEGER,
                    priority INTEGER DEFAULT 0,
                    timeout INTEGER DEFAULT NULL,
                    run_at TEXT
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS config (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                )
                """
            )
            cur.execute("INSERT OR IGNORE INTO config (key, value) VALUES (?, ?)", ("max_retries", str(DEFAULT_MAX_RETRIES)))
            cur.execute("INSERT OR IGNORE INTO config (key, value) VALUES (?, ?)", ("backoff_base", str(DEFAULT_BACKOFF_BASE)))
            self._ensure_columns(
                conn,
                "jobs",
                {
                    "priority": "INTEGER DEFAULT 0",
                    "timeout": "INTEGER DEFAULT NULL",
                    "run_at": "TEXT",
                },
            )

    def _ensure_columns(self, conn, table: str, cols: Dict[str, str]):
        cur = conn.cursor()
        cur.execute(f"PRAGMA table_info({table})")
        existing = {row["name"] for row in cur.fetchall()}
        for col, definition in cols.items():
            if col not in existing:
                cur.execute(f"ALTER TABLE {table} ADD COLUMN {col} {definition}")

    def get_config(self, key: str) -> Optional[str]:
        with self._conn() as conn:
            cur = conn.cursor()
            cur.execute("SELECT value FROM config WHERE key = ?", (key,))
            r = cur.fetchone()
            return r[0] if r else None

    def set_config(self, key: str, value: str):
        with self._conn() as conn:
            cur = conn.cursor()
            cur.execute("INSERT OR REPLACE INTO config (key, value) VALUES (?, ?)", (key, str(value)))

    def enqueue(self, job: Dict[str, Any]):
        job.setdefault("state", "pending")
        job.setdefault("attempts", 0)
        job.setdefault("created_at", _utc_now())
        job.setdefault("updated_at", _utc_now())
        job.setdefault("max_retries", int(self.get_config("max_retries") or DEFAULT_MAX_RETRIES))
        job.setdefault("priority", int(job.get("priority", 0)))
        next_attempt_at = job.get("next_attempt_at") or job.get("run_at") or _utc_now()
        with self._conn() as conn:
            cur = conn.cursor()
            cur.execute(
                """
                INSERT INTO jobs (
                    id, command, state, attempts, max_retries, created_at, updated_at,
                    next_attempt_at, priority, timeout, run_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    job["id"],
                    job["command"],
                    job["state"],
                    job["attempts"],
                    job["max_retries"],
                    job["created_at"],
                    job["updated_at"],
                    next_attempt_at,
                    job.get("priority", 0),
                    job.get("timeout", None),
                    job.get("run_at", None),
                ),
            )

    def get_summary(self) -> Dict[str, int]:
        with self._conn() as conn:
            cur = conn.cursor()
            cur.execute("SELECT state, COUNT(*) as cnt FROM jobs GROUP BY state")
            return {row["state"]: row["cnt"] for row in cur.fetchall()}

    def list_jobs(self, state: Optional[str] = None, limit: int = 100) -> List[Dict[str, Any]]:
        with self._conn() as conn:
            cur = conn.cursor()
            if state:
                cur.execute("SELECT * FROM jobs WHERE state = ? ORDER BY created_at LIMIT ?", (state, limit))
            else:
                cur.execute("SELECT * FROM jobs ORDER BY created_at LIMIT ?", (limit,))
            rows = cur.fetchall()
            return [dict(row) for row in rows]

    def move_to_dead(self, job_id: str):
        with self._conn() as conn:
            cur = conn.cursor()
            cur.execute("UPDATE jobs SET state = 'dead', updated_at = ? WHERE id = ?", (_utc_now(), job_id))

    def update_job_result(
        self,
        job_id: str,
        attempts: int,
        state: str,
        exit_code: int = None,
        stdout: str = None,
        stderr: str = None,
        next_attempt_at: Optional[str] = None,
    ):
        with self._conn() as conn:
            cur = conn.cursor()
            cur.execute(
                """
                UPDATE jobs
                SET attempts = ?, state = ?, exit_code = ?, stdout = ?, stderr = ?, updated_at = ?, next_attempt_at = ?
                WHERE id = ?
                """,
                (attempts, state, exit_code, stdout, stderr, _utc_now(), next_attempt_at, job_id),
            )

    def retry_from_dlq(self, job_id: str):
        with self._conn() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE jobs SET state='pending', attempts=0, updated_at=?, next_attempt_at=? WHERE id=? AND state='dead'",
                (_utc_now(), _utc_now(), job_id),
            )
            return cur.rowcount == 1

    def pickup_job(self, worker_id: str) -> Optional[Dict[str, Any]]:
        with self._conn() as conn:
            cur = conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            cur.execute(
                """
                SELECT id FROM jobs
                WHERE state='pending' AND (next_attempt_at IS NULL OR datetime(next_attempt_at) <= datetime('now'))
                ORDER BY priority DESC, created_at ASC
                LIMIT 1
                """
            )
            r = cur.fetchone()
            if not r:
                conn.commit()
                return None
            job_id = r["id"]
            cur.execute(
                """
                UPDATE jobs
                SET state='processing', worker_id=?, updated_at=?
                WHERE id=? AND state='pending'
                """,
                (worker_id, _utc_now(), job_id),
            )
            if cur.rowcount == 0:
                conn.commit()
                return None
            cur.execute("SELECT * FROM jobs WHERE id=?", (job_id,))
            row = cur.fetchone()
            conn.commit()
            return dict(row)

    def get_job(self, job_id: str) -> Optional[Dict[str, Any]]:
        with self._conn() as conn:
            cur = conn.cursor()
            cur.execute("SELECT * FROM jobs WHERE id = ?", (job_id,))
            r = cur.fetchone()
            return dict(r) if r else None

    def metrics(self) -> Dict[str, Any]:
        with self._conn() as conn:
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) as total FROM jobs")
            total = cur.fetchone()["total"]
            cur.execute("SELECT COUNT(*) as completed FROM jobs WHERE state='completed'")
            completed = cur.fetchone()["completed"]
            cur.execute("SELECT COUNT(*) as dead FROM jobs WHERE state='dead'")
            dead = cur.fetchone()["dead"]
            cur.execute("SELECT AVG(attempts) as avg_attempts FROM jobs WHERE attempts>0")
            avg_attempts = cur.fetchone()["avg_attempts"] or 0
            return {
                "total": total,
                "completed": completed,
                "dead": dead,
                "avg_attempts": float(avg_attempts),
                "success_ratio": (completed / total) if total else None,
            }

    def count_pending(self) -> int:
        with self._conn() as conn:
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) as cnt FROM jobs WHERE state='pending'")
            return cur.fetchone()["cnt"]
