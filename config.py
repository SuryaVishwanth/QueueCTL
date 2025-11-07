# config.py
import os
DEFAULT_DB = "queuectl.db"
PID_FILE = os.path.join(os.getcwd(), "queuectl_workers.pid")
DEFAULT_MAX_RETRIES = 3
DEFAULT_BACKOFF_BASE = 2
WORKER_POLL_INTERVAL = 1  # seconds
DEFAULT_TIMEOUT = 30      # seconds per-job default timeout
LOG_DIR = "logs"
