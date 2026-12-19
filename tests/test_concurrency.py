import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import redis
from conftest import TEST_QUEUE

from taskq.worker import run_processes

PROJECT_ROOT = Path(__file__).parent.parent


def push_my_pid(key: str) -> None:
    client = redis.Redis(host="localhost", port=6379, decode_responses=True)
    client.lpush(key, os.getpid())


def test_run_processes_runs_the_target_in_separate_processes(redis_client):
    run_processes(3, push_my_pid, (TEST_QUEUE,))

    pids = redis_client.lrange(TEST_QUEUE, 0, -1)
    assert len(pids) == 3
    assert len(set(pids)) == 3
    assert str(os.getpid()) not in pids


def test_one_ctrl_c_stops_every_worker_cleanly(redis_client):
    worker = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "taskq",
            "worker",
            "demo_tasks",
            "--concurrency",
            "2",
            "--timeout",
            "1",
        ],
        cwd=PROJECT_ROOT,
        stderr=subprocess.PIPE,
        text=True,
    )
    time.sleep(3)

    worker.send_signal(signal.SIGINT)
    _, logs = worker.communicate(timeout=15)

    assert worker.returncode == 0
    assert logs.count("worker stopped") == 2
    assert "all 2 workers stopped" in logs
