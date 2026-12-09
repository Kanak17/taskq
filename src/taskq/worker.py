import json
import signal
import time
from collections.abc import Callable, Generator
from contextlib import contextmanager
from types import FrameType
from typing import Any

import redis

from taskq import app


@contextmanager
def timed(label: str) -> Generator[None, None, None]:
    start = time.perf_counter()
    try:
        yield
    finally:
        ms = (time.perf_counter() - start) * 1000
        print(f"[taskq] {label} took {ms:.1f} ms")


def run_job(job: dict[str, Any]) -> Any:
    func = app._registry[job["task"]]
    return func(*job["args"], **job["kwargs"])


def work_once(client: redis.Redis, timeout: int = 5) -> tuple[dict[str, Any], Any] | None:
    item = client.brpop(app.QUEUE_KEY, timeout=timeout)
    if item is None:
        return None
    _queue_name, raw = item
    job: dict[str, Any] = json.loads(raw)
    key = app.job_key(job["id"])

    if job["task"] not in app._registry:
        print(f"[taskq] ERROR: unknown task {job['task']}, skipping")
        client.hset(key, mapping={"status": "failed", "error": f"unknown task {job['task']}"})
        return job, None

    client.hset(key, "status", "running")
    try:
        with timed(job["task"]):
            result = run_job(job)
    except Exception as exc:
        attempt = job.get("retries", 0)
        max_retries = app._registry[job["task"]].max_retries
        if attempt < max_retries:
            job["retries"] = attempt + 1
            client.hset(
                key, mapping={"status": "retrying", "retries": job["retries"], "error": repr(exc)}
            )
            client.lpush(app.QUEUE_KEY, json.dumps(job))
            print(
                f"[taskq] {job['task']} failed: {exc!r}, retrying ({job['retries']}/{max_retries})"
            )
            return job, None
        client.hset(key, mapping={"status": "failed", "error": repr(exc)})
        print(f"[taskq] {job['task']} failed: {exc!r}")
        return job, None

    client.hset(key, mapping={"status": "done", "result": json.dumps(result)})
    print(f"[taskq] {job['task']} -> {result}")
    return job, result


class Shutdown:
    def __init__(self) -> None:
        self.requested = False

    def __call__(self, signum: int, frame: FrameType | None) -> None:
        if self.requested:
            raise KeyboardInterrupt
        self.requested = True
        print("\n[taskq] stopping after the current job (press Ctrl+C again to force quit)")


@contextmanager
def handle_signals(handler: Callable[[int, FrameType | None], Any]) -> Generator[None, None, None]:
    previous = {sig: signal.signal(sig, handler) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        yield
    finally:
        for sig, old_handler in previous.items():
            signal.signal(sig, old_handler)


def run_worker(timeout: int = 5, shutdown: Shutdown | None = None) -> None:
    if shutdown is None:
        shutdown = Shutdown()
    client = app.get_redis()
    print(f"[taskq] worker started, waiting for jobs on {app.QUEUE_KEY}")
    print("[taskq] press Ctrl+C to stop")
    with handle_signals(shutdown):
        try:
            while not shutdown.requested:
                work_once(client, timeout=timeout)
        except KeyboardInterrupt:
            print("[taskq] forced quit")
            return
    print("[taskq] worker stopped")
