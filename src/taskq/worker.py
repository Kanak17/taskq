import json
import logging
import multiprocessing
import os
import signal
import time
from collections.abc import Callable, Generator
from contextlib import contextmanager
from types import FrameType
from typing import Any

import redis
from redis.typing import EncodableT, FieldT

from taskq import app

log = logging.getLogger(__name__)


@contextmanager
def timed(label: str) -> Generator[None, None, None]:
    start = time.perf_counter()
    try:
        yield
    finally:
        ms = (time.perf_counter() - start) * 1000
        log.info("%s took %.1f ms", label, ms)


def run_job(job: dict[str, Any]) -> Any:
    func = app._registry[job["task"]]
    return func(*job["args"], **job["kwargs"])


def finish(client: redis.Redis, key: str, fields: dict[FieldT, EncodableT]) -> None:
    """Save a job's final state, and let Redis delete the record after JOB_TTL seconds."""
    client.hset(key, mapping=fields)
    client.expire(key, app.JOB_TTL)


def work_once(client: redis.Redis, timeout: int = 5) -> tuple[dict[str, Any], Any] | None:
    item = client.brpop(app.QUEUE_KEY, timeout=timeout)
    if item is None:
        log.debug("no job for %ss, waiting again", timeout)
        return None
    _queue_name, raw = item
    job: dict[str, Any] = json.loads(raw)
    log.debug("picked up job %s (%s)", job["id"], job["task"])
    key = app.job_key(job["id"])

    if job["task"] not in app._registry:
        log.error("unknown task %s, skipping", job["task"])
        finish(client, key, {"status": "failed", "error": f"unknown task {job['task']}"})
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
            log.warning(
                "%s failed: %r, retrying (%d/%d)", job["task"], exc, job["retries"], max_retries
            )
            return job, None
        finish(client, key, {"status": "failed", "error": repr(exc)})
        log.exception("%s failed after %d retries", job["task"], attempt)
        return job, None

    finish(client, key, {"status": "done", "result": json.dumps(result)})
    log.info("%s -> %r", job["task"], result)
    return job, result


class Shutdown:
    def __init__(self) -> None:
        self.requested = False

    def __call__(self, signum: int, frame: FrameType | None) -> None:
        if self.requested:
            raise KeyboardInterrupt
        self.requested = True
        log.warning("stopping after the current job (press Ctrl+C again to force quit)")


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
    log.info("worker started, waiting for jobs on %s", app.QUEUE_KEY)
    log.info("press Ctrl+C to stop")
    with handle_signals(shutdown):
        try:
            while not shutdown.requested:
                work_once(client, timeout=timeout)
        except KeyboardInterrupt:
            log.warning("forced quit")
            return
    log.info("worker stopped")


def _in_own_process_group(target: Callable[..., None], args: tuple[Any, ...]) -> None:
    """Runs first in each child process: leave the terminal's process group, then work."""
    os.setpgrp()
    target(*args)


def run_processes(count: int, target: Callable[..., None], args: tuple[Any, ...]) -> None:
    """Start `count` processes that each run target(*args), and wait for all of them.

    Ctrl+C and SIGTERM reach only this parent process; it passes each signal on to
    every child, so one Ctrl+C means "finish your job" and a second means "quit now".
    """
    spawn = multiprocessing.get_context("spawn")
    processes = [
        spawn.Process(target=_in_own_process_group, args=(target, args), name=f"worker-{n}")
        for n in range(1, count + 1)
    ]

    def pass_on(signum: int, frame: FrameType | None) -> None:
        log.warning("passing %s on to the workers", signal.Signals(signum).name)
        for process in processes:
            if process.pid is not None and process.is_alive():
                os.kill(process.pid, signum)

    with handle_signals(pass_on):
        for process in processes:
            process.start()
        log.info("started %d worker processes", count)
        for process in processes:
            process.join()

    failed = [p.name for p in processes if p.exitcode != 0]
    if failed:
        log.warning("these workers exited with an error: %s", ", ".join(failed))
    log.info("all %d workers stopped", count)
