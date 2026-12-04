import importlib
import json
import sys
import time
from contextlib import contextmanager

from taskq import app


@contextmanager
def timed(label):
    start = time.perf_counter()
    try:
        yield
    finally:
        ms = (time.perf_counter() - start) * 1000
        print(f"[taskq] {label} took {ms:.1f} ms")


def run_job(job):
    func = app._registry[job["task"]]
    return func(*job["args"], **job["kwargs"])


def work_once(client, timeout=5):
    item = client.brpop(app.QUEUE_KEY, timeout=timeout)
    if item is None:
        return None
    _queue_name, raw = item
    job = json.loads(raw)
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
            client.hset(key, mapping={"status": "retrying", "retries": job["retries"], "error": repr(exc)})
            client.lpush(app.QUEUE_KEY, json.dumps(job))
            print(f"[taskq] {job['task']} failed: {exc!r}, retrying ({job['retries']}/{max_retries})")
            return job, None
        client.hset(key, mapping={"status": "failed", "error": repr(exc)})
        print(f"[taskq] {job['task']} failed: {exc!r}")
        return job, None

    client.hset(key, mapping={"status": "done", "result": json.dumps(result)})
    print(f"[taskq] {job['task']} -> {result}")
    return job, result



def run_worker():
    client = app.get_redis()
    print(f"[taskq] worker started, waiting for jobs on {app.QUEUE_KEY}")
    print("[taskq] press Ctrl+C to stop")
    try:
        while True:
            work_once(client)
    except KeyboardInterrupt:
        print("\n[taskq] worker stopped")


def main():
    for module_name in sys.argv[1:]:
        importlib.import_module(module_name)
    run_worker()


if __name__ == "__main__":
    main()