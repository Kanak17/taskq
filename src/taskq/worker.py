import importlib
import json
import sys

from taskq import app


def run_job(job):
    func = app._registry[job["task"]]
    return func(*job["args"], **job["kwargs"])


def work_once(client, timeout=5):
    item = client.brpop(app.QUEUE_KEY, timeout=timeout)
    if item is None:
        return None
    _queue_name, raw = item
    job = json.loads(raw)
    if job["task"] not in app._registry:
        print(f"[taskq] ERROR: unknown task {job['task']}, skipping")
        return job, None
    result = run_job(job)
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