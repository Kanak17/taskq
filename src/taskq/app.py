import functools
import json
import time
import uuid

import redis

QUEUE_KEY = "taskq:queue:default"
JOB_KEY_PREFIX = "taskq:job:"

_registry: dict[str, "Task"] = {}


def job_key(job_id: str) -> str:
    return f"{JOB_KEY_PREFIX}{job_id}"


def get_redis() -> redis.Redis:
    return redis.Redis(host="localhost", port=6379, decode_responses=True, socket_timeout=10)


class TaskFailed(Exception):
    """Raised by AsyncResult.get() when the job failed."""


class AsyncResult:
    def __init__(self, job_id: str):
        self.id = job_id

    def __repr__(self):
        return f"AsyncResult({self.id!r})"

    def status(self):
        return get_redis().hget(job_key(self.id), "status")

    def get(self, timeout=10, interval=0.1):
        client = get_redis()
        deadline = time.monotonic() + timeout
        while True:
            record = client.hgetall(job_key(self.id))
            status = record.get("status")
            if status == "done":
                return json.loads(record["result"])
            if status == "failed":
                raise TaskFailed(record.get("error", "unknown error"))
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"job {self.id} not finished after {timeout}s (status: {status})"
                )
            time.sleep(interval)


class Task:
    def __init__(self, func, max_retries=0):
        self.func = func
        self.max_retries = max_retries
        self.name = f"{func.__module__}.{func.__qualname__}"
        functools.update_wrapper(self, func)
        _registry[self.name] = self

    def __call__(self, *args, **kwargs):
        return self.func(*args, **kwargs)

    def delay(self, *args, **kwargs) -> AsyncResult:
        job = {
            "id": str(uuid.uuid4()),
            "task": self.name,
            "args": list(args),
            "kwargs": kwargs,
        }
        payload = json.dumps(job)
        client = get_redis()
        client.hset(job_key(job["id"]), mapping={"task": self.name, "status": "pending"})
        client.lpush(QUEUE_KEY, payload)
        return AsyncResult(job["id"])


def task(func=None, *, max_retries=0):
    def decorator(f):
        return Task(f, max_retries=max_retries)

    if func is None:
        return decorator
    return decorator(func)
