import functools
import json
import os
import time
import uuid
from collections.abc import Callable
from typing import Any, overload

import redis

QUEUE_KEY = "taskq:queue:default"
JOB_KEY_PREFIX = "taskq:job:"
DEFAULT_REDIS_URL = "redis://localhost:6379/0"
JOB_TTL = 24 * 60 * 60

_registry: dict[str, "Task"] = {}


def job_key(job_id: str) -> str:
    return f"{JOB_KEY_PREFIX}{job_id}"


def get_redis() -> redis.Redis:
    """Connect to the Redis named by the REDIS_URL environment variable, or localhost."""
    url = os.environ.get("REDIS_URL", DEFAULT_REDIS_URL)
    return redis.Redis.from_url(url, decode_responses=True, socket_timeout=10)


def as_text(value: bytes | str) -> str:
    """redis-py says replies are bytes | str. With decode_responses=True they're always str."""
    if isinstance(value, bytes):
        return value.decode()
    return value


class TaskFailed(Exception):
    """Raised by AsyncResult.get() when the job failed."""


class AsyncResult:
    def __init__(self, job_id: str) -> None:
        self.id = job_id

    def __repr__(self) -> str:
        return f"AsyncResult({self.id!r})"

    def status(self) -> str | None:
        value = get_redis().hget(job_key(self.id), "status")
        if value is None:
            return None
        return as_text(value)

    def get(self, timeout: float = 10, interval: float = 0.1) -> Any:
        client = get_redis()
        deadline = time.monotonic() + timeout
        while True:
            raw = client.hgetall(job_key(self.id))
            record = {as_text(k): as_text(v) for k, v in raw.items()}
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
    def __init__(self, func: Callable[..., Any], max_retries: int = 0) -> None:
        self.func = func
        self.max_retries = max_retries
        self.name = f"{func.__module__}.{func.__qualname__}"
        functools.update_wrapper(self, func)
        _registry[self.name] = self

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self.func(*args, **kwargs)

    def delay(self, *args: Any, **kwargs: Any) -> AsyncResult:
        return enqueue(self.name, list(args), kwargs)


def enqueue(
    task_name: str, args: list[Any] | None = None, kwargs: dict[str, Any] | None = None
) -> AsyncResult:
    """Queue a job by task name. The worker looks the name up; this process doesn't need to."""
    job: dict[str, Any] = {
        "id": str(uuid.uuid4()),
        "task": task_name,
        "args": args or [],
        "kwargs": kwargs or {},
    }
    client = get_redis()
    client.hset(job_key(job["id"]), mapping={"task": task_name, "status": "pending"})
    client.lpush(QUEUE_KEY, json.dumps(job))
    return AsyncResult(job["id"])


@overload
def task(func: Callable[..., Any], *, max_retries: int = 0) -> Task: ...
@overload
def task(func: None = None, *, max_retries: int = 0) -> Callable[[Callable[..., Any]], Task]: ...
def task(
    func: Callable[..., Any] | None = None, *, max_retries: int = 0
) -> Task | Callable[[Callable[..., Any]], Task]:
    def decorator(f: Callable[..., Any]) -> Task:
        return Task(f, max_retries=max_retries)

    if func is None:
        return decorator
    return decorator(func)
