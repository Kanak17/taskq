import taskq.app as app
from conftest import TEST_QUEUE
from taskq import task
from taskq.worker import run_job, work_once
import json

@task
def multiply(a, b):
    return a * b


def test_run_job_calls_the_registered_function():
    job = {"id": "x", "task": multiply.name, "args": [4], "kwargs": {"b": 5}}
    assert run_job(job) == 20


def test_work_once_runs_a_queued_job(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    job_id = multiply.delay(4, b=5)

    job, result = work_once(redis_client, timeout=1)

    assert job["id"] == job_id
    assert result == 20
    assert redis_client.llen(TEST_QUEUE) == 0


def test_work_once_returns_none_when_queue_is_empty(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    assert work_once(redis_client, timeout=1) is None


def test_work_once_skips_unknown_task(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    bad_job = {"id": "y", "task": "no.such_task", "args": [], "kwargs": {}}
    redis_client.lpush(TEST_QUEUE, json.dumps(bad_job))

    job, result = work_once(redis_client, timeout=1)

    assert job["task"] == "no.such_task"
    assert result is None