import json
import logging
import signal

import pytest
from conftest import TEST_QUEUE

import taskq.app as app
import taskq.worker as worker
from taskq import task
from taskq.worker import Shutdown, run_job, run_worker, work_once


@task
def multiply(a, b):
    return a * b


def test_run_job_calls_the_registered_function():
    job = {"id": "x", "task": multiply.name, "args": [4], "kwargs": {"b": 5}}
    assert run_job(job) == 20


def test_work_once_runs_a_queued_job(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    async_result = multiply.delay(4, b=5)

    job, result = work_once(redis_client, timeout=1)

    assert job["id"] == async_result.id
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
    assert redis_client.hget(app.job_key("y"), "status") == "failed"


@task
def explode():
    raise ValueError("boom")


def test_delay_marks_job_pending(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    job_id = multiply.delay(2, 3).id

    record = redis_client.hgetall(app.job_key(job_id))

    assert record == {"task": multiply.name, "status": "pending"}


def test_work_once_marks_job_done_with_result(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    job_id = multiply.delay(4, b=5).id

    work_once(redis_client, timeout=1)
    record = redis_client.hgetall(app.job_key(job_id))

    assert record["status"] == "done"
    assert json.loads(record["result"]) == 20


def test_work_once_marks_failing_job_failed(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    job_id = explode.delay().id

    job, result = work_once(redis_client, timeout=1)
    record = redis_client.hgetall(app.job_key(job_id))

    assert result is None
    assert record["status"] == "failed"
    assert "boom" in record["error"]


def test_get_returns_the_result_after_the_worker_runs(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    async_result = multiply.delay(4, b=5)

    work_once(redis_client, timeout=1)

    assert async_result.status() == "done"
    assert async_result.get(timeout=1) == 20


def test_get_raises_task_failed_for_a_failed_job(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    async_result = explode.delay()

    work_once(redis_client, timeout=1)

    with pytest.raises(app.TaskFailed, match="boom"):
        async_result.get(timeout=1)


def test_get_times_out_when_no_worker_runs(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    async_result = multiply.delay(1, 2)

    assert async_result.status() == "pending"
    with pytest.raises(TimeoutError):
        async_result.get(timeout=0.3)


def test_work_once_logs_how_long_the_job_took(redis_client, monkeypatch, caplog):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    caplog.set_level(logging.INFO, logger="taskq.worker")
    multiply.delay(2, 3)

    work_once(redis_client, timeout=1)

    assert f"{multiply.name} took" in caplog.text
    assert " ms" in caplog.text


@task(max_retries=2)
def always_fails():
    raise ConnectionError("network down")


flaky_calls = []


@task(max_retries=3)
def flaky():
    flaky_calls.append(1)
    if len(flaky_calls) < 3:
        raise ConnectionError("blip")
    return "ok"


def test_task_decorator_works_with_and_without_max_retries():
    assert multiply.max_retries == 0
    assert always_fails.max_retries == 2
    assert always_fails.name == "test_worker.always_fails"


def test_failing_job_is_retried_then_marked_failed(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    async_result = always_fails.delay()
    key = app.job_key(async_result.id)

    work_once(redis_client, timeout=1)
    assert redis_client.hget(key, "status") == "retrying"
    assert redis_client.hget(key, "retries") == "1"
    assert redis_client.llen(TEST_QUEUE) == 1

    work_once(redis_client, timeout=1)
    assert redis_client.hget(key, "retries") == "2"

    work_once(redis_client, timeout=1)
    assert redis_client.hget(key, "status") == "failed"
    assert redis_client.llen(TEST_QUEUE) == 0
    with pytest.raises(app.TaskFailed, match="network down"):
        async_result.get(timeout=1)


def test_retries_log_a_warning_and_the_final_failure_logs_an_error(
    redis_client, monkeypatch, caplog
):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    caplog.set_level(logging.INFO, logger="taskq.worker")
    always_fails.delay()

    for _ in range(3):
        work_once(redis_client, timeout=1)

    levels = [record.levelname for record in caplog.records if "failed" in record.getMessage()]
    assert levels == ["WARNING", "WARNING", "ERROR"]
    assert "ConnectionError: network down" in caplog.text


def test_flaky_job_succeeds_on_a_retry(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    flaky_calls.clear()
    async_result = flaky.delay()

    for _ in range(3):
        work_once(redis_client, timeout=1)

    assert len(flaky_calls) == 3
    assert async_result.get(timeout=1) == "ok"


def test_shutdown_first_signal_asks_to_stop_second_forces_quit():
    shutdown = Shutdown()

    shutdown(signal.SIGINT, None)
    assert shutdown.requested is True

    with pytest.raises(KeyboardInterrupt):
        shutdown(signal.SIGINT, None)


def test_run_worker_finishes_the_current_job_then_stops(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    first = multiply.delay(2, 3)
    second = multiply.delay(4, 5)
    shutdown = Shutdown()
    real_work_once = worker.work_once

    def work_once_then_ctrl_c(client, timeout=5):
        outcome = real_work_once(client, timeout=timeout)
        shutdown(signal.SIGINT, None)
        return outcome

    monkeypatch.setattr(worker, "work_once", work_once_then_ctrl_c)

    run_worker(timeout=1, shutdown=shutdown)

    assert first.status() == "done"
    assert second.status() == "pending"
