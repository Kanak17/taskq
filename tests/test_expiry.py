import time

from conftest import TEST_QUEUE

import taskq.app as app
from taskq import task
from taskq.worker import work_once


@task
def double(x):
    return x * 2


@task
def fail():
    raise ValueError("boom")


def test_waiting_job_does_not_expire(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    job_id = double.delay(21).id

    assert redis_client.ttl(app.job_key(job_id)) == -1


def test_finished_job_expires_after_job_ttl(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    job_id = double.delay(21).id

    work_once(redis_client, timeout=1)

    ttl = redis_client.ttl(app.job_key(job_id))
    assert 0 < ttl <= app.JOB_TTL


def test_failed_job_expires_too(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    job_id = fail.delay().id

    work_once(redis_client, timeout=1)

    assert redis_client.hget(app.job_key(job_id), "status") == "failed"
    assert redis_client.ttl(app.job_key(job_id)) > 0


def test_record_is_gone_once_the_ttl_has_passed(redis_client, monkeypatch):
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    monkeypatch.setattr(app, "JOB_TTL", 1)
    result = double.delay(21)
    work_once(redis_client, timeout=1)

    time.sleep(1.5)

    assert redis_client.exists(app.job_key(result.id)) == 0
    assert result.status() is None
