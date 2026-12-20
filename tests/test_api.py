import json

import pytest
from conftest import TEST_QUEUE
from fastapi.testclient import TestClient

import taskq.app as app
from taskq import task
from taskq.api import app as api_app
from taskq.worker import work_once

client = TestClient(api_app)


@task
def double(x):
    return x * 2


@pytest.fixture
def api_client(redis_client, monkeypatch):
    """A TestClient whose jobs go to the test queue and test keys in Redis."""
    monkeypatch.setattr(app, "QUEUE_KEY", TEST_QUEUE)
    return TestClient(api_app)


def test_health_says_ok() -> None:
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_unknown_path_is_404() -> None:
    response = client.get("/nope")
    assert response.status_code == 404


def test_post_to_health_is_405() -> None:
    response = client.post("/health")
    assert response.status_code == 405


def test_submit_job_queues_it(api_client, redis_client):
    response = api_client.post("/jobs", json={"task": double.name, "args": [21]})

    assert response.status_code == 201
    body = response.json()
    assert body["status"] == "pending"
    job = json.loads(redis_client.rpop(TEST_QUEUE))
    assert job == {"id": body["id"], "task": double.name, "args": [21], "kwargs": {}}


def test_new_job_is_pending(api_client):
    job_id = api_client.post("/jobs", json={"task": double.name, "args": [21]}).json()["id"]

    response = api_client.get(f"/jobs/{job_id}")

    assert response.status_code == 200
    assert response.json() == {"id": job_id, "status": "pending", "result": None, "error": None}


def test_finished_job_has_its_result(api_client, redis_client):
    job_id = api_client.post("/jobs", json={"task": double.name, "args": [21]}).json()["id"]
    work_once(redis_client, timeout=1)

    response = api_client.get(f"/jobs/{job_id}")

    assert response.json() == {"id": job_id, "status": "done", "result": 42, "error": None}


def test_failed_job_has_its_error(api_client, redis_client):
    job_id = api_client.post("/jobs", json={"task": "no_such.task"}).json()["id"]
    work_once(redis_client, timeout=1)

    body = api_client.get(f"/jobs/{job_id}").json()

    assert body["status"] == "failed"
    assert body["result"] is None
    assert body["error"] == "unknown task no_such.task"


def test_unknown_job_id_is_404(api_client):
    response = api_client.get("/jobs/does-not-exist")

    assert response.status_code == 404
    assert response.json() == {"detail": "no job with id does-not-exist"}


def test_body_without_task_is_422(api_client, redis_client):
    response = api_client.post("/jobs", json={"args": [1]})

    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["body", "task"]
    assert redis_client.llen(TEST_QUEUE) == 0


def test_args_that_are_not_a_list_is_422(api_client, redis_client):
    response = api_client.post("/jobs", json={"task": double.name, "args": "hello"})

    assert response.status_code == 422
    assert redis_client.llen(TEST_QUEUE) == 0
