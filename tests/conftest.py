import os

import pytest
import redis

import taskq.app as app

TEST_QUEUE = "taskq:test:queue"
TEST_JOB_PREFIX = "taskq:test:job:"


def _cleanup(client):
    client.delete(TEST_QUEUE)
    for key in client.scan_iter(f"{TEST_JOB_PREFIX}*"):
        client.delete(key)


@pytest.fixture
def redis_client(monkeypatch):
    client = redis.Redis(host="localhost", port=6379, decode_responses=True)
    try:
        client.ping()
    except redis.ConnectionError:
        if os.environ.get("TASKQ_REQUIRE_REDIS"):
            pytest.fail("TASKQ_REQUIRE_REDIS is set, but Redis isn't reachable on localhost:6379")
        pytest.skip("Redis is not running on localhost:6379")
    monkeypatch.setattr(app, "JOB_KEY_PREFIX", TEST_JOB_PREFIX)
    _cleanup(client)
    yield client
    _cleanup(client)
    client.close()
