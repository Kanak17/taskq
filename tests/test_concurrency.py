import os

import redis
from conftest import TEST_QUEUE

from taskq.worker import run_processes


def push_my_pid(key: str) -> None:
    client = redis.Redis(host="localhost", port=6379, decode_responses=True)
    client.lpush(key, os.getpid())


def test_run_processes_runs_the_target_in_separate_processes(redis_client):
    run_processes(3, push_my_pid, (TEST_QUEUE,))

    pids = redis_client.lrange(TEST_QUEUE, 0, -1)
    assert len(pids) == 3
    assert len(set(pids)) == 3
    assert str(os.getpid()) not in pids
