# taskq

![CI](https://github.com/Kanak17/taskq/actions/workflows/ci.yml/badge.svg)

A small distributed task queue for Python, built on Redis. Mark a function with `@task`, call `.delay()` to queue it, and a separate worker process runs it. Jobs can also be submitted and checked over HTTP with a small FastAPI web API. Failed jobs can be retried, and every job's status and result is stored in Redis.

## How it works

~~~mermaid
flowchart LR
    caller["Your code<br/>add.delay(2, 3)"] -->|"LPUSH job"| queue[("Redis list<br/>taskq:queue:default")]
    queue -->|"BRPOP"| worker["Worker<br/>python -m taskq worker"]
    worker -->|"HSET status + result"| record[("Redis hash<br/>taskq:job:ID")]
    worker -->|"failed, tries left: LPUSH again"| queue
    caller -.->|"result.get() reads"| record
~~~

1. `@task` registers a function under its name (`module.function`, e.g. `demo_tasks.add`).
2. `.delay(*args, **kwargs)` writes a job record with status `pending`, turns the call into JSON (`id`, `task`, `args`, `kwargs`) and pushes it onto a Redis list with `LPUSH`. It returns an `AsyncResult` straight away.
3. The worker waits on that list with `BRPOP`, marks the job `running`, looks up the task by name and runs it.
4. It stores the outcome in the job's record: `done` with the result, or `failed` with the error. If the task raised and has retries left (`@task(max_retries=3)`), the job goes back on the queue as `retrying` instead.
5. Your code reads the record with `result.status()` or waits for it with `result.get(timeout=...)`.

`LPUSH` adds to one end of the list and `BRPOP` takes from the other, so jobs run in the order they were sent.

## Requirements

- Python 3.11+
- Docker (to run Redis), or Redis running on `localhost:6379`

## Setup

~~~bash
git clone https://github.com/Kanak17/taskq.git
cd taskq
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
~~~
Use Python 3.11 or newer: check with python3 --version.

## Quick start

**1. Start Redis**

~~~bash
docker run -d --name taskq-redis -p 6379:6379 redis:7
~~~

(If you've created it before, use `docker start taskq-redis` instead.)

**2. Define tasks** (see `demo_tasks.py`)

~~~python
from taskq import task

@task
def add(a, b):
    return a + b
~~~

**3. Start a worker**, passing the modules that contain your tasks

~~~bash
python -m taskq worker demo_tasks
~~~

Press Ctrl+C once to stop after the current job, or twice to quit immediately.

**4. Queue a job and get its result** from another terminal

~~~bash
python -c "from demo_tasks import add; print(add.delay(2, 3).get(timeout=5))"
~~~

This prints `5`, and the worker logs:

~~~
2026-12-10 17:15:34,208 INFO    [MainProcess] taskq.worker: demo_tasks.add took 0.0 ms
2026-12-10 17:15:34,209 INFO    [MainProcess] taskq.worker: demo_tasks.add -> 5
~~~

## Getting results

~~~python
r = add.delay(2, 3)    # returns an AsyncResult straight away
r.id                   # the job's id
r.status()             # 'pending', 'running', 'retrying', 'done' or 'failed'
r.get(timeout=10)      # waits for the result: 5
~~~

`get()` raises `taskq.app.TaskFailed` (with the worker's error) if the job failed, or `TimeoutError` if there's no result within `timeout` seconds.

Each job's record is a Redis hash, `taskq:job:<id>`, with the fields `task`, `status`, `result` (as JSON), `error` and `retries`.
Once a job is `done` or `failed`, its record is deleted after one day (`JOB_TTL` in `app.py`); after that, `status()` returns `None` and `GET /jobs/{job_id}` answers 404.

## Retries

~~~python
@task(max_retries=3)
def fetch_page(url):
    ...
~~~

If the task raises and has tries left, the worker puts the job back on the queue (status `retrying`). After the last try, it's marked `failed`. Plain `@task` means no retries. `demo_tasks.unreliable_add` fails twice and then succeeds, if you want to watch it happen.

## Worker options

~~~bash
python -m taskq worker MODULE [MODULE ...] [--timeout SECONDS] [--log-level LEVEL] [--concurrency N]
~~~

- `MODULE`: one or more modules that define your tasks.
- `--timeout`: seconds to wait for a job before checking again (default 5). A lower value makes an idle worker stop faster after Ctrl+C.
- `--log-level`: `DEBUG`, `INFO` (default), `WARNING` or `ERROR`. Logs go to stderr, with a timestamp, level, process name and module name on every line.
- `--concurrency`: how many worker processes to run side by side (default 1). They all take jobs from the same queue; Redis's `BRPOP` gives each job to exactly one of them. Processes, not threads, so CPU-heavy tasks really run in parallel.
- Ctrl+C or `kill` (SIGTERM) once: finish the current job, then exit. Twice: quit immediately.

Run `python -m taskq worker --help` for the full list.

### Where Redis is

taskq connects to the Redis server given by the `REDIS_URL` environment variable, and to `redis://localhost:6379/0` when it isn't set. For example, to use database 1:

~~~bash
REDIS_URL=redis://localhost:6379/1 python -m taskq worker demo_tasks
~~~

The worker, the API and `.delay()` all use it, so set the same value everywhere.

## API

Submit jobs and read results over HTTP, from any language. Start a worker as above, then the API server:

~~~bash
uvicorn taskq.api:app --reload
~~~

It listens on http://127.0.0.1:8000. Interactive docs, where you can try every endpoint: http://127.0.0.1:8000/docs.

| Method and path | What it does | Success |
|---|---|---|
| `GET /health` | is the API up? | 200 `{"status": "ok"}` |
| `POST /jobs` | queue a job: `{"task": "demo_tasks.add", "args": [2, 3], "kwargs": {}}` (`args` and `kwargs` optional) | 201 `{"id": "...", "status": "pending"}` |
| `GET /jobs/{job_id}` | a job's status, plus `result` once done or `error` if it failed | 200 `{"id": "...", "status": "done", "result": 5, "error": null}` |

Example:

~~~bash
curl -X POST http://127.0.0.1:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{"task": "demo_tasks.add", "args": [2, 3]}'
curl http://127.0.0.1:8000/jobs/<id from the first reply>
~~~

Errors: an unknown job id gives 404; a body that doesn't match (no `task`, or `args` not a list) gives 422 and queues nothing. The API doesn't check that a task name exists: a worker that doesn't know it marks the job `failed` with `unknown task ...`.

## Running the tests

~~~bash
python -m pytest
~~~

Tests that need Redis are skipped if Redis isn't running on `localhost:6379`.
In CI, Redis runs as a service container, so every test runs there; CI fails if Redis isn't reachable.

~~~bash
python -m pytest --cov=taskq --cov-report=term-missing
~~~

Shows which lines the tests don't cover.

## Project layout

~~~
src/taskq/
    app.py        @task, Task, .delay(), AsyncResult
    api.py        the web API: GET /health, POST /jobs, GET /jobs{job_id}
    worker.py     worker loop, retries, timing, clean shutdown, several processes
    cli.py        the `python -m taskq` command line
    __main__.py   entry point for `python -m taskq`
tests/            pytest tests
demo_tasks.py     example tasks
~~~

## Status

Working: `@task` and `.delay()`, a worker that runs jobs, job status and results in Redis, `result.get(timeout=...)`, retries, the `python -m taskq worker` command line, clean shutdown on Ctrl+C or SIGTERM, several worker processes with `--concurrency`, logging, a FastAPI web API to submit jobs and read results over HTTP, type hints checked by mypy, and CI on every push (ruff, mypy, and all tests against a real Redis).

Next: Docker Compose (Redis, the API and workers with one command), retries with backoff, and crash-safe jobs.

## License

See [LICENSE](LICENSE).