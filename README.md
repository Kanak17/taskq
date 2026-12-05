# taskq

![CI](https://github.com/Kanak17/taskq/actions/workflows/ci.yml/badge.svg)

A small distributed task queue for Python, built on Redis. Mark a function with `@task`, call `.delay()` to queue it, and a separate worker process runs it.

## How it works

~~~
your code --.delay()--> Redis list (taskq:queue:default) --brpop--> worker --> runs the function
~~~

1. `@task` registers a function under its name (`module.function`, e.g. `demo_tasks.add`).
2. `.delay(*args, **kwargs)` turns the call into JSON (`id`, `task`, `args`, `kwargs`) and pushes it onto a Redis list with `LPUSH`.
3. The worker waits on that list with `BRPOP`, looks up the task by name, runs it and logs the result.
4. If a task raises and has retries left (@task(max_retries=3)), the worker puts the job back on the queue; after the last try it's marked failed.

`LPUSH` adds to one end and `BRPOP` takes from the other, so jobs run in the order they were sent.

## Requirements

- Python 3.11+
- Docker (to run Redis), or Redis running on `localhost:6379`

## Setup

~~~bash
git clone https://github.com/Kanak17/taskq.git
cd taskq
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
~~~

## Quick start

**1. Start Redis**

~~~bash
docker run -d --name taskq-redis -p 6379:6379 redis:7
~~~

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
Press Ctrl+C once to stop after the current job, or twice to quit immediately. python -m taskq worker --help lists the options.
~~~

**4. Queue a job** from another terminal

~~~bash
python -c "from demo_tasks import add; print(add.delay(2, 3).get(timeout=5))"
~~~

The worker prints:

~~~
[taskq] demo_tasks.add -> 5
~~~

## Running the tests

~~~bash
python -m pytest
~~~

Tests that need Redis are skipped if Redis isn't running on `localhost:6379`.

## Status

Working: `@task`, `.delay()`, a worker that runs jobs, handling of unknown tasks, and CI on every push.

Working: job status and results stored in Redis, `result.get(timeout=...)`, retries, a proper CLI, graceful shutdown and multiple workers.

## License

See [LICENSE](LICENSE).
