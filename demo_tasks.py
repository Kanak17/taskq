import time

from taskq import task


@task
def add(a, b):
    """Add two numbers."""
    return a + b


@task
def greet(name):
    """Return a greeting."""
    return f"Hello, {name}!"


@task
def slow_add(a, b):
    """Add two numbers after a 2-second pause (for demos)."""
    time.sleep(2)
    return a + b


_unreliable_calls = []


@task(max_retries=3)
def unreliable_add(a, b):
    """Fails the first 2 times it runs, then works (for demos)."""
    _unreliable_calls.append(1)
    if len(_unreliable_calls) <= 2:
        raise ConnectionError(f"pretend network error (call {len(_unreliable_calls)})")
    return a + b
