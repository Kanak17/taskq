import time

from taskq import task

@task
def add(a,b):
    """Add two numbers."""
    return a+b

@task
def greet(name):
    """Return a greeting."""
    return f"Hello, {name}!"


@task
def slow_add(a, b):
    """Add two numbers after a 2-second pause (for demos)."""
    time.sleep(2)
    return a + b