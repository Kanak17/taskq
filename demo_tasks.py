from taskq import task

@task
def add(a,b):
    """Add two numbers."""
    return a+b

@task
def greet(name):
    """Return a greeting."""
    return f"Hello, {name}!"