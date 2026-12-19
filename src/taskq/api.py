from fastapi import FastAPI

app = FastAPI(title="taskq", description="A small task queue built on Redis.")


@app.get("/health")
def health() -> dict[str, str]:
    """Is the API up? A quick check for people, scripts and, later, Docker."""
    return {"status": "ok"}

