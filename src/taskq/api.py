from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from taskq.app import AsyncResult, TaskFailed, enqueue

app = FastAPI(title="taskq", description="A small task queue built on Redis.")


class JobRequest(BaseModel):
    """What a client sends to POST /jobs."""

    task: str
    args: list[Any] = []
    kwargs: dict[str, Any] = {}


class JobCreated(BaseModel):
    """What POST /jobs sends back."""

    id: str
    status: str


class JobInfo(BaseModel):
    """What GET /jobs/{job_id} sends back."""

    id: str
    status: str
    result: Any = None
    error: str | None = None


@app.get("/health")
def health() -> dict[str, str]:
    """Is the API up? A quick check for people, scripts and, later, Docker."""
    return {"status": "ok"}


@app.post("/jobs", status_code=201)
def submit_job(request: JobRequest) -> JobCreated:
    """Queue a job. A worker that has imported the task's module will run it."""
    job = enqueue(request.task, request.args, request.kwargs)
    return JobCreated(id=job.id, status="pending")


@app.get("/jobs/{job_id}")
def get_job(job_id: str) -> JobInfo:
    """A job's status, plus its result once done or its error if it failed."""
    job = AsyncResult(job_id)
    status = job.status()
    if status is None:
        raise HTTPException(status_code=404, detail=f"no job with id {job_id}")

    result = None
    error = None
    if status == "done":
        result = job.get(timeout=0)
    elif status == "failed":
        try:
            job.get(timeout=0)
        except TaskFailed as exc:
            error = str(exc)
    return JobInfo(id=job_id, status=status, result=result, error=error)
