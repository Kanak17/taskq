from fastapi.testclient import TestClient

from taskq.api import app

client = TestClient(app)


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
