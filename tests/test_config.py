import taskq.app as app


def test_get_redis_uses_localhost_by_default(monkeypatch):
    monkeypatch.delenv("REDIS_URL", raising=False)

    settings = app.get_redis().connection_pool.connection_kwargs

    assert settings["host"] == "localhost"
    assert settings["port"] == 6379
    assert settings["db"] == 0


def test_get_redis_reads_redis_url(monkeypatch):
    monkeypatch.setenv("REDIS_URL", "redis://redis:6380/2")

    settings = app.get_redis().connection_pool.connection_kwargs

    assert settings["host"] == "redis"
    assert settings["port"] == 6380
    assert settings["db"] == 2


def test_get_redis_keeps_its_other_settings(monkeypatch):
    monkeypatch.setenv("REDIS_URL", "redis://redis:6379/0")

    settings = app.get_redis().connection_pool.connection_kwargs

    assert settings["decode_responses"] is True
    assert settings["socket_timeout"] == 10
