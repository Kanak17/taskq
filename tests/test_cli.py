import pytest

import taskq.cli as cli


def test_parser_reads_the_worker_command():
    args = cli.build_parser().parse_args(["worker", "demo_tasks", "--timeout", "2"])

    assert args.command == "worker"
    assert args.modules == ["demo_tasks"]
    assert args.timeout == 2


def test_log_level_defaults_to_info_and_rejects_unknown_levels():
    args = cli.build_parser().parse_args(["worker", "demo_tasks"])
    assert args.log_level == "INFO"

    with pytest.raises(SystemExit):
        cli.build_parser().parse_args(["worker", "demo_tasks", "--log-level", "LOUD"])


def test_worker_command_needs_at_least_one_module():
    with pytest.raises(SystemExit):
        cli.build_parser().parse_args(["worker"])


def test_main_imports_modules_then_starts_the_worker(monkeypatch):
    calls = []

    def fake_run_worker(timeout):
        calls.append(timeout)

    monkeypatch.setattr(cli, "run_worker", fake_run_worker)

    cli.main(["worker", "json", "--timeout", "3"])

    assert calls == [3]
