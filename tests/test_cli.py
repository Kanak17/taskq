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


def test_concurrency_defaults_to_one():
    args = cli.build_parser().parse_args(["worker", "demo_tasks"])
    assert args.concurrency == 1

    args = cli.build_parser().parse_args(["worker", "demo_tasks", "--concurrency", "4"])
    assert args.concurrency == 4


def test_concurrency_below_one_is_rejected():
    with pytest.raises(SystemExit):
        cli.main(["worker", "json", "--concurrency", "0"])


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


def test_main_with_concurrency_starts_that_many_processes(monkeypatch):
    calls = []

    def fake_run_processes(count, target, args):
        calls.append((count, target, args))

    monkeypatch.setattr(cli, "run_processes", fake_run_processes)

    cli.main(["worker", "json", "--concurrency", "3", "--timeout", "2"])

    assert calls == [(3, cli.start_worker, (["json"], 2, "INFO"))]
