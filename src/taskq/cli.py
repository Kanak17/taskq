import argparse
import importlib
import logging

from taskq.worker import run_processes, run_worker

LOG_FORMAT = "%(asctime)s %(levelname)-7s [%(processName)s] %(name)s: %(message)s"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="taskq", description="A small task queue built on Redis.")
    commands = parser.add_subparsers(dest="command", required=True)

    worker = commands.add_parser("worker", help="start a worker that runs queued jobs")
    worker.add_argument(
        "modules", nargs="+", help="modules that define your tasks, e.g. demo_tasks"
    )
    worker.add_argument(
        "--timeout",
        type=int,
        default=5,
        help="seconds to wait for a job before checking again (default: 5)",
    )
    worker.add_argument(
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default="INFO",
        help="how much the worker logs (default: INFO)",
    )
    worker.add_argument(
        "--concurrency",
        type=int,
        default=1,
        help="how many worker processes to run side by side (default: 1)",
    )
    return parser


def setup_logging(log_level: str) -> None:
    logging.basicConfig(level=logging.WARNING, format=LOG_FORMAT)
    logging.getLogger("taskq").setLevel(log_level)


def start_worker(modules: list[str], timeout: int, log_level: str) -> None:
    """Everything one worker needs: logging, the task modules, then the loop."""
    setup_logging(log_level)
    for module_name in modules:
        importlib.import_module(module_name)
    run_worker(timeout=timeout)


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "worker":
        if args.concurrency < 1:
            parser.error("--concurrency must be at least 1")
        if args.concurrency == 1:
            start_worker(args.modules, args.timeout, args.log_level)
        else:
            setup_logging(args.log_level)
            run_processes(
                args.concurrency, start_worker, (args.modules, args.timeout, args.log_level)
            )
