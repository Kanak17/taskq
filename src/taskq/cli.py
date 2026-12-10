import argparse
import importlib
import logging

from taskq.worker import run_worker

LOG_FORMAT = "%(asctime)s %(levelname)-7s %(name)s: %(message)s"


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
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    if args.command == "worker":
        logging.basicConfig(level=logging.WARNING, format=LOG_FORMAT)
        logging.getLogger("taskq").setLevel(args.log_level)
        for module_name in args.modules:
            importlib.import_module(module_name)
        run_worker(timeout=args.timeout)
