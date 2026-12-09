import argparse
import importlib

from taskq.worker import run_worker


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
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    if args.command == "worker":
        for module_name in args.modules:
            importlib.import_module(module_name)
        run_worker(timeout=args.timeout)
