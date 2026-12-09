"""Run the decision cases with `uv run python -m evals.decisions`. See `README.md`."""

import argparse
import asyncio
import os
import sys
import tempfile
from collections.abc import Sequence
from pathlib import Path

from evals.decisions.case import (
    DEFAULT_MODEL,
    CaseResult,
    DecisionCase,
    DecisionNotReached,
    RecordingError,
    record_prefix,
    run_case,
)
from evals.decisions.cases import CASES
from evals.decisions.prefix import Prefix

DEFAULT_REPEAT = 10
DEFAULT_THRESHOLD = 0.8
DEFAULT_MAX_CONCURRENCY = 5
DEFAULT_ATTEMPTS = 10


def positive_int(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError(f"must be 1 or more, not {value}")
    return value


def fraction(text: str) -> float:
    value = float(text)
    if not 0 <= value <= 1:
        raise argparse.ArgumentTypeError(f"must be between 0 and 1, not {value}")
    return value


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m evals.decisions",
        description=(
            "Run each decision case several times against a stub server, and "
            "pass each case whose pass rate meets the threshold."
        ),
    )
    parser.add_argument(
        "--case",
        dest="cases",
        action="extend",
        nargs="+",
        choices=list(CASES),
        metavar="NAME",
        help=f"Run only these cases: {', '.join(CASES)}. Defaults to all.",
    )
    parser.add_argument(
        "--repeat",
        type=positive_int,
        default=DEFAULT_REPEAT,
        help=f"Runs of each case. Defaults to {DEFAULT_REPEAT}.",
    )
    parser.add_argument(
        "--threshold",
        type=fraction,
        default=DEFAULT_THRESHOLD,
        help=(
            f"The pass rate a case needs, from 0 to 1. Defaults to {DEFAULT_THRESHOLD}."
        ),
    )
    parser.add_argument(
        "--model",
        default=DEFAULT_MODEL,
        help=f"Model for the agent. Defaults to {DEFAULT_MODEL}.",
    )
    parser.add_argument(
        "--max-concurrency",
        type=positive_int,
        default=DEFAULT_MAX_CONCURRENCY,
        help=f"Most runs at the same time. Defaults to {DEFAULT_MAX_CONCURRENCY}.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        help="Directory for each run's transcript and working directory.",
    )
    parser.add_argument(
        "--summary", type=Path, help="Also write the results to this file, as Markdown."
    )
    parser.add_argument(
        "--record",
        action="store_true",
        help=(
            "Record each case's prefix again from the scenario's conversation, "
            "and save it in fixtures/, instead of running the cases."
        ),
    )
    parser.add_argument(
        "--attempts",
        type=positive_int,
        default=DEFAULT_ATTEMPTS,
        help=(
            "With --record, the most conversations to hold for each case until "
            f"one reaches the decision. Defaults to {DEFAULT_ATTEMPTS}."
        ),
    )
    return parser.parse_args(argv)


def percent(value: float) -> str:
    return f"{value:.0%}"


def table(results: list[CaseResult], threshold: float) -> str:
    """Return a Markdown table with each case's pass rate, cost, and wall time."""
    lines = [
        "| Case | Passed | Pass rate | Needed | Result | Cost | Cost per run "
        "| Wall time |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for result in results:
        runs = len(result.runs)
        lines.append(
            f"| `{result.case.name}` | {result.passed}/{runs} "
            f"| {percent(result.pass_rate)} | {percent(threshold)} "
            f"| {'pass' if result.meets(threshold) else 'FAIL'} "
            f"| ${result.cost_usd:.2f} | ${result.cost_usd / max(runs, 1):.3f} "
            f"| {result.seconds:.0f} s |"
        )
    return "\n".join(lines)


def failures(results: list[CaseResult]) -> list[str]:
    """Return one line for each failed check or error of each run."""
    return [
        f"{result.case.name} run {run.number}: {failure}"
        for result in results
        for run in result.runs
        for failure in run.failures()
    ]


async def run(args: argparse.Namespace) -> int:
    names = args.cases or list(CASES)
    output_dir = args.output_dir or Path(tempfile.mkdtemp(prefix="decisions-"))
    print(f"Writing transcripts to {output_dir}")
    results = []
    # One case at a time, so each case's wall time is its own.
    for name in names:
        case = CASES[name]
        prefix = Prefix.load(case.fixture)
        if prefix.model and prefix.model != args.model:
            print(
                f"{name}: the prefix was recorded with {prefix.model}, "
                f"and the agent is {args.model}",
                file=sys.stderr,
            )
        results.append(
            await run_case(
                case, args.repeat, args.model, output_dir, args.max_concurrency
            )
        )
    report = table(results, args.threshold)
    print(report)
    for line in failures(results):
        print(f"FAILED {line}")
    if args.summary:
        failed = "\n".join(f"- {line}" for line in failures(results))
        args.summary.write_text(
            f"## Decision cases\n\n{report}\n\n"
            + (f"### Failed checks\n\n{failed}\n" if failed else "")
        )
    return 0 if all(result.meets(args.threshold) for result in results) else 1


async def record_case(
    case: DecisionCase, model: str, attempts: int, max_concurrency: int
) -> Prefix | None:
    """Hold up to `attempts` conversations, `max_concurrency` at a time, and
    return the prefix of the first that reaches the decision."""
    limit = asyncio.Semaphore(max_concurrency)

    async def attempt() -> Prefix:
        async with limit:
            return await record_prefix(case, model)

    tasks = [asyncio.create_task(attempt()) for _ in range(attempts)]
    try:
        for number, finished in enumerate(asyncio.as_completed(tasks), start=1):
            try:
                return await finished
            except DecisionNotReached as exc:
                print(f"{case.name}, try {number}: {exc}", file=sys.stderr)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    return None


async def record(args: argparse.Namespace) -> int:
    for name in args.cases or list(CASES):
        case = CASES[name]
        try:
            prefix = await record_case(
                case, args.model, args.attempts, args.max_concurrency
            )
        except RecordingError as exc:
            print(f"{name}: {exc}", file=sys.stderr)
            return 1
        if prefix is None:
            return 1
        prefix.save(case.fixture)
        print(f"{name}: saved {len(prefix.entries)} entries to {case.fixture}")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    # The cases need no workspace, so no Prefect setting on the machine is used.
    for name in [name for name in os.environ if name.startswith("PREFECT_")]:
        del os.environ[name]
    return asyncio.run(record(args) if args.record else run(args))


if __name__ == "__main__":
    sys.exit(main())
