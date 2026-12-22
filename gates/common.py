"""Shared parts of the Spark Session Relay gate scripts: results files, safety refusals, exit codes."""
import json
import time
from pathlib import Path

RESULTS_DIR = Path(__file__).resolve().parent / 'results'
EXIT_OK, EXIT_FAILED, EXIT_REFUSED, EXIT_INTERRUPTED = 0, 1, 2, 130


class GateRefused(Exception):
    """Safety refusal: nothing (more) was written to the session or task."""


class GateFailed(Exception):
    """The check could not run: app not reachable, task not held, engine did not start, and so on."""


def is_scratch(title) -> bool:
    """The gates only ever write into a session or task titled exactly 'relay scratch' (any case)."""
    return isinstance(title, str) and title.strip().lower() == 'relay scratch'


def iso_now() -> str:
    return time.strftime('%Y-%m-%dT%H:%M:%S%z')


def write_record(results_dir, prefix, record) -> Path:
    """Write the record as <prefix>-<timestamp>.json in results_dir, never overwriting an earlier one."""
    results_dir = Path(results_dir)
    results_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    stamp = time.strftime('%Y%m%d-%H%M%S')
    path, n = results_dir / f'{prefix}-{stamp}.json', 1
    while path.exists():
        n += 1
        path = results_dir / f'{prefix}-{stamp}-{n}.json'
    path.write_text(json.dumps(record, indent=2, ensure_ascii=False, default=str) + '\n')
    return path
