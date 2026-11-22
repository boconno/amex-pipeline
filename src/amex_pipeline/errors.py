"""Errors the pipeline expects, exit codes, and values-free exception summaries.

Logging policy (applies to every message here, in logs and on the console):
log names and counts only - table, column, file and test names, row counts, durations,
exit codes, HTTP status codes, Plaid error codes and API paths. Never log data values: no
cell values, no amounts, dates, merchant names or transaction descriptions, no account or
transaction IDs, no credentials, access tokens or link tokens, no request or response
bodies.
"""

import traceback
from pathlib import Path

EXIT_OK = 0
EXIT_CHECKS_FAILED = 1  # dbt models or data tests failed
EXIT_USER_ERROR = 2  # something you can fix: missing files, tables, settings
EXIT_BUG = 3  # unexpected error in amex-pipeline itself
EXIT_EXTERNAL = 4  # an outside service failed: the Plaid API or the network
EXIT_INTERRUPTED = 130  # Ctrl+C


class PipelineError(Exception):
    """An expected problem. `message` and `hint` must never contain data values."""

    exit_code = EXIT_USER_ERROR

    def __init__(self, message: str, hint: str | None = None):
        super().__init__(message)
        self.message = message
        self.hint = hint


class UserInputError(PipelineError):
    """Something you can fix: missing files, columns, tables or settings."""

    exit_code = EXIT_USER_ERROR


class ChecksFailedError(PipelineError):
    """dbt models or data tests failed."""

    exit_code = EXIT_CHECKS_FAILED


class ExternalServiceError(PipelineError):
    """The Plaid API or the network failed; usually worth retrying later."""

    exit_code = EXIT_EXTERNAL


class ToolFailedError(PipelineError):
    """A tool we call (e.g. dbt) could not run at all."""

    exit_code = EXIT_BUG


def _short_path(filename: str) -> str:
    parts = Path(filename).parts
    if "amex_pipeline" in parts:
        return "/".join(parts[parts.index("amex_pipeline") :])
    return "/".join(parts[-2:])


def safe_traceback(exc: BaseException) -> list[str]:
    """Each frame as 'file:line in function'. Leaves out the exception message and the
    source lines, so the result is safe to share."""
    return [
        f"{_short_path(f.filename)}:{f.lineno} in {f.name}"
        for f in traceback.extract_tb(exc.__traceback__)
    ]


def safe_location(exc: BaseException) -> str:
    """Where an exception came from, preferring the last frame in our own code."""
    frames = safe_traceback(exc)
    ours = [f for f in frames if f.startswith("amex_pipeline/")]
    return (ours or frames or ["unknown location"])[-1]
