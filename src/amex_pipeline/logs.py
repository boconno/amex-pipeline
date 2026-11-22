"""Logging setup: short messages on the console, a detailed log file on your machine.

Console and file receive the same values-free messages (see the policy in errors.py),
so the console output is always safe to share. The one exception is `--debug`: it adds
full exception text, which can contain data values, to the log file only.

The log file is data/logs/pipeline.log (git-ignored), or $AMEX_LOG_DIR/pipeline.log.
"""

import logging
import os
import sys
from logging.handlers import RotatingFileHandler
from pathlib import Path

from amex_pipeline import config

LOGGER_NAME = "amex_pipeline"
FILE_ONLY_LOGGER_NAME = "amex_pipeline_file_only"  # separate tree: never reaches the console


class _ConsoleFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        message = record.getMessage()
        if record.levelno >= logging.ERROR:
            return f"error: {message}"
        if record.levelno >= logging.WARNING:
            return f"warning: {message}"
        return message


def log_file() -> Path:
    return Path(os.environ.get("AMEX_LOG_DIR") or config.DATA_DIR / "logs") / "pipeline.log"


def _reset(logger: logging.Logger) -> None:
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()


def setup_logging() -> logging.Logger:
    """Configure the package logger (console + file) and the file-only logger."""
    logger = logging.getLogger(LOGGER_NAME)
    file_only = logging.getLogger(FILE_ONLY_LOGGER_NAME)
    for lg in (logger, file_only):
        _reset(lg)
        lg.setLevel(logging.DEBUG)
        lg.propagate = False

    # HTTP libraries log full request URLs at INFO/DEBUG; keep them quiet.
    for noisy in ("httpx", "httpcore"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    console = logging.StreamHandler(sys.stdout)
    console.setLevel(logging.INFO)
    console.setFormatter(_ConsoleFormatter())
    logger.addHandler(console)

    path = log_file()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        file_handler = RotatingFileHandler(path, maxBytes=1_000_000, backupCount=3)
    except OSError:
        logger.warning("could not open the log file; logging to the console only")
        return logger
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    )
    logger.addHandler(file_handler)
    file_only.addHandler(file_handler)
    return logger
