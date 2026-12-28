"""Importing the broker with the Telegram error-log hook on.

Each case runs in a fresh interpreter: an import cycle only shows on a first
import, and the rest of the suite has the hook off.
"""

import os
import subprocess
import sys
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parent.parent


def _run(code: str, log_errors: str = "true") -> None:
  env = os.environ | {
    "TELEGRAM_ENABLED": "true",
    "TELEGRAM_LOG_ERRORS_ENABLED": log_errors,
  }
  result = subprocess.run(
    [sys.executable, "-c", code],
    cwd=_ROOT,
    env=env,
    capture_output=True,
    text=True,
    timeout=60,
  )
  assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
  "module",
  [
    "broker.db.models",  # what alembic/env.py imports first
    "broker.schemas.risk_schema",
    "broker.services.notification_service",
    "broker.main",
  ],
)
def test_module_imports_first_with_error_log_hook_on(module):
  _run(f"import {module}")


def test_hook_reaches_loggers_created_before_and_after_it():
  _run(
    "from broker.logger import get_logger\n"
    "early = get_logger('early')\n"
    "from broker.services.notification_service import telegram_log_handler as h\n"
    "late = get_logger('late')\n"
    "get_logger('early')\n"
    "assert early.handlers.count(h) == 1\n"
    "assert late.handlers.count(h) == 1\n"
  )


def test_hook_stays_off_when_disabled():
  _run(
    "from broker.logger import get_logger\n"
    "early = get_logger('early')\n"
    "from broker.services.notification_service import telegram_log_handler as h\n"
    "assert h not in early.handlers\n"
    "assert h not in get_logger('late').handlers\n",
    log_errors="false",
  )
