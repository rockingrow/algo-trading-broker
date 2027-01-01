"""
Checks that the NATS logins still cover the subjects the code uses.

Nothing in this repository enforces them: a subject added in Python and
forgotten in ``config/nats/users.base.conf`` or in a worker's entry fails only
on a server, as a permission error in a client's log. The rules are matched here
the way NATS matches them.
"""

from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from broker.nats import (
  CHART_REDRAW_SUBJECT,
  CHART_SUBJECT_PREFIX,
  DEMO_SIGNAL_SUBJECT_PREFIX,
  JETSTREAM_SIGNAL_STREAM,
  JETSTREAM_SIGNAL_SUBJECT_PREFIX,
  JETSTREAM_TRADE_SUBJECT,
  WORKER_ADMIN_KIND,
  WORKER_CONNECTED_SUBJECT,
  WORKER_SIGNAL_KIND,
  WORKER_SYSTEM_KIND,
  worker_inbox_prefix,
  worker_subject,
)
from broker.schemas.publisher_schema import PublishTopicEnum, compose_admin_subject
from broker.services.nats_user_directory import WORKERS_MARKER, render_worker_entry

REPO_ROOT = Path(__file__).resolve().parent.parent
CONFIG_DIR = REPO_ROOT / "config" / "nats"
USERS_FILE = CONFIG_DIR / "users.base.conf"
# The login of the worker under test. Another worker's is "other".
WORKER = "tung_1"

STRATEGY = "wt_cross_v1"
ADMIN = PublishTopicEnum.ADMIN.value
SYSTEM = PublishTopicEnum.SYSTEM.value
ONE_WORKER_ADMIN = compose_admin_subject("FOREX", "MT5", "12345678")
# Where JetStream hands the broker its signals and trade reports.
BROKER_INBOX = "_INBOX.abc.1"
STREAM_DELETE = f"$JS.API.STREAM.DELETE.{JETSTREAM_SIGNAL_STREAM}"


def _role_block(role: str) -> str:
  if role == "worker":
    return render_worker_entry(SimpleNamespace(name=WORKER, key_hash="hash"))
  text = re.sub(r"(?m)#.*$", "", USERS_FILE.read_text(encoding="utf-8"))
  _, found, rest = text.partition(f'user: "{role}"')
  assert found, f"no login {role!r} in {USERS_FILE.name}"
  return rest.split("user:", 1)[0]


def _subjects(role: str, direction: str, verdict: str) -> list[str]:
  block = re.search(rf"{direction}: \{{(.*?)\}}", _role_block(role), re.DOTALL)
  assert block, f"{role} has no {direction} rule"
  rule = re.search(rf"{verdict}: \[(.*?)\]", block.group(1), re.DOTALL)
  return re.findall(r'"([^"]+)"', rule.group(1)) if rule else []


def _matches(pattern: str, subject: str) -> bool:
  wanted, given = pattern.split("."), subject.split(".")
  for position, token in enumerate(wanted):
    if token == ">":
      return len(given) > position
    if position >= len(given) or token not in ("*", given[position]):
      return False
  return len(wanted) == len(given)


def _may(role: str, direction: str, subject: str) -> bool:
  allowed = _subjects(role, direction, "allow")
  denied = _subjects(role, direction, "deny")
  return any(_matches(rule, subject) for rule in allowed) and not any(
    _matches(rule, subject) for rule in denied
  )


@pytest.mark.parametrize(
  ("role", "direction", "subject"),
  [
    ("engine", "publish", f"{JETSTREAM_SIGNAL_SUBJECT_PREFIX}.{STRATEGY}"),
    ("engine", "publish", f"{DEMO_SIGNAL_SUBJECT_PREFIX}.{STRATEGY}"),
    ("engine", "publish", f"{CHART_SUBJECT_PREFIX}.{STRATEGY}"),
    ("engine", "subscribe", CHART_REDRAW_SUBJECT),
    ("engine", "subscribe", "_INBOX_engine.abc.1"),
    ("worker", "publish", f"{JETSTREAM_TRADE_SUBJECT}.{WORKER}"),
    ("worker", "publish", f"{WORKER_CONNECTED_SUBJECT}.{WORKER}"),
    ("worker", "subscribe", ADMIN),
    ("worker", "subscribe", worker_subject(WORKER, WORKER_SIGNAL_KIND)),
    ("worker", "subscribe", worker_subject(WORKER, WORKER_ADMIN_KIND)),
    ("worker", "subscribe", worker_subject(WORKER, WORKER_SYSTEM_KIND)),
    ("worker", "subscribe", f"{worker_inbox_prefix(WORKER)}.abc.1"),
  ],
)
def test_each_role_can_do_its_job(role, direction, subject):
  assert _may(role, direction, subject)


@pytest.mark.parametrize("role", ["engine", "worker"])
@pytest.mark.parametrize(
  "subject", [ADMIN, ONE_WORKER_ADMIN, STRATEGY, STREAM_DELETE, BROKER_INBOX]
)
def test_only_the_broker_commands_workers_and_streams(role, subject):
  assert not _may(role, "publish", subject)


@pytest.mark.parametrize(
  ("role", "inbox"),
  [
    ("engine", BROKER_INBOX),
    ("worker", BROKER_INBOX),
    ("engine", f"{worker_inbox_prefix(WORKER)}.abc.1"),
    ("worker", "_INBOX_engine.abc.1"),
  ],
)
def test_no_role_can_listen_on_the_inbox_of_another(role, inbox):
  assert not _may(role, "subscribe", inbox)


@pytest.mark.parametrize("role", ["engine", "worker"])
def test_whoever_is_asked_may_answer(role):
  """Needed for CHART_REDRAW and PROP_REPORT. The answer goes to the inbox of the
  request, which is on nobody's publish list."""
  assert "allow_responses: true" in _role_block(role)


OTHERS = "other"


@pytest.mark.parametrize(
  ("direction", "subject"),
  [
    # Speaking as another worker, or as nobody in particular.
    ("publish", JETSTREAM_TRADE_SUBJECT),
    ("publish", f"{JETSTREAM_TRADE_SUBJECT}.{OTHERS}"),
    ("publish", f"{WORKER_CONNECTED_SUBJECT}.{OTHERS}"),
    ("publish", SYSTEM),
    ("publish", worker_subject(OTHERS, WORKER_SYSTEM_KIND)),
    ("publish", worker_subject(WORKER, WORKER_SIGNAL_KIND)),
    ("publish", f"{JETSTREAM_SIGNAL_SUBJECT_PREFIX}.{STRATEGY}"),
    # Listening in on others, or on strategies it was not given.
    ("subscribe", JETSTREAM_TRADE_SUBJECT),
    ("subscribe", f"{JETSTREAM_TRADE_SUBJECT}.{OTHERS}"),
    ("subscribe", SYSTEM),
    ("subscribe", STRATEGY),
    ("subscribe", ONE_WORKER_ADMIN),
    ("subscribe", worker_subject(OTHERS, WORKER_SIGNAL_KIND)),
    ("subscribe", f"{worker_inbox_prefix(OTHERS)}.abc.1"),
  ],
)
def test_a_worker_stays_within_its_own_subjects(direction, subject):
  assert not _may("worker", direction, subject)


def test_the_tracked_files_hold_no_password():
  tracked = "".join(
    path.read_text(encoding="utf-8") for path in sorted(CONFIG_DIR.glob("*.conf"))
  )

  assert re.findall(r"password:\s*([^\s,}]+)", tracked) == [
    "$NATS_TOKEN",  # sys
    "$NATS_TOKEN",  # broker
    "$NATS_ENGINE_TOKEN",
  ]


def test_the_base_file_has_one_place_for_the_workers():
  assert USERS_FILE.read_text(encoding="utf-8").count(WORKERS_MARKER) == 1
