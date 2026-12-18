import subprocess
import sys

import pytest

from broker.helpers import emoji_constants as em
from broker.helpers.closed_body import (
  BROADCAST_DIVIDER,
  is_closed_body,
  is_short_closed_body,
)


@pytest.mark.parametrize("direction", [em.LONG, em.SHORT, em.DEFAULT_SIGNAL])
@pytest.mark.parametrize(
  "outcome", [em.TP, em.SL, em.R_SL, em.PARTIAL_STOP, em.FLAT, em.CYCLE_CLOSED]
)
def test_every_direction_and_closing_outcome_is_a_closed_body(direction, outcome):
  assert is_closed_body(f"{direction}{outcome} LONG XAGUSD · M15 · TP2")


@pytest.mark.parametrize("outcome", [em.CYCLE_RUNNING, em.TP1])
def test_a_running_or_partial_outcome_is_not(outcome):
  assert not is_closed_body(f"{em.LONG}{outcome} LONG XAGUSD · M15")


def test_the_collapsed_line_is_a_closed_body():
  assert is_closed_body("[CLOSED]Signal: 9F2C4B7E18A3D605")


def test_leading_whitespace_does_not_hide_a_closed_body():
  assert is_closed_body(f"\n  {em.LONG}{em.SL} LONG XAGUSD")


def test_a_short_closed_body_has_no_divider_and_no_box():
  assert is_short_closed_body(f"{em.LONG}{em.TP2} LONG XAGUSD · M15 · TP2\nSignal: 9F")
  assert is_short_closed_body("[CLOSED]Signal: 9F2C4B7E18A3D605")


def test_a_closed_full_body_is_not_short_even_without_an_actions_box():
  """A cycle closed by its row alone renders the position box and nothing after
  it: no ``<pre>`` to give it away, but the divider does."""
  body = f"{em.LONG}{em.TP2} LONG XAGUSD · M15\n{BROADCAST_DIVIDER}\nPrice: 100"
  assert is_closed_body(body)
  assert not is_short_closed_body(body)


def test_a_closed_body_with_further_boxes_is_not_short():
  body = f"{em.LONG}{em.TP2} LONG XAGUSD\n</pre>\n<pre>Actions:"
  assert not is_short_closed_body(body)


def test_a_running_body_is_not_short_closed():
  assert not is_short_closed_body(f"{em.LONG}{em.CYCLE_RUNNING} LONG XAGUSD")


@pytest.mark.parametrize(
  "module",
  [
    "broker.helpers.message_formatter",
    "broker.services.notification_service",
    "broker.helpers.closed_body",
  ],
)
def test_each_module_imports_first_in_a_fresh_interpreter(module):
  """The formatter reaches the notifier through the logger, and the notifier
  asks :func:`is_closed_body`: if that lived in the formatter, whichever was
  imported first would break the other. Only a fresh process shows it."""
  result = subprocess.run(
    [sys.executable, "-c", f"import {module}"],
    capture_output=True,
    text=True,
    timeout=60,
  )
  assert result.returncode == 0, result.stderr
