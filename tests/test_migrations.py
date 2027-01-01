"""The shape of the Alembic chain.

The container runs ``alembic upgrade head`` before the broker starts. With two heads
that command fails, and the container restarts in a loop. Git sees no conflict when
two branches each add a revision, so this is where it shows.
"""

from __future__ import annotations

from pathlib import Path

from alembic.script import ScriptDirectory

SCRIPTS = ScriptDirectory(str(Path(__file__).resolve().parents[1] / "alembic"))


def test_there_is_one_head():
  assert len(SCRIPTS.get_heads()) == 1


def test_a_database_with_only_one_of_the_joined_revisions_gets_the_other():
  head = SCRIPTS.get_current_head()
  for applied, missing in (
    ("1a5a13884d8b", "8df12aeb6051"),
    ("8df12aeb6051", "1a5a13884d8b"),
  ):
    steps = SCRIPTS.iterate_revisions(head, applied, implicit_base=True)
    assert missing in [step.revision for step in steps]
