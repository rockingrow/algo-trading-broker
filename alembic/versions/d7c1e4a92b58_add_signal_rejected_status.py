"""signals.status REJECTED: a signal the broker decided not to deliver

The freshness gate refuses an entry whose payload ``timestamp`` is outside
``SIGNAL_MAX_AGE_SECONDS``, and refuses the closes of a cycle whose entry it
already refused. Until now a refusal left no trace but a log line and a
Telegram notice, which is not enough for a signal path that handles real
money: a producer publishing straight onto ``SIGNALS.<strategy>`` is never told
its signal was refused, so the broker's own table is the only place the
decision can be read back from.

``REJECTED`` is deliberately not ``FAILED``. ``FAILED`` is a signal the broker
meant to deliver and could not; ``REJECTED`` is one it decided not to deliver.
The reconnect replay (``list_recent_by_strategies``) selects only ``PUBLISHED``
and ``QUEUED``, so a rejected row is never handed to a worker that connects
later, exactly like a ``FAILED`` one.

No reason column: the row carries ``timestamp`` and ``createdAt``, and their
difference is the age the gate measured, which is the only refusal reason the
broker has today.

Revision ID: d7c1e4a92b58
Revises: 7a3e5c9d1b24
Create Date: 2026-12-16 00:00:00.000000

"""

from alembic import op

revision = "d7c1e4a92b58"
down_revision = "7a3e5c9d1b24"
branch_labels = None
depends_on = None


def upgrade() -> None:
  # Guarded like the FAILED value before it: ``ALTER TYPE ... ADD VALUE`` has
  # no ``IF NOT EXISTS`` on every supported Postgres, and the migration has to
  # stay re-runnable against a database that already carries the label.
  op.execute("""
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_enum e
                JOIN pg_type t ON t.oid = e.enumtypid
                WHERE t.typname = 'signalstatusenum' AND e.enumlabel = 'REJECTED'
            ) THEN
                ALTER TYPE signalstatusenum ADD VALUE 'REJECTED';
            END IF;
        END $$;
    """)


def downgrade() -> None:
  # Postgres has no DROP VALUE on enum types — removing REJECTED would mean
  # recreating the type and rewriting every row that uses it. Left in place,
  # like FAILED before it; harmless if the downgrade is followed by another
  # upgrade.
  pass
