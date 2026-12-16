"""single-target take-profit: the TP action and the tp column

A trade with one target used to be spelled ``tp2`` with ``tp1 = null`` and
closed with ``TP2``. It now has its own action, ``TP``, and its own level,
``tp``, on the signal and on the trade the worker reports back.

``signalactionenum`` gains ``TP`` (the ``signals``, ``trades`` and
``broadcast_messages`` action columns all use that type), and ``signals`` and
``trades`` gain a nullable ``tp`` column. Rows already stored keep ``tp`` null:
nothing before this revision carried it.

Apply this **before** restarting the broker on the code that accepts ``TP``. A
broker running ahead of the migration fails the insert of a ``TP`` signal with
an invalid-enum error.

Revision ID: 7a3e5c9d1b24
Revises: 125875cbf61f
Create Date: 2026-12-16 00:00:00.000000

"""

from alembic import op

revision = "7a3e5c9d1b24"
down_revision = "125875cbf61f"
branch_labels = None
depends_on = None


def upgrade() -> None:
  # After TP2, so the enum lists the take-profits together.
  op.execute("""
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_enum e
                JOIN pg_type t ON t.oid = e.enumtypid
                WHERE t.typname = 'signalactionenum' AND e.enumlabel = 'TP'
            ) THEN
                ALTER TYPE signalactionenum ADD VALUE 'TP' AFTER 'TP2';
            END IF;
        END $$;
    """)
  op.execute("""
        ALTER TABLE signals
            ADD COLUMN IF NOT EXISTS tp NUMERIC(20, 8);
    """)
  op.execute("""
        ALTER TABLE trades
            ADD COLUMN IF NOT EXISTS tp NUMERIC(20, 8);
    """)


def downgrade() -> None:
  op.execute("""
        ALTER TABLE trades
            DROP COLUMN IF EXISTS tp;
    """)
  op.execute("""
        ALTER TABLE signals
            DROP COLUMN IF EXISTS tp;
    """)
  # Postgres has no DROP VALUE on enum types — dropping TP would require
  # recreating the enum. Left in place; harmless if the downgrade is followed
  # by another upgrade.
