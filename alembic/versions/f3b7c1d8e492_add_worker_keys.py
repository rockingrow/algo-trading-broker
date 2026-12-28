"""worker_keys: one NATS login per worker

``/admin_worker_add`` hands each worker its own key and
``/admin_worker_revoke`` takes it back. The table keeps the bcrypt hash the
NATS server checks, never the key; the broker renders the active rows into the
server's user list (``broker/services/nats_user_directory.py``).

``trades.follow_exits`` says whether a position may bring its strategy's exit
signals to its worker. The report that creates the row is written by that worker,
so the broker decides it from the key. Every row there is stays ``true``: those
workers shared one token and were allowed everything.

Revision ID: f3b7c1d8e492
Revises: e9d2a7c4b351
Create Date: 2026-12-24 00:00:00.000000

"""

from alembic import op

revision = "f3b7c1d8e492"
down_revision = "e9d2a7c4b351"
branch_labels = None
depends_on = None


def upgrade() -> None:
  op.execute("""
        CREATE TABLE IF NOT EXISTS worker_keys (
            id                UUID PRIMARY KEY,
            name              VARCHAR(32) NOT NULL,
            key_hash          VARCHAR(80) NOT NULL,
            key_last4         VARCHAR(4)  NOT NULL,
            strategies        JSONB,
            removed_strategies JSONB NOT NULL DEFAULT '{}'::jsonb,
            market            VARCHAR(20),
            gateway           VARCHAR(50),
            account_id        VARCHAR(50),
            activated_at      TIMESTAMPTZ,
            last_connected_at TIMESTAMPTZ,
            revoked_at        TIMESTAMPTZ,
            "createdAt"       TIMESTAMPTZ NOT NULL DEFAULT now(),
            "updatedAt"       TIMESTAMPTZ NOT NULL DEFAULT now()
        );
    """)
  # Partial, so a revoked worker's name and account can be given a new key.
  op.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS uq_worker_keys_active_name
            ON worker_keys (name)
            WHERE revoked_at IS NULL;
    """)
  op.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS uq_worker_keys_active_account
            ON worker_keys (market, gateway, account_id)
            WHERE revoked_at IS NULL;
    """)
  op.execute("""
        ALTER TABLE trades
            ADD COLUMN IF NOT EXISTS follow_exits BOOLEAN NOT NULL DEFAULT true;
    """)


def downgrade() -> None:
  op.execute("ALTER TABLE trades DROP COLUMN IF EXISTS follow_exits;")
  op.execute("DROP TABLE IF EXISTS worker_keys;")
