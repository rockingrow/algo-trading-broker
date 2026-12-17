"""closed broadcast messages expire: deadline, delete state, notice ids

A broadcast cycle that closes is stamped with the moment its Telegram messages
become due for deletion (``broadcast_messages.expires_at``), and a nightly job
deletes them. It records when Telegram first refused one
(``delete_first_refused_at``), so it can give up on messages Telegram keeps
refusing.
``broadcast_message_chats`` records what that job needs per chat:
the ids of the reply notices posted under the message, so they go with it, and
when the chat's messages were deleted (``deleted_at``).

Rows already stored keep ``expires_at`` null, which means "never": cycles closed
before this revision are not backfilled and their messages stay as they are.

Apply this **before** restarting the broker on the code that reads the new
columns. A broker running ahead of the migration fails every load of a
broadcast cycle.

Revision ID: c4b8e2f6a190
Revises: 7a3e5c9d1b24
Create Date: 2026-12-17 00:00:00.000000

"""

from alembic import op

revision = "c4b8e2f6a190"
down_revision = "7a3e5c9d1b24"
branch_labels = None
depends_on = None


def upgrade() -> None:
  op.execute("""
        ALTER TABLE broadcast_messages
            ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ;
    """)
  op.execute("""
        ALTER TABLE broadcast_messages
            ADD COLUMN IF NOT EXISTS delete_first_refused_at TIMESTAMPTZ;
    """)
  # The nightly job asks for one thing: cycles whose expiry has passed. Most
  # rows ever written have none, so the index only carries the ones that do.
  op.execute("""
        CREATE INDEX IF NOT EXISTS ix_broadcast_messages_expires_at
            ON broadcast_messages (expires_at)
            WHERE expires_at IS NOT NULL;
    """)
  op.execute("""
        ALTER TABLE broadcast_message_chats
            ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;
    """)
  op.execute("""
        ALTER TABLE broadcast_message_chats
            ADD COLUMN IF NOT EXISTS notice_message_ids JSONB
            NOT NULL DEFAULT '[]'::jsonb;
    """)


def downgrade() -> None:
  op.execute("""
        ALTER TABLE broadcast_message_chats
            DROP COLUMN IF EXISTS notice_message_ids;
    """)
  op.execute("""
        ALTER TABLE broadcast_message_chats
            DROP COLUMN IF EXISTS deleted_at;
    """)
  op.execute("""
        DROP INDEX IF EXISTS ix_broadcast_messages_expires_at;
    """)
  op.execute("""
        ALTER TABLE broadcast_messages
            DROP COLUMN IF EXISTS delete_first_refused_at;
    """)
  op.execute("""
        ALTER TABLE broadcast_messages
            DROP COLUMN IF EXISTS expires_at;
    """)
