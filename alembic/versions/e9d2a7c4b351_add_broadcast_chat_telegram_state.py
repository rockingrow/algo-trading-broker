"""whether each broadcast message is still on Telegram

``broadcast_message_chats.telegram_state`` says, per chat, whether the cycle's
message is posted, was never posted, or is gone — deleted by hand, by the
nightly expiry job, or by an operator's clean run.

``broadcast_messages.cleaned_at`` is the cycle-wide half of the same story: an
operator has asked for this trade to leave Telegram, so nothing is posted about
it again. It is stamped before the first delete call, which is what keeps a
delete Telegram carried out without answering from being followed by a fresh
message.

Rows already stored are backfilled from what they already record:

* a ``message_id`` means the message is posted;
* none, with ``deleted_at``, means the expiry job deleted it;
* none, with a ``delivered_seq``, means a send Telegram never answered — the
  only write that records a delivered sequence without an id;
* anything else was never posted.

Apply this **before** restarting the broker on the code that reads the new
column. A broker running ahead of the migration fails every load of a broadcast
cycle.

Revision ID: e9d2a7c4b351
Revises: c4b8e2f6a190
Create Date: 2026-12-17 12:00:00.000000

"""

from alembic import op

revision = "e9d2a7c4b351"
down_revision = "c4b8e2f6a190"
branch_labels = None
depends_on = None


def upgrade() -> None:
  op.execute("""
        DO $$
        BEGIN
            CREATE TYPE broadcasttelegramstateenum AS ENUM
                ('NOT_SENT', 'ON_TELEGRAM', 'UNCONFIRMED', 'GONE',
                 'EXPIRED', 'CLEANED');
        EXCEPTION
            WHEN duplicate_object THEN NULL;
        END
        $$;
    """)
  op.execute("""
        ALTER TABLE broadcast_message_chats
            ADD COLUMN IF NOT EXISTS telegram_state broadcasttelegramstateenum
            NOT NULL DEFAULT 'NOT_SENT';
    """)
  op.execute("""
        ALTER TABLE broadcast_messages
            ADD COLUMN IF NOT EXISTS cleaned_at timestamptz;
    """)
  # Only rows still at the default, so running this again changes nothing the
  # broker has written since.
  op.execute("""
        UPDATE broadcast_message_chats
        SET telegram_state = CASE
            WHEN message_id IS NOT NULL
                THEN 'ON_TELEGRAM'::broadcasttelegramstateenum
            WHEN deleted_at IS NOT NULL
                THEN 'EXPIRED'::broadcasttelegramstateenum
            ELSE 'UNCONFIRMED'::broadcasttelegramstateenum
        END
        WHERE telegram_state = 'NOT_SENT'
          AND (message_id IS NOT NULL OR deleted_at IS NOT NULL OR delivered_seq > 0);
    """)


def downgrade() -> None:
  op.execute("""
        ALTER TABLE broadcast_messages
            DROP COLUMN IF EXISTS cleaned_at;
    """)
  op.execute("""
        ALTER TABLE broadcast_message_chats
            DROP COLUMN IF EXISTS telegram_state;
    """)
  op.execute("""
        DROP TYPE IF EXISTS broadcasttelegramstateenum;
    """)
