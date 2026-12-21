"""anti-spam state for the broadcast-reply lookups

``broadcast_reply_mutes`` holds one row per (broadcast chat, Telegram user) who
has asked the bot to read a trade back — the rolling allowance that lets a
normal reader through, and the escalating mute (minutes, hours, a day) that
stops somebody being deliberate about it.

The table exists rather than a dictionary in the bot because the last level
outlives a redeploy: a mute kept in memory is lifted by the next release.

Nothing reads it before the broker runs the code that writes it, and an empty
table means "nobody is muted", so this applies in either order with respect to
the restart.

Revision ID: d3f5a8c91b24
Revises: e9d2a7c4b351
Create Date: 2026-12-18 10:00:00.000000

"""

from alembic import op

revision = "d3f5a8c91b24"
down_revision = "e9d2a7c4b351"
branch_labels = None
depends_on = None


def upgrade() -> None:
  op.execute("""
    CREATE TABLE IF NOT EXISTS broadcast_reply_mutes (
      id UUID PRIMARY KEY,
      "createdAt" TIMESTAMPTZ NOT NULL DEFAULT now(),
      "updatedAt" TIMESTAMPTZ NOT NULL DEFAULT now(),
      broadcast_chat_id VARCHAR(64) NOT NULL,
      telegram_user_id BIGINT NOT NULL,
      request_count INTEGER NOT NULL DEFAULT 0,
      window_started_at TIMESTAMPTZ,
      strikes INTEGER NOT NULL DEFAULT 0,
      muted_until TIMESTAMPTZ,
      warned BOOLEAN NOT NULL DEFAULT false,
      last_request_at TIMESTAMPTZ,
      last_strike_at TIMESTAMPTZ,
      CONSTRAINT uq_broadcast_reply_mutes_chat_user
        UNIQUE (broadcast_chat_id, telegram_user_id)
    )
  """)
  op.execute("""
    CREATE INDEX IF NOT EXISTS ix_broadcast_reply_mutes_broadcast_chat_id
      ON broadcast_reply_mutes (broadcast_chat_id)
  """)
  op.execute("""
    CREATE INDEX IF NOT EXISTS ix_broadcast_reply_mutes_telegram_user_id
      ON broadcast_reply_mutes (telegram_user_id)
  """)
  # Partial: both readers of this column — the operator listing who is muted and
  # the sweep that clears the ones that have run out — only want rows that have
  # one.
  op.execute("""
    CREATE INDEX IF NOT EXISTS ix_broadcast_reply_mutes_muted_until
      ON broadcast_reply_mutes (muted_until)
      WHERE muted_until IS NOT NULL
  """)


def downgrade() -> None:
  op.execute("DROP TABLE IF EXISTS broadcast_reply_mutes")
