"""Queue the public reply notices that are due to be deleted from Telegram.

Starts empty: the replies posted before this revision have no recorded time, so
nothing says whether Telegram still lets the bot delete them.
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "b5d2f8a1c360"
down_revision = "8df12aeb6051"
branch_labels = None
depends_on = None


def upgrade() -> None:
  op.create_table(
    "broadcast_notices",
    sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
    sa.Column("broadcast_message_id", postgresql.UUID(as_uuid=True), nullable=False),
    sa.Column("chat_id", sa.String(64), nullable=False),
    sa.Column("message_id", sa.String(64), nullable=False),
    sa.Column("posted_at", sa.DateTime(timezone=True), nullable=False),
    sa.Column(
      "createdAt",
      sa.DateTime(timezone=True),
      nullable=False,
      server_default=sa.func.now(),
    ),
    sa.Column(
      "updatedAt",
      sa.DateTime(timezone=True),
      nullable=False,
      server_default=sa.func.now(),
    ),
    sa.ForeignKeyConstraint(
      ["broadcast_message_id"], ["broadcast_messages.id"], ondelete="CASCADE"
    ),
  )
  op.create_index(
    op.f("ix_broadcast_notices_broadcast_message_id"),
    "broadcast_notices",
    ["broadcast_message_id"],
  )
  op.create_index(
    op.f("ix_broadcast_notices_posted_at"), "broadcast_notices", ["posted_at"]
  )


def downgrade() -> None:
  op.drop_table("broadcast_notices")
