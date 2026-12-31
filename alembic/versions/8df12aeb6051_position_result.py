"""Store worker-reported position results without estimating historical values."""

import sqlalchemy as sa
from alembic import op

revision = "8df12aeb6051"
down_revision = "f3b7c1d8e492"
branch_labels = None
depends_on = None


def upgrade() -> None:
  op.add_column("trade_notifications", sa.Column("result_key", sa.String(160)))
  op.add_column("trades", sa.Column("exit_reason", sa.String(128)))
  op.add_column("trades", sa.Column("realized_pnl", sa.Numeric(20, 8)))


def downgrade() -> None:
  op.drop_column("trade_notifications", "result_key")
  op.drop_column("trades", "realized_pnl")
  op.drop_column("trades", "exit_reason")
