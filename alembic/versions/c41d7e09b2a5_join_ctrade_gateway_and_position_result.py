"""Join the gateway backfill and the position result columns into one head.

Both were written on top of f3b7c1d8e492 on separate branches. Chaining one after
the other instead would be lost on a database that already has the later one:
Alembic would call it up to date and never add the missing columns.

To roll back, name the target: ``make db-downgrade rev=f3b7c1d8e492`` takes back all
three. One step down is ambiguous here, and Alembic refuses it. Back up the database
first: the downgrade of 8df12aeb6051 drops the PnL and the exit reason of every trade,
and upgrading again adds the columns back empty.

Revision ID: c41d7e09b2a5
Revises: 1a5a13884d8b, 8df12aeb6051
Create Date: 2027-01-01 12:00:00.000000

"""

revision = "c41d7e09b2a5"
down_revision = ("1a5a13884d8b", "8df12aeb6051")
branch_labels = None
depends_on = None


def upgrade() -> None:
  pass


def downgrade() -> None:
  pass
