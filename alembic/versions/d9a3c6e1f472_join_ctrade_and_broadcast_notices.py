"""Join the ctrade gateway chain and the broadcast notices table into one head.

Both were written on top of 8df12aeb6051 on separate branches. Chaining one after
the other instead would be lost on a database that already has the later one.

To roll back, name the target, as for c41d7e09b2a5: one step down is ambiguous here,
and Alembic refuses it.

Revision ID: d9a3c6e1f472
Revises: c41d7e09b2a5, b5d2f8a1c360
Create Date: 2027-01-02 12:00:00.000000

"""

revision = "d9a3c6e1f472"
down_revision = ("c41d7e09b2a5", "b5d2f8a1c360")
branch_labels = None
depends_on = None


def upgrade() -> None:
  pass


def downgrade() -> None:
  pass
