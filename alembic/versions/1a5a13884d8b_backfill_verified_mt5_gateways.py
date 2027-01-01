"""Preserve verified MT5 accounts and positions before Forex gains cTrader.

Ambiguous accounts can lose their entry blocks, positions can miss their
closes and duplicate holders can keep a broadcast open. Refuse the upgrade
so the operator can resolve ownership on the old broker and retry.

Revision ID: 1a5a13884d8b
Revises: f3b7c1d8e492
Create Date: 2026-12-31 15:46:37.247385

"""

from alembic import op

revision = "1a5a13884d8b"
down_revision = "f3b7c1d8e492"
branch_labels = None
depends_on = None

# A bare ID alone proves nothing. Require a single Forex account, a recorded
# MT5 identity and no conflicting gateway for that ID. Crypto IDs are unrelated.
_VERIFIED = """
  WITH evidence AS (
    SELECT account_id, gateway, 1 AS account_row FROM accounts WHERE market = 'FOREX'
    UNION ALL
    SELECT account_id, gateway, 0 FROM trades WHERE market = 'FOREX'
    UNION ALL
    SELECT account_id, gateway, 0 FROM worker_keys
    WHERE market = 'FOREX' AND revoked_at IS NULL
    UNION ALL
    SELECT account_id, gateway, 0 FROM broadcast_message_workers
    WHERE market = 'FOREX' AND trim(gateway) <> '' AND gateway <> 'MT5'
  ), verified AS (
    SELECT account_id FROM evidence
    GROUP BY account_id
    HAVING sum(account_row) = 1
       AND count(*) FILTER (WHERE gateway = 'MT5') > 0
       AND count(*) FILTER (WHERE trim(gateway) <> '' AND gateway <> 'MT5') = 0
  )
"""

# Use the same scope for the update and the guard. An existing MT5 row
# reserves the identity even if that row already reported a close.
# Compare the status as text: an empty database runs the whole chain in one
# transaction, where PostgreSQL refuses an enum value an earlier revision added.
_LIVE_LEGACY_HOLDER = """
  legacy.market = 'FOREX' AND nullif(trim(legacy.gateway), '') IS NULL
  AND legacy.worker_id = 'FOREX--' || legacy.account_id
  AND legacy.latest_status IN ('OPENED', 'PARTIALLY_CLOSED')
  AND legacy.broadcast_message_id IN (
    SELECT id FROM broadcast_messages
    WHERE CAST(status AS TEXT) IN ('RUNNING', 'TP1')
  )
"""

_MT5_ON_CYCLE = """
  SELECT 1 FROM broadcast_message_workers AS other
  WHERE other.broadcast_message_id = legacy.broadcast_message_id
    AND other.worker_id = 'FOREX-MT5-' || legacy.account_id
"""

_UNRESOLVED = f"""
  WITH counts AS (
    SELECT
      (SELECT count(*) FROM accounts
       WHERE market = 'FOREX' AND nullif(trim(gateway), '') IS NULL) AS accounts,
      (SELECT count(*) FROM trades
       WHERE market = 'FOREX' AND is_running AND nullif(trim(gateway), '') IS NULL)
         AS positions,
      (SELECT count(*) FROM broadcast_message_workers AS legacy
       WHERE {_LIVE_LEGACY_HOLDER} AND EXISTS ({_MT5_ON_CYCLE})) AS worker_conflicts
  )
  SELECT * FROM counts
  WHERE accounts > 0 OR positions > 0 OR worker_conflicts > 0
"""


def upgrade() -> None:
  # Keep the evidence stable across the updates and the final check.
  op.execute(
    "LOCK TABLE accounts, trades, worker_keys, broadcast_messages, "
    "broadcast_message_workers IN SHARE ROW EXCLUSIVE MODE"
  )
  op.execute(
    _VERIFIED
    + """
    UPDATE accounts SET gateway = 'MT5'
    WHERE market = 'FOREX' AND nullif(trim(gateway), '') IS NULL
      AND account_id IN (SELECT account_id FROM verified)
    """
  )
  op.execute(
    _VERIFIED
    + """
    UPDATE trades AS legacy SET gateway = 'MT5'
    WHERE legacy.market = 'FOREX' AND nullif(trim(legacy.gateway), '') IS NULL
      AND legacy.account_id IN (SELECT account_id FROM verified)
      AND nullif(trim(legacy.ref_id), '') IS NOT NULL
      AND NOT EXISTS (
        SELECT 1 FROM trades AS other
        WHERE other.market = 'FOREX' AND other.account_id = legacy.account_id
          AND other.ref_id = legacy.ref_id AND other.id <> legacy.id
      )
    """
  )
  # A subsequent MT5 close must find the original holder on the live cycle.
  # A second worker row would leave the old one holding it open forever.
  op.execute(
    _VERIFIED
    + f"""
    UPDATE broadcast_message_workers AS legacy
    SET gateway = 'MT5', worker_id = 'FOREX-MT5-' || legacy.account_id
    WHERE {_LIVE_LEGACY_HOLDER}
      AND legacy.account_id IN (SELECT account_id FROM verified)
      AND NOT EXISTS ({_MT5_ON_CYCLE})
    """
  )
  # Run the check in PostgreSQL so an offline SQL export has the same guard.
  op.execute(f"""
    DO $guard$
    DECLARE missing record;
    BEGIN
      SELECT * INTO missing FROM ({_UNRESOLVED}) AS unresolved;
      IF FOUND THEN
        RAISE EXCEPTION
          'Unresolved Forex gateways for % accounts and % open trades. '
          'Found % conflicting MT5 broadcast holders. See docs/database.md before enabling cTrader.',
          missing.accounts, missing.positions, missing.worker_conflicts;
      END IF;
    END;
    $guard$
  """)


def downgrade() -> None:
  # The previous broker understands MT5. Erasing it would also erase gateways
  # recorded by workers after the upgrade.
  pass
