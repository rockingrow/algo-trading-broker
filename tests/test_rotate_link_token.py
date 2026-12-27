"""Whose token ``POST /admin/accounts/{account_uuid}/link-token/rotate`` rotates.

``accounts`` is unique on (market, gateway, account_id), so two owners may share
an ``account_id``. Rotating unlinks everyone holding the account and answers with
a secret that opens it, so the wrong row costs one owner their access and hands
the other a way into it. The statements run for real on an in-memory SQLite: a
fake session returning canned rows would decide which row is picked itself.
"""

from __future__ import annotations

import contextlib
import uuid

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import JSON, Column, MetaData, Table, create_engine, select
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from broker.db import repository as repo_mod
from broker.db.models import Account, AccountBotLink, AccountLinkToken, BotSession
from broker.db.repository import SqlAlchemyAccountRepository
from broker.providers import get_account_repository
from broker.router import get_core_router
from broker.schemas.account_schema import MarketTypeEnum
from broker.schemas.core import BotPlatformTypeEnum
from broker.security.ensure_api_key import ensure_api_key

SHARED_ID = "100234"
OWNERS = {"MT5": 1, "OTHER": 2}

# The real table cannot be created on SQLite: ``settings`` is JSONB.
ACCOUNTS = Table(
  "accounts",
  MetaData(),
  *(
    Column(
      column.name,
      JSON() if column.name == "settings" else column.type,
      primary_key=column.primary_key,
    )
    for column in Account.__table__.c
  ),
)


class _AsyncSession:
  """The ``AsyncSession`` methods the rotation uses, over a sync session (no
  async SQLite driver is installed)."""

  def __init__(self, session: Session) -> None:
    self._session = session

  async def execute(self, statement):
    return self._session.execute(statement)

  def add(self, row) -> None:
    self._session.add(row)


@pytest.fixture
def engine(monkeypatch):
  engine = create_engine(
    "sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False}
  )
  ACCOUNTS.create(engine)
  for model in (AccountBotLink, AccountLinkToken, BotSession):
    model.__table__.create(engine)

  @contextlib.asynccontextmanager
  async def get_session():
    with Session(engine, expire_on_commit=False) as session, session.begin():
      yield _AsyncSession(session)

  monkeypatch.setattr(repo_mod._session, "get_session", get_session)
  yield engine
  engine.dispose()


@pytest.fixture
def client(engine):
  app = FastAPI()
  app.include_router(get_core_router())
  app.dependency_overrides[ensure_api_key] = lambda: None
  app.dependency_overrides[get_account_repository] = SqlAlchemyAccountRepository
  return TestClient(app)


def _add_owned_account(engine, gateway: str, user_id: int) -> uuid.UUID:
  """An account with a valid token, linked to and active for *user_id*."""
  account_uuid = uuid.uuid4()
  with Session(engine) as session, session.begin():
    session.add_all(
      [
        Account(
          id=account_uuid,
          account_id=SHARED_ID,
          market=MarketTypeEnum.FOREX,
          gateway=gateway,
          settings={},
        ),
        AccountLinkToken(id=uuid.uuid4(), account_id=account_uuid, token=uuid.uuid4()),
        AccountBotLink(
          id=uuid.uuid4(),
          account_id=account_uuid,
          platform=BotPlatformTypeEnum.TELEGRAM,
          platform_user_id=str(user_id),
        ),
        BotSession(
          id=uuid.uuid4(),
          platform=BotPlatformTypeEnum.TELEGRAM,
          platform_user_id=str(user_id),
          active_account_id=account_uuid,
        ),
      ]
    )
  return account_uuid


def _access(engine, account_uuid: uuid.UUID) -> tuple[list, list, list]:
  """Valid tokens, linked users and users with the account active."""
  with Session(engine) as session:
    tokens = session.scalars(
      select(AccountLinkToken.token).where(
        AccountLinkToken.account_id == account_uuid,
        AccountLinkToken.revoked_at.is_(None),
      )
    ).all()
    linked = session.scalars(
      select(AccountBotLink.platform_user_id).where(
        AccountBotLink.account_id == account_uuid
      )
    ).all()
    active = session.scalars(
      select(BotSession.platform_user_id).where(
        BotSession.active_account_id == account_uuid
      )
    ).all()
  return list(tokens), list(linked), list(active)


def _add_both_owners(engine) -> dict[str, uuid.UUID]:
  return {
    gateway: _add_owned_account(engine, gateway, user_id)
    for gateway, user_id in OWNERS.items()
  }


@pytest.mark.parametrize("target", OWNERS)
def test_rotating_one_owner_leaves_the_other_alone(engine, client, target):
  rows = _add_both_owners(engine)
  [other] = rows.keys() - {target}
  untouched = _access(engine, rows[other])

  response = client.post(f"/admin/accounts/{rows[target]}/link-token/rotate")

  assert response.status_code == 200
  body = response.json()
  issued = uuid.UUID(body.pop("link_token"))
  assert body == {"account_id": SHARED_ID, "market": "FOREX", "gateway": target}
  assert _access(engine, rows[other]) == untouched
  assert _access(engine, rows[target]) == ([issued], [], [])


@pytest.mark.parametrize(
  ("address", "status_code"),
  [(str(uuid.UUID(int=0)), 404), (SHARED_ID, 422)],
  ids=["unknown-uuid", "bare-account-id"],
)
def test_an_address_that_names_no_account_changes_nothing(
  engine, client, address, status_code
):
  rows = _add_both_owners(engine)
  before = {gateway: _access(engine, row) for gateway, row in rows.items()}

  response = client.post(f"/admin/accounts/{address}/link-token/rotate")

  assert response.status_code == status_code
  assert {gateway: _access(engine, row) for gateway, row in rows.items()} == before
