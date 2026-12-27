"""Every route is behind the API-key guard unless it is listed here as public.

The admin and Telegram routers are assembled from modules whose own routers carry
no guard, so this walks the assembled application: a module mounted past the
guard fails here, whatever it serves.
"""

from __future__ import annotations

import re

import pytest
from fastapi import FastAPI
from fastapi.routing import iter_route_contexts
from fastapi.testclient import TestClient

from broker.router import get_core_router
from broker.security import ensure_api_key as guard
from broker.security.ensure_api_key import ensure_api_key

# The webhook authenticates with the token in its body.
PUBLIC_ROUTES = {("GET", "/v1/health"), ("POST", "/secret/webhook")}


def _app() -> FastAPI:
  # No docs routes: they are FastAPI's own, switched by DOCS_ENABLED.
  app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
  app.include_router(get_core_router())
  return app


ROUTES = {
  (method, route.path): route
  for route in iter_route_contexts(_app().routes)
  for method in route.methods
}
GUARDED = sorted(ROUTES.keys() - PUBLIC_ROUTES)


@pytest.fixture
def client(monkeypatch):
  monkeypatch.setattr(guard.settings.broker_api, "API_KEY", "test-api-key")
  # Nothing is overridden: a route past the guard would run for real and answer
  # something other than 401.
  with TestClient(_app(), raise_server_exceptions=False) as test_client:
    yield test_client


def test_the_walk_sees_the_routers():
  # An empty walk would let every other test here pass.
  assert PUBLIC_ROUTES <= ROUTES.keys()
  paths = [path for _, path in GUARDED]
  assert ("GET", "/admin/settings") in GUARDED
  assert ("POST", "/admin/flat") in GUARDED
  assert ("POST", "/admin/worker-keys/revoke") in GUARDED
  assert ("POST", "/v1/telegram/{telegram_user_id}/commands/flat") in GUARDED
  assert sum(path.startswith("/admin") for path in paths) >= 37
  assert sum(path.startswith("/v1/telegram") for path in paths) >= 19


@pytest.mark.parametrize(("method", "path"), GUARDED)
def test_route_depends_on_the_guard(method, path):
  calls = [dependency.dependency for dependency in ROUTES[method, path].dependencies]
  assert ensure_api_key in calls


@pytest.mark.parametrize("headers", [{}, {"X-API-KEY": "wrong"}])
def test_guarded_routes_refuse_a_caller_without_the_key(client, headers):
  answers = {}
  for method, path in GUARDED:
    url = re.sub(r"{[^}]+}", "1", path)
    response = client.request(method, url, headers=headers)
    answers[method, path] = response.status_code
  assert answers == dict.fromkeys(GUARDED, 401)
