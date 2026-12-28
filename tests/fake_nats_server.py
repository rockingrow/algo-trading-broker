"""A NATS server small enough to read, for tests of what nats-py really does.

It speaks just enough of the protocol over a real socket on localhost: core
publish/subscribe with replies, the JetStream calls that create a stream or a
consumer, and one pull consumer. What a hand-written fake client cannot show is
how nats-py behaves when the server sends ``-ERR`` or stops answering, and that
is what ``send_error``, ``drop`` and ``silent`` are for.
"""

from __future__ import annotations

import asyncio
import json
import time

INFO = {
  "server_id": "fake",
  "version": "2.10.0",
  "proto": 1,
  "max_payload": 1048576,
  "headers": True,
}


def _matches(pattern: str, subject: str) -> bool:
  want, have = pattern.split("."), subject.split(".")
  for index, token in enumerate(want):
    if token == ">":
      return len(have) > index
    if index >= len(have) or token not in ("*", have[index]):
      return False
  return len(want) == len(have)


class NewClientHooks:
  """The part of ``NatsClient`` a fake connection needs to accept subscribers."""

  hooks: tuple = ()

  def on_new_client(self, hook) -> None:
    self.hooks = (*self.hooks, hook)

  def off_new_client(self, hook) -> None:
    self.hooks = tuple(known for known in self.hooks if known != hook)


class _Client:
  def __init__(self, writer: asyncio.StreamWriter) -> None:
    self.writer = writer
    self.subscriptions: dict[str, str] = {}


class FakeNatsServer:
  def __init__(self) -> None:
    self.port = 0
    self.connects = 0
    self.published: list[tuple[str, bytes]] = []
    #: Set to refuse every new login with this ``-ERR``.
    self.refuse_with: str | None = None
    #: Hold back the answer to PING, as a stalled server does, until ``resume``.
    self.silent = False
    self._owed_pongs: list[asyncio.StreamWriter] = []
    #: JetStream API subjects (by prefix) answered with an error.
    self.broken_api: str | None = None
    self._server: asyncio.Server | None = None
    self._clients: list[_Client] = []
    self._pull_requests: list[str] = []

  async def start(self) -> None:
    self._server = await asyncio.start_server(self._serve, "127.0.0.1", self.port)
    self.port = self._server.sockets[0].getsockname()[1]

  async def stop(self) -> None:
    """Stop listening and cut every connection."""
    if self._server is not None:
      self._server.close()
      self._server = None
    self.drop()

  def drop(self) -> None:
    for client in self._clients:
      client.writer.close()
    self._clients.clear()

  def resume(self) -> None:
    """Answer again, starting with every PING held back."""
    self.silent = False
    for writer in self._owed_pongs:
      writer.write(b"PONG\r\n")
    self._owed_pongs.clear()

  def send_error(self, text: str) -> None:
    for client in self._clients:
      client.writer.write(f"-ERR '{text}'\r\n".encode())

  def subjects(self) -> set[str]:
    """What the connected clients listen to, reply inboxes aside."""
    return {
      subject
      for client in self._clients
      for subject in client.subscriptions.values()
      if not subject.startswith("_INBOX")
    }

  def deliver(self, subject: str, data: bytes, reply: str = "") -> None:
    for client in self._clients:
      for sid, pattern in client.subscriptions.items():
        if _matches(pattern, subject):
          head = f"MSG {subject} {sid} {reply} {len(data)}".replace("  ", " ")
          client.writer.write(head.encode() + b"\r\n" + data + b"\r\n")

  def answer_pull(self, data: bytes) -> None:
    """Hand *data* to the pull consumer that asked last."""
    inbox = self._pull_requests.pop()
    self.deliver(inbox, data, reply=f"$JS.ACK.S.d.1.1.1.{time.time_ns()}.0")

  @property
  def has_pull_request(self) -> bool:
    return bool(self._pull_requests)

  async def _serve(self, reader, writer) -> None:
    self.connects += 1
    client = _Client(writer)
    writer.write(b"INFO " + json.dumps(INFO).encode() + b"\r\n")
    try:
      while line := await reader.readline():
        verb, *words = line.decode().split()
        if verb == "CONNECT":
          if self.refuse_with is not None:
            writer.write(f"-ERR '{self.refuse_with}'\r\n".encode())
            writer.close()
            return
          self._clients.append(client)
        elif verb == "PING":
          if self.silent:
            self._owed_pongs.append(writer)
          else:
            writer.write(b"PONG\r\n")
        elif verb == "SUB":
          client.subscriptions[words[-1]] = words[0]
        elif verb == "UNSUB" and len(words) == 1:
          client.subscriptions.pop(words[0], None)
        elif verb == "PUB":
          body = await reader.readexactly(int(words[-1]) + 2)
          self._route(words[0], words[1] if len(words) == 3 else "", body[:-2])
    except (ConnectionError, asyncio.IncompleteReadError):
      pass
    finally:
      if client in self._clients:
        self._clients.remove(client)
      writer.close()

  def _route(self, subject: str, reply: str, data: bytes) -> None:
    if not subject.startswith("$JS.API."):
      self.published.append((subject, data))
      self.deliver(subject, data, reply)
      return
    call = subject.removeprefix("$JS.API.")
    if call.startswith("CONSUMER.MSG.NEXT."):
      self._pull_requests.append(reply)
      return
    if self.broken_api is not None and call.startswith(self.broken_api):
      answer = {"error": {"code": 503, "err_code": 10008, "description": "broken"}}
    elif call.startswith("STREAM."):
      answer = {
        "config": json.loads(data),
        "created": "2026-01-01T00:00:00Z",
        "state": {
          "messages": 0,
          "bytes": 0,
          "first_seq": 0,
          "last_seq": 0,
          "consumer_count": 0,
        },
      }
    else:
      answer = {
        "stream_name": "S",
        "name": "d",
        "config": {"durable_name": "d", "ack_policy": "explicit"},
        "created": "2026-01-01T00:00:00Z",
      }
    self.deliver(reply, json.dumps(answer).encode())
