"""
broker/settings.py — Centralised settings loaded from .env / environment variables.

Settings are grouped into focused ``*Settings`` sub-models nested under the main
:class:`Settings` (e.g. ``settings.webhook.HOST``, ``settings.nats.url``). Each
sub-model carries an ``env_prefix`` so the on-disk env var names are unchanged —
``WEBHOOK_HOST`` still populates ``settings.webhook.HOST`` — and can be read
standalone in isolation (handy for tests). The main ``Settings`` keeps the
cross-group convenience properties (``broker_url``, ``nats_url``,
``postgres_dsn``) so existing callers of those are untouched.
"""

from __future__ import annotations

from urllib.parse import quote

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from broker.constants import (
  MAX_CLOSED_MESSAGE_TTL_SECONDS,
  MIN_CLOSED_MESSAGE_TTL_SECONDS,
)


# The Funnel port in front of NATS (config/tailscale/serve.json.template).
PUBLIC_NATS_PORT = 8443


def _config(prefix: str) -> SettingsConfigDict:
  """Shared sub-model config: read the same .env, ignore unrelated vars, and
  scope this group's fields to *prefix* so env var names stay flat."""
  return SettingsConfigDict(
    env_file=".env",
    env_file_encoding="utf-8",
    extra="ignore",
    env_prefix=prefix,
  )


class WebhookSettings(BaseSettings):
  """TradingView webhook server (env prefix ``WEBHOOK_``)."""

  model_config = _config("WEBHOOK_")

  HOST: str = "0.0.0.0"
  PORT: int = 80
  # Shared secret every producer sends as the payload's ``token``. Required:
  # left empty, the webhook answers 500 to every alert rather than accept any.
  SECRET: str = ""
  # Uvicorn's 5s default is shorter than the gap between TradingView alerts, so
  # TradingView reuses a pooled connection the server has already closed and the
  # alert dies as "server closed the connection unexpectedly".
  KEEPALIVE_TIMEOUT: int = 120
  # Hard deadline (seconds) for the JetStream enqueue on the HTTP path.
  # TradingView aborts a delivery that has not answered within a few seconds
  # ("request took too long and timed out"), while nats-py waits up to 5s for a
  # PubAck by default — longer than TradingView's patience, so a single slow ack
  # (NATS reconnecting, a busy file store) killed the alert. Anything slower
  # than this is handed to the deferred enqueue queue and the alert still gets
  # its 202.
  ENQUEUE_TIMEOUT: float = 1.0
  # Gap between deferred re-enqueue attempts, and how many are spent on one
  # envelope before it is dropped with an ERROR.
  DEFERRED_ENQUEUE_INTERVAL: float = 2.0
  DEFERRED_ENQUEUE_MAX_ATTEMPTS: int = 15


class BrokerApiSettings(BaseSettings):
  """Broker HTTP API (env prefix ``BROKER_``)."""

  model_config = _config("BROKER_")

  API_KEY: str  # BROKER_API_KEY — required
  API_PREFIX: str = ""  # optional prefix for API endpoints
  PUBLIC_URL: str = ""  # e.g. https://broker.example.com; falls back to host:port


class NatsSettings(BaseSettings):
  """NATS connection (broker → workers) (env prefix ``NATS_``)."""

  model_config = _config("NATS_")

  HOST: str = "localhost"  # overridden to "nats" inside Docker
  PORT: int = 4222
  # HTTP monitoring endpoint (/connz), read by ``make status``. Overridden to
  # 8222 inside Docker, like PORT: .env carries the host side of the mapping.
  MONITOR_PORT: int = 8222
  # Blank = every client shares TOKEN. "broker" = everybody has a login
  # (config/nats/), and TOKEN is this one's password.
  USER: str = ""
  TOKEN: str = ""  # shared token or password; both blank = no auth
  # The server's login list: the tracked part, and the copy with the workers in
  # it that the broker writes and the server reads (nats_user_directory.py).
  USERS_BASE_FILE: str = "config/nats/users.base.conf"
  USERS_FILE: str = "data/nats/users.conf"
  # Address handed to a new worker with its key. Blank = this node's public
  # Tailscale name when Tailscale is on (``Settings.worker_nats_url``).
  WORKER_URL: str = ""

  @property
  def has_logins(self) -> bool:
    return bool(self.USER)

  @property
  def url(self) -> str:
    return f"nats://{self.HOST}:{self.PORT}"

  @property
  def auth_options(self) -> dict[str, str]:
    """The credentials as ``nats.connect`` keywords.

    Passed as options and never as ``nats://user:password@host``: the URL is
    printed in logs and status lines.
    """
    if self.USER:
      return {"user": self.USER, "password": self.TOKEN}
    return {"token": self.TOKEN} if self.TOKEN else {}


class TailscaleSettings(BaseSettings):
  """This node's name on the tailnet (env prefix ``TAILSCALE_``).

  The Makefile runs Tailscale; the broker only reads what a worker outside the
  tailnet has to dial.
  """

  model_config = _config("TAILSCALE_")

  ENABLED: str = "false"
  HOSTNAME: str = ""
  DNS_NAME: str = ""

  @property
  def fqdn(self) -> str | None:
    """The public name, or ``None`` when Tailscale is off or half configured."""
    # The same spellings the Makefile accepts.
    active = self.ENABLED.strip().lower() in {"true", "1", "yes", "on"}
    if not (active and self.HOSTNAME and self.DNS_NAME):
      return None
    return f"{self.HOSTNAME}.{self.DNS_NAME}"


class PostgresSettings(BaseSettings):
  """PostgreSQL connection (env prefix ``POSTGRES_``)."""

  model_config = _config("POSTGRES_")

  HOST: str = "localhost"
  PORT: int = 5432
  DB: str = "algo_trading_broker"
  USER: str = "algo_trading"
  PASSWORD: str = "algotrading_broker_db_password"

  @property
  def dsn(self) -> str:
    return (
      f"postgresql+asyncpg://{quote(self.USER, safe='')}:{quote(self.PASSWORD, safe='')}"
      f"@{self.HOST}:{self.PORT}/{self.DB}"
    )


class LoggingSettings(BaseSettings):
  """Application logging (env prefix ``LOG_``)."""

  model_config = _config("LOG_")

  LEVEL: str = "INFO"


class DocsSettings(BaseSettings):
  """Interactive API docs (env prefix ``DOCS_``).

  Master switch for Swagger / ReDoc. Set ``DOCS_ENABLED=false`` in production to
  fully hide /docs, /redoc and /openapi.json.
  """

  model_config = _config("DOCS_")

  ENABLED: bool = False


class TelegramSettings(BaseSettings):
  """Telegram notification + error-log channels (env prefix ``TELEGRAM_``)."""

  model_config = _config("TELEGRAM_")

  ENABLED: bool = False
  BOT_TOKEN: str = ""
  # Every chat id in this group — BROKER_LOG_CHAT_IDS, PRIVATE_BROADCAST_CHAT_IDS
  # and LOG_CHAT_ID below — is resolved through
  # ``notification_service.parse_chat_targets``, so each accepts a
  # comma-separated list of chats, and any entry may address a topic inside a
  # supergroup that has Topics enabled by suffixing the topic id:
  # ``-1002173777783_924584`` sends with ``message_thread_id`` so the message
  # lands in that topic instead of General.
  BROKER_LOG_CHAT_IDS: str = ""  # management: NATS events, service start/stop
  PRIVATE_BROADCAST_CHAT_IDS: str = (
    ""  # signals: private/operator signal-cycle broadcast
  )

  # Per-request timeout (seconds) on api.telegram.org. On networks where
  # Telegram is throttled or filtered the TCP connection is accepted and then
  # no response ever arrives, so every send hangs for this long before raising
  # ``httpx.ReadTimeout``. Notifications are best-effort and are delivered off
  # the signal path (see ``QueuedNotifier``), so this only bounds how long one
  # stuck send occupies the notification queue.
  HTTP_TIMEOUT: float = 5.0

  # Read timeout (seconds) on api.telegram.org, separate from the connect
  # budget above. A send that times out *after* Telegram accepted it leaves
  # the broker without a ``message_id`` for a message that is already in the
  # chat (see ``SendOutcome.UNKNOWN``), so waiting longer for the answer is
  # cheaper than treating a slow reply as a lost message.
  HTTP_READ_TIMEOUT: float = 20.0

  # Token of the *bot-service* BotFather bot (the one end-users actually DM to
  # link and drive their account — BOT_TELEGRAM_TOKEN in the bot's config).
  # Read from the shared .env so the broker can DM an account's owner directly
  # (the live trade cards): a user can only be messaged by the bot they
  # started, and that is this bot, not the broker's own notification bot
  # (BOT_TOKEN). Empty disables owner broadcasts. Its env var breaks the
  # ``TELEGRAM_`` prefix, so it is pinned with an explicit alias.
  SERVICE_BOT_TOKEN: str = Field(default="", validation_alias="BOT_TELEGRAM_TOKEN")

  # Error-log hook: when enabled (and ENABLED is true), log records at ERROR
  # level or above are forwarded to the management chat (BROKER_LOG_CHAT_IDS).
  LOG_ERRORS_ENABLED: bool = False
  LOG_DEDUP_WINDOW: int = 60  # seconds — suppress identical messages
  # Dedicated bot/chat that receives forwarded ERROR logs, kept separate from
  # the main bot so a Telegram outage/ban on one never affects the other.
  # Both fall back to BOT_TOKEN / BROKER_LOG_CHAT_IDS when left empty.
  LOG_CHAT_ID: str = ""
  LOG_BOT_TOKEN: str = ""


class NotificationSettings(BaseSettings):
  """Notification rendering (env prefix ``NOTIFICATION_``)."""

  model_config = _config("NOTIFICATION_")

  # Fallback UTC offset (hours) used to render Telegram notification timestamps
  # when the ``notification_timezone`` broker setting is unset. Its env var
  # (``DEFAULT_NOTIFICATION_TIMEZONE_OFFSET_HOURS``) predates the prefix, so it
  # is pinned with an explicit alias.
  DEFAULT_TIMEZONE_OFFSET_HOURS: float = Field(
    default=7.0, validation_alias="DEFAULT_NOTIFICATION_TIMEZONE_OFFSET_HOURS"
  )


class BroadcastSettings(BaseSettings):
  """Telegram signal-cycle broadcast (env prefix ``BROADCAST_``)."""

  model_config = _config("BROADCAST_")

  # How long (seconds) the message of a closed cycle keeps its body before the
  # nightly job cuts it down to one line. This is the default only: a value set
  # from the admin API or the bot's /admin_closed_ttl is stored in ``broker_settings``
  # and wins over it. Bounded like that value: it is added to the current time
  # inside the transaction that closes a trade, so a typo has to fail at startup
  # rather than overflow there and take the close with it.
  CLOSED_MESSAGE_TTL_SECONDS: int = Field(
    default=3 * 86400,
    ge=MIN_CLOSED_MESSAGE_TTL_SECONDS,
    le=MAX_CLOSED_MESSAGE_TTL_SECONDS,
  )


class SignalSettings(BaseSettings):
  """Signal handler retry policy (env prefix ``SIGNAL_``)."""

  model_config = _config("SIGNAL_")

  # Total attempts the JetStream handler + retry job may spend on a single
  # signal before it is marked FAILED. Persisted as the initial ``attempts``
  # value on every new ``signals`` row; on each failed fan-out the row's
  # counter is decremented and re-picked up by the retry job until it hits 0.
  MAX_ATTEMPTS: int = 3
  # Poll cadence (seconds) of the retry job and the minimum gap between two
  # attempts on the same row — a row whose ``last_attempt`` is newer than
  # ``now - RETRY_INTERVAL_SECONDS`` is not re-picked, which stops the job from
  # racing an in-flight attempt.
  RETRY_INTERVAL_SECONDS: int = 15
  # How far a new entry's payload ``timestamp`` may sit from the broker's clock
  # when the signal is first handled. An entry (LONG/SHORT) older than this —
  # or stamped further in the future than this, which only a wrong producer
  # clock explains — is dropped before it is persisted: an entry that late is
  # priced for a market that has moved on. Closes are never gated. ``0`` turns
  # the gate off. An entry sent again after a failed publish is held to the same
  # limit, whichever path it came by.
  MAX_AGE_SECONDS: float = Field(default=60.0, ge=0)
  # Whether that limit also covers alerts delivered through
  # ``POST /secret/webhook``. Off by default: the limit was introduced for
  # producers that publish straight onto ``SIGNALS.<strategy>`` (QTE), which
  # stamp the moment a decision was made, whereas a TradingView alert template
  # may interpolate the bar's *open* time and would then have every entry
  # refused the day this is deployed. Turn it on once the alert templates are
  # known to send the time the alert fires (``{{timenow}}``). A signal's path
  # is read from the envelope the broker itself stamps, never from the payload
  # — the payload schema stays one for every producer.
  MAX_AGE_GATES_WEBHOOK: bool = False


class JetStreamSettings(BaseSettings):
  """JetStream consumers of the broker (env prefix ``JETSTREAM_``)."""

  model_config = _config("JETSTREAM_")

  # Consumer name is durable so a broker restart resumes from the same position
  # on the stream instead of skipping past unacked messages.
  SIGNAL_CONSUMER: str = "broker_signal_handler"
  # Durable consumer on the ``TRADES`` stream feeding ``TradeEventConsumer``.
  TRADE_CONSUMER: str = "broker_trade_handler"
  # Batch size and fetch timeout picked for a single-writer webhook: even the
  # noisiest TradingView setup rarely bursts more than a handful of alerts a
  # second, so 10-per-fetch keeps latency low while amortising the pull round trip.
  FETCH_BATCH: int = 10
  FETCH_TIMEOUT_SECONDS: float = 1.0


class ChartSettings(BaseSettings):
  """Position charts from QTE (env prefix ``CHART_``).

  See ``broker/services/chart_service.py``. Images are kept on disk, never in
  Postgres: ``DIR`` is git-ignored and mounted as a volume in Docker.
  """

  model_config = _config("CHART_")

  ENABLED: bool = True
  DIR: str = "data/charts"
  # How long attaching a chart keeps retrying after Telegram refused the edit.
  # A chart that arrives before its broadcast message needs no retry: the
  # dispatcher includes it in the first Rich Message.
  REPLY_RETRY_SECONDS: float = 600.0
  # Visible characters a legacy photo's caption may hold. Telegram's hard
  # limit is 1024; a higher value is clamped to it, a value under 300 (the
  # position box, never shed) is raised to 300.
  CAPTION_LIMIT: int = 1024
  # A chart is ~100 KB; anything far past that is not one.
  MAX_IMAGE_BYTES: int = 2_000_000


class Settings(BaseSettings):
  """Application-wide configuration, grouped into nested ``*Settings`` models."""

  model_config = SettingsConfigDict(
    env_file=".env",
    env_file_encoding="utf-8",
    extra="ignore",
  )

  webhook: WebhookSettings = Field(default_factory=WebhookSettings)
  broker_api: BrokerApiSettings = Field(default_factory=BrokerApiSettings)
  nats: NatsSettings = Field(default_factory=NatsSettings)
  tailscale: TailscaleSettings = Field(default_factory=TailscaleSettings)
  postgres: PostgresSettings = Field(default_factory=PostgresSettings)
  logging: LoggingSettings = Field(default_factory=LoggingSettings)
  docs: DocsSettings = Field(default_factory=DocsSettings)
  telegram: TelegramSettings = Field(default_factory=TelegramSettings)
  notification: NotificationSettings = Field(default_factory=NotificationSettings)
  broadcast: BroadcastSettings = Field(default_factory=BroadcastSettings)
  signal: SignalSettings = Field(default_factory=SignalSettings)
  jetstream: JetStreamSettings = Field(default_factory=JetStreamSettings)
  chart: ChartSettings = Field(default_factory=ChartSettings)

  # ── Cross-group convenience properties (kept flat for existing callers) ──

  @property
  def broker_url(self) -> str:
    if self.broker_api.PUBLIC_URL:
      return self.broker_api.PUBLIC_URL
    host = self.webhook.HOST if self.webhook.HOST != "0.0.0.0" else "localhost"
    return f"http://{host}:{self.webhook.PORT}"

  @property
  def nats_url(self) -> str:
    return self.nats.url

  @property
  def worker_nats_url(self) -> str | None:
    """The address a worker on somebody else's machine dials, if known.

    8443 is the port ``config/tailscale/serve.json.template`` opens to the
    internet for NATS.
    """
    if self.nats.WORKER_URL:
      return self.nats.WORKER_URL
    fqdn = self.tailscale.fqdn
    return f"tls://{fqdn}:{PUBLIC_NATS_PORT}" if fqdn else None

  @property
  def postgres_dsn(self) -> str:
    return self.postgres.dsn


settings = Settings()
