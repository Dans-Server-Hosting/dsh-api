"""Configuration, read once from the environment."""

from __future__ import annotations

import os
from dataclasses import dataclass, field

DEFAULT_ADMIN_USERS = "dmccoystephenson"
# Every server starts with Dan's Plugin Manager plus ViaVersion + ViaBackwards,
# so clients on other Minecraft versions can join (ViaVersion 5.12.0 is the
# first release that admits 26.3 clients to a 26.2 server; 5.11.0 was the
# first that worked on 26.2 at all -- the 5.6.x pair enabled but never
# injected). ViaBackwards `depend`s on ViaVersion: both or neither. GitHub
# release assets are immutable, so each entry pins one exact jar.
DEFAULT_PLUGINS = ",".join(
    (
        "https://github.com/Dans-Plugins/Dans-Plugin-Manager/releases/download/"
        "v0.7.0-SNAPSHOT-8-8-2026/DansPluginManager-0.7.0-SNAPSHOT-8-8-2026.jar",
        "https://github.com/ViaVersion/ViaVersion/releases/download/5.12.0/ViaVersion-5.12.0.jar",
        "https://github.com/ViaVersion/ViaBackwards/releases/download/5.12.0/ViaBackwards-5.12.0.jar",
    )
)


def split_csv(value: str) -> tuple[str, ...]:
    return tuple(item.strip() for item in value.split(",") if item.strip())


THUMBNAIL_MODES = ("off", "manual", "auto")


def thumbnail_mode(value: str) -> str:
    """``DSH_WORLD_THUMBNAILS``; anything unrecognised is ``off``, so a typo
    never switches the feature on."""
    value = value.strip().lower()
    return value if value in THUMBNAIL_MODES else "off"


@dataclass(frozen=True)
class Limits:
    """The free-tier profile, as numbers the portal can display.

    These describe what the cluster enforces; they are configuration, not
    constants, so the two can be kept in step without a code change.
    """

    heap_gb: float = 3
    memory_limit_gib: float = 3.5
    world_quota_gib: float = 5
    idle_minutes: int = 20
    max_awake_servers: int = 12
    max_registered_servers: int = 40
    archive_after_days: int = 60
    backup_retention_days: int = 14
    minecraft_version: str = "26.2"

    @classmethod
    def from_env(cls, env: dict[str, str]) -> Limits:
        return cls(
            heap_gb=float(env.get("DSH_LIMIT_HEAP_GB", cls.heap_gb)),
            memory_limit_gib=float(env.get("DSH_LIMIT_MEMORY_LIMIT_GIB", cls.memory_limit_gib)),
            world_quota_gib=float(env.get("DSH_LIMIT_WORLD_QUOTA_GIB", cls.world_quota_gib)),
            idle_minutes=int(env.get("DSH_LIMIT_IDLE_MINUTES", cls.idle_minutes)),
            max_awake_servers=int(env.get("DSH_LIMIT_MAX_AWAKE", cls.max_awake_servers)),
            max_registered_servers=int(
                env.get("DSH_LIMIT_MAX_REGISTERED", cls.max_registered_servers)
            ),
            archive_after_days=int(env.get("DSH_LIMIT_ARCHIVE_AFTER_DAYS", cls.archive_after_days)),
            backup_retention_days=int(
                env.get("DSH_LIMIT_BACKUP_RETENTION_DAYS", cls.backup_retention_days)
            ),
            minecraft_version=env.get("DSH_LIMIT_MINECRAFT_VERSION", cls.minecraft_version),
        )


@dataclass(frozen=True)
class Settings:
    db_path: str = "dsh-api.db"
    jwt_secret: str = ""
    base_domain: str = "dansserverhosting.com"
    node_ip: str = ""
    omcsi_dir: str = "/opt/omcsi"
    backup_dir: str = "/backups"
    rollout_timeout: str = "5m"
    service_account_namespace: str = "dsh-api"
    service_account_name: str = "dsh-api"
    """The ServiceAccount the API runs as; each tenant namespace gets a
    RoleBinding granting it the dsh-api-tenant ClusterRole there."""
    max_servers_per_tenant: int = 1
    admin_users: frozenset[str] = frozenset(split_csv(DEFAULT_ADMIN_USERS))
    default_plugins: tuple[str, ...] = split_csv(DEFAULT_PLUGINS)
    plugin_selection: bool = False
    """Tenants choose their plugins (RFC 0020). Needs every server on an OMCSI
    image that reconciles the <name>-plugins ConfigMap at boot; until then the
    routes answer 503 and new servers get DEFAULT_PLUGINS as before."""
    dpc_api: str = "https://api.dansplugins.com"
    limits: Limits = field(default_factory=Limits)
    world_export: bool = False
    """Owners can export their world as 3D (RFC 0021). Needs the export image
    on the node (DSH_EXPORT_IMAGE) and the exports volume; until then every
    export route answers 503."""
    export_dir: str = "/exports"
    export_image: str = "dsh-world-export:local"
    export_default_size: int = 256
    export_max_size: int = 512
    export_daily_limit: int = 5
    export_retention_hours: int = 72
    export_timeout_seconds: int = 600
    export_link_secret: str = ""
    """Key for signed download links; derived from the JWT secret when unset."""
    secret_key: str = ""
    """Encrypts tenant secrets at rest; empty falls back to the JWT secret."""
    public_api_url: str = ""
    """Where download links point; ``https://api.<base_domain>`` when unset."""
    world_thumbnails: str = "off"
    """Rotating world thumbnails (RFC 0034): ``off`` (every thumbnail route
    answers 503), ``manual`` (drawn only when the owner presses Refresh) or
    ``auto``. ``auto`` is accepted but runs as ``manual``: the scheduled sweep
    is not built until the owner decides RFC 0034's first open question."""
    thumbnail_image: str = "dsh-world-thumbnail:local"
    thumbnail_size: int = 128
    thumbnail_daily_limit: int = 3
    thumbnail_timeout_seconds: int = 120
    arbor: bool = False
    """Arbor as a second server type, and the dsh-link API its mod talks to
    (RFC 0045). Off: ``server_type`` is not accepted, no response carries the
    new fields and every ``/v1/link`` and live-status route is a plain 404."""
    arbor_game_version: str = "26.3"
    arbor_agent_url: str = ""
    arbor_agent_sha256: str = ""
    arbor_bridge_url: str = ""
    arbor_bridge_sha256: str = ""
    arbor_server_jar_url: str = ""
    arbor_server_jar_sha1: str = ""
    link_api_url: str = ""
    """Where the dsh-link mod reaches this API from inside a tenant pod
    (``DSH_API_URL`` there); the in-cluster Service URL in production."""
    arbor_catalogue_url: str = ""
    """``catalogue.json`` of the Arbor mod catalogue (raw GitHub URL); empty
    answers the catalogue route with 503."""
    arbor_catalogue_ttl_seconds: int = 600
    link_poll_seconds: int = 30
    link_chat_wait_seconds: float = 25.0
    link_status_retention_hours: int = 24
    link_event_retention_days: int = 30
    link_chat_retention_hours: int = 24
    link_cleanup_seconds: int = 3600
    """How often the retention job runs (0: only at startup)."""

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> Settings:
        env = dict(os.environ if env is None else env)
        return cls(
            db_path=env.get("DSH_DB_PATH", cls.db_path),
            jwt_secret=env.get("USERAUTH_JWT_SECRET", cls.jwt_secret),
            base_domain=env.get("DSH_BASE_DOMAIN", cls.base_domain),
            node_ip=env.get("DSH_NODE_IP", cls.node_ip),
            omcsi_dir=env.get("OMCSI_CHART_DIR", cls.omcsi_dir),
            backup_dir=env.get("DSH_BACKUP_DIR", cls.backup_dir),
            rollout_timeout=env.get("DSH_ROLLOUT_TIMEOUT", cls.rollout_timeout),
            service_account_namespace=env.get(
                "DSH_SERVICE_ACCOUNT_NAMESPACE", cls.service_account_namespace
            ),
            service_account_name=env.get("DSH_SERVICE_ACCOUNT_NAME", cls.service_account_name),
            max_servers_per_tenant=int(
                env.get("DSH_MAX_SERVERS_PER_TENANT", cls.max_servers_per_tenant)
            ),
            admin_users=frozenset(split_csv(env.get("DSH_ADMIN_USERS", DEFAULT_ADMIN_USERS))),
            default_plugins=split_csv(env.get("DSH_DEFAULT_PLUGINS", DEFAULT_PLUGINS)),
            plugin_selection=env.get("DSH_PLUGIN_SELECTION", "").lower() in ("1", "true", "yes"),
            dpc_api=env.get("DSH_DPC_API", cls.dpc_api),
            limits=Limits.from_env(env),
            world_export=env.get("DSH_WORLD_EXPORT", "").lower() in ("1", "true", "yes"),
            export_dir=env.get("DSH_EXPORT_DIR", cls.export_dir),
            export_image=env.get("DSH_EXPORT_IMAGE", cls.export_image),
            export_default_size=int(env.get("DSH_EXPORT_DEFAULT_SIZE", cls.export_default_size)),
            export_max_size=int(env.get("DSH_EXPORT_MAX_SIZE", cls.export_max_size)),
            export_daily_limit=int(env.get("DSH_EXPORT_DAILY_LIMIT", cls.export_daily_limit)),
            export_retention_hours=int(
                env.get("DSH_EXPORT_RETENTION_HOURS", cls.export_retention_hours)
            ),
            export_timeout_seconds=int(
                env.get("DSH_EXPORT_TIMEOUT_SECONDS", cls.export_timeout_seconds)
            ),
            export_link_secret=env.get("DSH_EXPORT_LINK_SECRET", cls.export_link_secret),
            secret_key=env.get("DSH_SECRET_KEY", cls.secret_key),
            public_api_url=env.get("DSH_PUBLIC_API_URL", cls.public_api_url),
            world_thumbnails=thumbnail_mode(env.get("DSH_WORLD_THUMBNAILS", cls.world_thumbnails)),
            thumbnail_image=env.get("DSH_THUMBNAIL_IMAGE", cls.thumbnail_image),
            thumbnail_size=int(env.get("DSH_THUMBNAIL_SIZE", cls.thumbnail_size)),
            thumbnail_daily_limit=int(
                env.get("DSH_THUMBNAIL_DAILY_LIMIT", cls.thumbnail_daily_limit)
            ),
            thumbnail_timeout_seconds=int(
                env.get("DSH_THUMBNAIL_TIMEOUT_SECONDS", cls.thumbnail_timeout_seconds)
            ),
            arbor=env.get("DSH_ARBOR", "").lower() in ("1", "true", "yes"),
            arbor_game_version=env.get("DSH_ARBOR_GAME_VERSION", cls.arbor_game_version),
            arbor_agent_url=env.get("DSH_ARBOR_AGENT_URL", cls.arbor_agent_url),
            arbor_agent_sha256=env.get("DSH_ARBOR_AGENT_SHA256", cls.arbor_agent_sha256),
            arbor_bridge_url=env.get("DSH_ARBOR_BRIDGE_URL", cls.arbor_bridge_url),
            arbor_bridge_sha256=env.get("DSH_ARBOR_BRIDGE_SHA256", cls.arbor_bridge_sha256),
            arbor_server_jar_url=env.get("DSH_ARBOR_SERVER_JAR_URL", cls.arbor_server_jar_url),
            arbor_server_jar_sha1=env.get("DSH_ARBOR_SERVER_JAR_SHA1", cls.arbor_server_jar_sha1),
            link_api_url=env.get("DSH_LINK_API_URL", cls.link_api_url),
            arbor_catalogue_url=env.get("DSH_ARBOR_CATALOGUE_URL", cls.arbor_catalogue_url),
            arbor_catalogue_ttl_seconds=int(
                env.get("DSH_ARBOR_CATALOGUE_TTL_SECONDS", cls.arbor_catalogue_ttl_seconds)
            ),
            link_poll_seconds=int(env.get("DSH_LINK_POLL_SECONDS", cls.link_poll_seconds)),
            link_chat_wait_seconds=float(
                env.get("DSH_LINK_CHAT_WAIT_SECONDS", cls.link_chat_wait_seconds)
            ),
            link_status_retention_hours=int(
                env.get("DSH_LINK_STATUS_RETENTION_HOURS", cls.link_status_retention_hours)
            ),
            link_event_retention_days=int(
                env.get("DSH_LINK_EVENT_RETENTION_DAYS", cls.link_event_retention_days)
            ),
            link_chat_retention_hours=int(
                env.get("DSH_LINK_CHAT_RETENTION_HOURS", cls.link_chat_retention_hours)
            ),
            link_cleanup_seconds=int(env.get("DSH_LINK_CLEANUP_SECONDS", cls.link_cleanup_seconds)),
        )

    @property
    def thumbnails_on(self) -> bool:
        return self.world_thumbnails in ("manual", "auto")

    def is_admin(self, username: str) -> bool:
        return username in self.admin_users

    def hostname(self, name: str) -> str:
        return f"{name}.play.{self.base_domain}"

    def sslip_hostname(self, name: str) -> str:
        return f"{name}.{self.node_ip.replace('.', '-')}.sslip.io"

    def api_url(self) -> str:
        return (self.public_api_url or f"https://api.{self.base_domain}").rstrip("/")
