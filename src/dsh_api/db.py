"""SQLite state: who owns which server, and what was asked for.

The cluster remains the source of truth for whether a server exists.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from dsh_api.sealed import SEALED_PREFIX, SecretBox, open_secret, seal_secret

SCHEMA = """
CREATE TABLE IF NOT EXISTS tenants (
    id TEXT PRIMARY KEY,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS servers (
    name TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES tenants(id),
    hostname TEXT NOT NULL,
    motd TEXT NOT NULL,
    operator_username TEXT,
    created_at TEXT NOT NULL,
    last_woken_at TEXT,
    status TEXT NOT NULL DEFAULT 'ready',
    server_type TEXT NOT NULL DEFAULT 'spigot',
    game_version TEXT NOT NULL DEFAULT '26.2',
    link_enabled INTEGER NOT NULL DEFAULT 0,
    shared_enabled INTEGER NOT NULL DEFAULT 0,
    arbor_mods TEXT NOT NULL DEFAULT '[]',
    link_token_hash TEXT,
    events_webhook_url TEXT
);
CREATE INDEX IF NOT EXISTS servers_tenant ON servers(tenant_id);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    server_name TEXT,
    kind TEXT NOT NULL,
    detail TEXT
);
CREATE TABLE IF NOT EXISTS feedback (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    username TEXT NOT NULL,
    message TEXT NOT NULL,
    page TEXT,
    created_at TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'new'
);
CREATE TABLE IF NOT EXISTS server_plugins (
    server TEXT NOT NULL,
    slug TEXT NOT NULL,
    tag TEXT NOT NULL,
    filename TEXT NOT NULL,
    url TEXT NOT NULL,
    requires TEXT NOT NULL DEFAULT '[]',
    added_by TEXT NOT NULL,
    added_at TEXT NOT NULL,
    PRIMARY KEY (server, slug)
);
CREATE TABLE IF NOT EXISTS world_exports (
    id TEXT PRIMARY KEY,
    server TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    status TEXT NOT NULL,
    phase TEXT,
    x1 INTEGER, z1 INTEGER, x2 INTEGER, z2 INTEGER,
    custom_area INTEGER NOT NULL DEFAULT 0,
    snapshot TEXT,
    stats TEXT,
    error TEXT,
    created_at TEXT NOT NULL,
    finished_at TEXT,
    expires_at TEXT
);
CREATE INDEX IF NOT EXISTS world_exports_server ON world_exports(server);
CREATE INDEX IF NOT EXISTS world_exports_tenant ON world_exports(tenant_id, created_at);
CREATE TABLE IF NOT EXISTS world_thumbnails (
    server TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    run_id TEXT,
    status TEXT NOT NULL,
    phase TEXT,
    error TEXT,
    requested_at TEXT NOT NULL,
    rendered_at TEXT,
    meta TEXT
);
CREATE TABLE IF NOT EXISTS server_plugin_state (
    server TEXT PRIMARY KEY,
    seeded_at TEXT NOT NULL,
    written_sha256 TEXT,
    applied_sha256 TEXT
);
CREATE TABLE IF NOT EXISTS link_hello (
    server TEXT PRIMARY KEY,
    at TEXT NOT NULL,
    data TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS link_status (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    server TEXT NOT NULL,
    at TEXT NOT NULL,
    data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS link_status_server ON link_status(server, id);
CREATE TABLE IF NOT EXISTS link_signals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    server TEXT NOT NULL,
    kind TEXT NOT NULL,
    at TEXT NOT NULL,
    received_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS link_signals_server ON link_signals(server, id);
CREATE TABLE IF NOT EXISTS link_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL,
    server TEXT NOT NULL,
    kind TEXT NOT NULL,
    at TEXT NOT NULL,
    player_uuid TEXT,
    player_name TEXT,
    detail TEXT NOT NULL DEFAULT '',
    received_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS link_events_server ON link_events(server, id);
CREATE INDEX IF NOT EXISTS link_events_player ON link_events(tenant_id, player_uuid);
CREATE TABLE IF NOT EXISTS link_shared (
    tenant_id TEXT NOT NULL,
    namespace TEXT NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    version INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, namespace, key)
);
CREATE TABLE IF NOT EXISTS link_privacy (
    tenant_id TEXT NOT NULL,
    player_uuid TEXT NOT NULL,
    opted_out_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, player_uuid)
);
CREATE TABLE IF NOT EXISTS link_chat (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL,
    server TEXT NOT NULL,
    player_uuid TEXT NOT NULL,
    player_name TEXT NOT NULL,
    text TEXT NOT NULL,
    at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS link_chat_tenant ON link_chat(tenant_id, id);
"""

# Created after the migrations: an index on a column an older database does not have yet.
POST_MIGRATION_SCHEMA = """
CREATE INDEX IF NOT EXISTS servers_link_token ON servers(link_token_hash);
"""

MIGRATIONS = {
    # (table, column): the ALTER that adds it to a database created before it existed.
    ("servers", "status"): "ALTER TABLE servers ADD COLUMN status TEXT NOT NULL DEFAULT 'ready'",
    # RFC 0045: every row that predates the server types is a Spigot server on 26.2.
    ("servers", "server_type"): (
        "ALTER TABLE servers ADD COLUMN server_type TEXT NOT NULL DEFAULT 'spigot'"
    ),
    ("servers", "game_version"): (
        "ALTER TABLE servers ADD COLUMN game_version TEXT NOT NULL DEFAULT '26.2'"
    ),
    ("servers", "link_enabled"): (
        "ALTER TABLE servers ADD COLUMN link_enabled INTEGER NOT NULL DEFAULT 0"
    ),
    ("servers", "shared_enabled"): (
        "ALTER TABLE servers ADD COLUMN shared_enabled INTEGER NOT NULL DEFAULT 0"
    ),
    (
        "servers",
        "arbor_mods",
    ): "ALTER TABLE servers ADD COLUMN arbor_mods TEXT NOT NULL DEFAULT '[]'",
    ("servers", "link_token_hash"): "ALTER TABLE servers ADD COLUMN link_token_hash TEXT",
    ("servers", "events_webhook_url"): "ALTER TABLE servers ADD COLUMN events_webhook_url TEXT",
}

SERVER_TYPES = ("spigot", "arbor")
DEFAULT_GAME_VERSIONS = {"spigot": "26.2", "arbor": "26.3"}

ROW_STATUSES = ("provisioning", "ready", "failed", "deleting")
"""What the row says about the create: in flight, done (the cluster decides the
state from here on), or failed (the row keeps the tenant's slot until DELETE);
or that a DELETE was accepted and its steps are still running."""

EXPORT_REQUESTED = "export.requested"
"""The event of an accepted export; what the daily limit counts."""

THUMBNAIL_REQUESTED = "thumbnail.requested"
"""The event of an accepted thumbnail run (RFC 0034); what its per-server
daily limit counts."""


def now_iso() -> str:
    return _iso(datetime.now(UTC))


def _iso(at: datetime) -> str:
    return at.replace(microsecond=0).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class ServerRow:
    name: str
    tenant_id: str
    hostname: str
    motd: str
    operator_username: str | None
    created_at: str
    last_woken_at: str | None
    status: str = "ready"
    server_type: str = "spigot"
    game_version: str = "26.2"
    link_enabled: bool = False
    shared_enabled: bool = False
    arbor_mods: tuple[dict, ...] = ()
    """``{id, url, sha256}`` per Arbor mod (empty for a Spigot server)."""
    link_token_hash: str | None = None
    events_webhook_url: str | None = None
    """The tenant's own Discord webhook for dsh-link events; a secret, never
    returned in full."""


def _server_row(row: sqlite3.Row, box: SecretBox | None = None) -> ServerRow:
    data = dict(row)
    data["events_webhook_url"] = open_secret(box, data["events_webhook_url"])
    data["link_enabled"] = bool(data["link_enabled"])
    data["shared_enabled"] = bool(data["shared_enabled"])
    data["arbor_mods"] = tuple(json.loads(data["arbor_mods"] or "[]"))
    return ServerRow(**data)


@dataclass(frozen=True)
class SelectedPlugin:
    """One plugin in a server's selection, pinned to the release chosen when it
    was added (a boot never changes its version)."""

    slug: str
    tag: str
    filename: str
    url: str
    requires: tuple[str, ...] = ()
    added_by: str = "tenant"
    """``tenant`` (chosen), ``dependency`` (pulled in by a ``requires``), or
    ``default`` (what every server starts with)."""
    added_at: str = ""


@dataclass(frozen=True)
class PluginState:
    server: str
    seeded_at: str
    written_sha256: str | None
    """Hash of the selection last written to the server's ConfigMap."""
    applied_sha256: str | None
    """Hash of the selection the server last reported applying at boot."""


@dataclass(frozen=True)
class ExportRow:
    """One world export (RFC 0021). ``x1..z2`` are None for a box around spawn
    until the pod has resolved it."""

    id: str
    server: str
    tenant_id: str
    status: str
    phase: str | None
    x1: int | None
    z1: int | None
    x2: int | None
    z2: int | None
    custom_area: bool
    snapshot: str | None
    stats: dict | None
    error: str | None
    created_at: str
    finished_at: str | None
    expires_at: str | None


def _export_row(row: sqlite3.Row) -> ExportRow:
    data = dict(row)
    data["custom_area"] = bool(data["custom_area"])
    data["stats"] = json.loads(data["stats"]) if data["stats"] else None
    return ExportRow(**data)


@dataclass(frozen=True)
class ThumbnailRow:
    """A server's one thumbnail (RFC 0034): the state of its latest run, and
    ``rendered_at``/``meta`` of the picture on disk, if any (a failed run
    keeps the previous picture)."""

    server: str
    tenant_id: str
    run_id: str | None
    status: str
    phase: str | None
    error: str | None
    requested_at: str
    rendered_at: str | None
    meta: dict | None


def _thumbnail_row(row: sqlite3.Row) -> ThumbnailRow:
    data = dict(row)
    data["meta"] = json.loads(data["meta"]) if data["meta"] else None
    return ThumbnailRow(**data)


@dataclass(frozen=True)
class FeedbackRow:
    id: int
    username: str
    message: str
    page: str | None
    created_at: str
    status: str


class Database:
    def __init__(self, path: str, secret_key: str = "") -> None:
        """``secret_key`` encrypts tenant secrets at rest (the events webhook);
        empty keeps them in plain text, which only tests and local runs do."""
        self.path = path
        self._box = SecretBox(secret_key) if secret_key else None
        with self._connect() as conn:
            conn.executescript(SCHEMA)
            for (table, column), alter in MIGRATIONS.items():
                present = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})")}
                if column not in present:
                    conn.execute(alter)
            conn.executescript(POST_MIGRATION_SCHEMA)
            if self._box is not None:
                self._seal_plain_webhooks(conn)

    def _seal_plain_webhooks(self, conn: sqlite3.Connection) -> None:
        """Encrypt webhooks stored before encryption existed. Idempotent: a
        sealed value is left alone."""
        rows = conn.execute(
            "SELECT name, events_webhook_url FROM servers WHERE events_webhook_url IS NOT NULL"
            " AND events_webhook_url NOT LIKE ?",
            (SEALED_PREFIX + "%",),
        ).fetchall()
        for row in rows:
            conn.execute(
                "UPDATE servers SET events_webhook_url = ? WHERE name = ?",
                (seal_secret(self._box, row["events_webhook_url"]), row["name"]),
            )

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.path, timeout=10)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    # --- tenants -----------------------------------------------------------

    def ensure_tenant(self, tenant_id: str) -> None:
        with self._connect() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO tenants (id, created_at) VALUES (?, ?)",
                (tenant_id, now_iso()),
            )

    # --- servers -----------------------------------------------------------

    def insert_server(
        self,
        name: str,
        tenant_id: str,
        hostname: str,
        motd: str,
        operator_username: str | None,
        status: str = "provisioning",
    ) -> ServerRow:
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO servers (name, tenant_id, hostname, motd, operator_username,"
                " created_at, status) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (name, tenant_id, hostname, motd, operator_username, now_iso(), status),
            )
        return self.get_server(name)  # type: ignore[return-value]

    def reserve_server(
        self,
        name: str,
        tenant_id: str,
        hostname: str,
        motd: str,
        operator_username: str | None,
        max_servers: int,
        *,
        server_type: str = "spigot",
        game_version: str | None = None,
        link_enabled: bool = False,
        shared_enabled: bool = False,
        arbor_mods: tuple[dict, ...] = (),
        link_token_hash: str | None = None,
    ) -> ServerRow | None:
        """Take the name and one of the tenant's slots with a ``provisioning`` row.

        One statement, so two creates at once cannot both pass: None (and no
        row) when the name is held, the tenant already has a create in flight,
        or the tenant has ``max_servers`` servers.
        """
        if server_type not in SERVER_TYPES:
            raise ValueError(f"unknown server type {server_type!r}")
        if game_version is None:
            game_version = DEFAULT_GAME_VERSIONS[server_type]
        with self._connect() as conn:
            cur = conn.execute(
                "INSERT OR IGNORE INTO servers (name, tenant_id, hostname, motd,"
                " operator_username, created_at, status, server_type, game_version,"
                " link_enabled, shared_enabled, arbor_mods, link_token_hash)"
                " SELECT ?, ?, ?, ?, ?, ?, 'provisioning', ?, ?, ?, ?, ?, ?"
                " WHERE NOT EXISTS (SELECT 1 FROM servers"
                "                   WHERE tenant_id = ? AND status = 'provisioning')"
                " AND (SELECT COUNT(*) FROM servers WHERE tenant_id = ?) < ?",
                (
                    name,
                    tenant_id,
                    hostname,
                    motd,
                    operator_username,
                    now_iso(),
                    server_type,
                    game_version,
                    int(link_enabled),
                    int(shared_enabled),
                    json.dumps(list(arbor_mods)),
                    link_token_hash,
                    tenant_id,
                    tenant_id,
                    max_servers,
                ),
            )
        return self.get_server(name) if cur.rowcount == 1 else None

    def get_server(self, name: str) -> ServerRow | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM servers WHERE name = ?", (name,)).fetchone()
        return _server_row(row, self._box) if row else None

    def list_servers(self, tenant_id: str) -> list[ServerRow]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM servers WHERE tenant_id = ? ORDER BY created_at, name",
                (tenant_id,),
            ).fetchall()
        return [_server_row(r, self._box) for r in rows]

    def count_servers(self, tenant_id: str) -> int:
        with self._connect() as conn:
            (n,) = conn.execute(
                "SELECT COUNT(*) FROM servers WHERE tenant_id = ?", (tenant_id,)
            ).fetchone()
        return int(n)

    def provisioning_server(self, tenant_id: str) -> ServerRow | None:
        """The tenant's server whose create is still in flight, if any."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM servers WHERE tenant_id = ? AND status = 'provisioning'"
                " ORDER BY created_at, name LIMIT 1",
                (tenant_id,),
            ).fetchone()
        return _server_row(row, self._box) if row else None

    def list_with_status(self, status: str) -> list[ServerRow]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM servers WHERE status = ? ORDER BY created_at, name", (status,)
            ).fetchall()
        return [_server_row(r, self._box) for r in rows]

    def set_status(self, name: str, status: str) -> None:
        if status not in ROW_STATUSES:
            raise ValueError(f"unknown server status {status!r}")
        with self._connect() as conn:
            conn.execute("UPDATE servers SET status = ? WHERE name = ?", (status, name))

    def begin_delete(self, name: str, current: str) -> bool:
        """Move the row from ``current`` to ``deleting``; False when another
        request got there first (or the row changed under it)."""
        with self._connect() as conn:
            cur = conn.execute(
                "UPDATE servers SET status = 'deleting' WHERE name = ? AND status = ?",
                (name, current),
            )
        return cur.rowcount == 1

    def mark_woken(self, name: str) -> None:
        with self._connect() as conn:
            conn.execute("UPDATE servers SET last_woken_at = ? WHERE name = ?", (now_iso(), name))

    def delete_server(self, name: str) -> None:
        # Names are reused once a server is gone, so its plugin selection goes with it.
        with self._connect() as conn:
            owner = conn.execute("SELECT tenant_id FROM servers WHERE name = ?", (name,)).fetchone()
            conn.execute("DELETE FROM servers WHERE name = ?", (name,))
            conn.execute("DELETE FROM server_plugins WHERE server = ?", (name,))
            conn.execute("DELETE FROM server_plugin_state WHERE server = ?", (name,))
            conn.execute("DELETE FROM world_thumbnails WHERE server = ?", (name,))
            for table in ("link_hello", "link_status", "link_signals", "link_events"):
                conn.execute(f"DELETE FROM {table} WHERE server = ?", (name,))
            conn.execute("DELETE FROM link_chat WHERE server = ?", (name,))
            if owner is not None:
                # Shared data belongs to the tenant's linked servers: it goes with the last.
                (left,) = conn.execute(
                    "SELECT COUNT(*) FROM servers WHERE tenant_id = ? AND server_type = 'arbor'",
                    (owner["tenant_id"],),
                ).fetchone()
                if left == 0:
                    conn.execute(
                        "DELETE FROM link_shared WHERE tenant_id = ?", (owner["tenant_id"],)
                    )
                    conn.execute("DELETE FROM link_chat WHERE tenant_id = ?", (owner["tenant_id"],))
                    conn.execute(
                        "DELETE FROM link_privacy WHERE tenant_id = ?", (owner["tenant_id"],)
                    )

    # --- plugin selection ----------------------------------------------------

    def plugin_state(self, server: str) -> PluginState | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM server_plugin_state WHERE server = ?", (server,)
            ).fetchone()
        return PluginState(**row) if row else None

    def seed_plugins(self, server: str, rows: list[SelectedPlugin]) -> bool:
        """Give a server its first selection; False (and no change) when it has
        had one before, even if the tenant has since removed everything."""
        with self._connect() as conn:
            cur = conn.execute(
                "INSERT OR IGNORE INTO server_plugin_state (server, seeded_at) VALUES (?, ?)",
                (server, now_iso()),
            )
            if cur.rowcount != 1:
                return False
            for row in rows:
                self._insert_plugin(conn, server, row)
        return True

    def selected_plugins(self, server: str) -> list[SelectedPlugin]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT slug, tag, filename, url, requires, added_by, added_at"
                " FROM server_plugins WHERE server = ? ORDER BY added_at, slug",
                (server,),
            ).fetchall()
        return [
            SelectedPlugin(**{**dict(r), "requires": tuple(json.loads(r["requires"]))})
            for r in rows
        ]

    def add_plugins(self, server: str, rows: list[SelectedPlugin]) -> None:
        with self._connect() as conn:
            for row in rows:
                self._insert_plugin(conn, server, row)

    def remove_plugin(self, server: str, slug: str) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM server_plugins WHERE server = ? AND slug = ?", (server, slug))

    def set_plugin_hashes(
        self, server: str, *, written: str | None = None, applied: str | None = None
    ) -> None:
        with self._connect() as conn:
            if written is not None:
                conn.execute(
                    "UPDATE server_plugin_state SET written_sha256 = ? WHERE server = ?",
                    (written, server),
                )
            if applied is not None:
                conn.execute(
                    "UPDATE server_plugin_state SET applied_sha256 = ? WHERE server = ?",
                    (applied, server),
                )

    @staticmethod
    def _insert_plugin(conn: sqlite3.Connection, server: str, row: SelectedPlugin) -> None:
        conn.execute(
            "INSERT OR IGNORE INTO server_plugins"
            " (server, slug, tag, filename, url, requires, added_by, added_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                server,
                row.slug,
                row.tag,
                row.filename,
                row.url,
                json.dumps(list(row.requires)),
                row.added_by,
                row.added_at or now_iso(),
            ),
        )

    # --- events ------------------------------------------------------------

    def record(self, tenant_id: str, server_name: str | None, kind: str, detail: str = "") -> None:
        with self._connect() as conn:
            self._insert_event(conn, tenant_id, server_name, kind, detail)

    @staticmethod
    def _insert_event(
        conn: sqlite3.Connection, tenant_id: str, server_name: str | None, kind: str, detail: str
    ) -> None:
        conn.execute(
            "INSERT INTO events (at, tenant_id, server_name, kind, detail) VALUES (?, ?, ?, ?, ?)",
            (now_iso(), tenant_id, server_name, kind, detail),
        )

    def events(self, server_name: str) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT at, kind, detail FROM events WHERE server_name = ? ORDER BY id",
                (server_name,),
            ).fetchall()
        return [dict(r) for r in rows]

    # --- feedback ----------------------------------------------------------

    def reserve_feedback(
        self, username: str, message: str, page: str | None, limit: int, window: timedelta
    ) -> FeedbackRow | None:
        """Store a message unless ``username`` has left ``limit`` within ``window``.

        One statement, so concurrent submissions cannot all pass: None (and no
        row) when the limit is reached.
        """
        since = _iso(datetime.now(UTC) - window)
        with self._connect() as conn:
            cur = conn.execute(
                "INSERT INTO feedback (username, message, page, created_at)"
                " SELECT ?, ?, ?, ?"
                " WHERE (SELECT COUNT(*) FROM feedback"
                "        WHERE username = ? AND created_at >= ?) < ?",
                (username, message, page, now_iso(), username, since, limit),
            )
            feedback_id = cur.lastrowid if cur.rowcount == 1 else None
        return self.get_feedback(feedback_id) if feedback_id is not None else None

    def get_feedback(self, feedback_id: int) -> FeedbackRow | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM feedback WHERE id = ?", (feedback_id,)).fetchone()
        return FeedbackRow(**row) if row else None

    def list_feedback(self, status: str | None = None) -> list[FeedbackRow]:
        """Newest first; ``status`` narrows to one status, None returns everything."""
        with self._connect() as conn:
            if status is None:
                rows = conn.execute("SELECT * FROM feedback ORDER BY id DESC").fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM feedback WHERE status = ? ORDER BY id DESC", (status,)
                ).fetchall()
        return [FeedbackRow(**r) for r in rows]

    def count_feedback_since(self, username: str, window: timedelta) -> int:
        since = _iso(datetime.now(UTC) - window)
        with self._connect() as conn:
            (n,) = conn.execute(
                "SELECT COUNT(*) FROM feedback WHERE username = ? AND created_at >= ?",
                (username, since),
            ).fetchone()
        return int(n)

    def set_feedback_status(self, feedback_id: int, status: str) -> FeedbackRow | None:
        with self._connect() as conn:
            conn.execute("UPDATE feedback SET status = ? WHERE id = ?", (status, feedback_id))
        return self.get_feedback(feedback_id)

    # --- world exports (RFC 0021) ----------------------------------------------

    def insert_export(
        self, export_id: str, server: str, tenant_id: str, area: tuple[int, int, int, int] | None
    ) -> ExportRow:
        x1, z1, x2, z2 = area if area else (None, None, None, None)
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO world_exports (id, server, tenant_id, status, x1, z1, x2, z2,"
                " custom_area, created_at) VALUES (?, ?, ?, 'queued', ?, ?, ?, ?, ?, ?)",
                (export_id, server, tenant_id, x1, z1, x2, z2, int(area is not None), now_iso()),
            )
        row = self.get_export(export_id)
        assert row is not None
        return row

    def reserve_export(
        self,
        export_id: str,
        server: str,
        tenant_id: str,
        area: tuple[int, int, int, int] | None,
        daily_limit: int,
        window: timedelta,
    ) -> ExportRow | None:
        """Record a ``queued`` export and the event that counts it, together.

        One transaction, so two starts at once cannot both pass: None (and
        nothing written) when an export of the server is queued or running, or
        the tenant has started ``daily_limit`` exports within ``window``.
        """
        x1, z1, x2, z2 = area if area else (None, None, None, None)
        since = _iso(datetime.now(UTC) - window)
        with self._connect() as conn:
            cur = conn.execute(
                "INSERT INTO world_exports (id, server, tenant_id, status, x1, z1, x2, z2,"
                " custom_area, created_at)"
                " SELECT ?, ?, ?, 'queued', ?, ?, ?, ?, ?, ?"
                " WHERE NOT EXISTS (SELECT 1 FROM world_exports WHERE server = ?"
                "                   AND tenant_id = ? AND status IN ('queued', 'running'))"
                " AND (SELECT COUNT(*) FROM events WHERE tenant_id = ?"
                "      AND kind = ? AND at > ?) < ?",
                (
                    export_id,
                    server,
                    tenant_id,
                    x1,
                    z1,
                    x2,
                    z2,
                    int(area is not None),
                    now_iso(),
                    server,
                    tenant_id,
                    tenant_id,
                    EXPORT_REQUESTED,
                    since,
                    daily_limit,
                ),
            )
            if cur.rowcount != 1:
                return None
            self._insert_event(conn, tenant_id, server, EXPORT_REQUESTED, export_id)
        return self.get_export(export_id)

    def get_export(self, export_id: str) -> ExportRow | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM world_exports WHERE id = ?", (export_id,)).fetchone()
        return _export_row(row) if row else None

    def list_exports(self, server: str, tenant_id: str) -> list[ExportRow]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM world_exports WHERE server = ? AND tenant_id = ?"
                " ORDER BY created_at DESC, rowid DESC",
                (server, tenant_id),
            ).fetchall()
        return [_export_row(r) for r in rows]

    def exports_with_status(self, *statuses: str) -> list[ExportRow]:
        marks = ",".join("?" * len(statuses))
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM world_exports WHERE status IN ({marks})", statuses
            ).fetchall()
        return [_export_row(r) for r in rows]

    def all_exports(self) -> list[ExportRow]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM world_exports").fetchall()
        return [_export_row(r) for r in rows]

    def count_exports_since(self, tenant_id: str, window: timedelta) -> tuple[int, str | None]:
        """How many exports the tenant started within ``window``, and the oldest
        of those start times (when the next one frees up).

        Read from the events, which outlive the export: deleting an export, or
        its server, does not hand back what it used."""
        since = _iso(datetime.now(UTC) - window)
        with self._connect() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS n, MIN(at) AS oldest FROM events"
                " WHERE tenant_id = ? AND kind = ? AND at > ?",
                (tenant_id, EXPORT_REQUESTED, since),
            ).fetchone()
        return int(row["n"]), row["oldest"]

    def update_export(self, export_id: str, **fields: object) -> None:
        allowed = {
            "status", "phase", "x1", "z1", "x2", "z2", "snapshot", "stats", "error",
            "finished_at", "expires_at",
        }  # fmt: skip
        if not fields or not set(fields) <= allowed:
            raise ValueError(f"cannot update {sorted(set(fields) - allowed)}")
        values = [json.dumps(v) if k == "stats" and v is not None else v for k, v in fields.items()]
        assignments = ", ".join(f"{k} = ?" for k in fields)
        with self._connect() as conn:
            conn.execute(
                f"UPDATE world_exports SET {assignments} WHERE id = ?", (*values, export_id)
            )

    def delete_export(self, export_id: str) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM world_exports WHERE id = ?", (export_id,))

    def delete_exports_of(self, server: str) -> list[str]:
        with self._connect() as conn:
            ids = [
                r["id"]
                for r in conn.execute("SELECT id FROM world_exports WHERE server = ?", (server,))
            ]
            conn.execute("DELETE FROM world_exports WHERE server = ?", (server,))
        return ids

    # --- world thumbnails (RFC 0034) ------------------------------------------

    def get_thumbnail(self, server: str) -> ThumbnailRow | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM world_thumbnails WHERE server = ?", (server,)
            ).fetchone()
        return _thumbnail_row(row) if row else None

    def reserve_thumbnail(
        self, server: str, tenant_id: str, run_id: str, daily_limit: int, window: timedelta
    ) -> ThumbnailRow | None:
        """Mark the server's thumbnail ``queued`` for ``run_id`` and record the
        event that counts it, together. None (nothing written) when a run is
        already queued or running, or the server has had ``daily_limit`` runs
        within ``window``. The picture on disk, if any, is kept."""
        since = _iso(datetime.now(UTC) - window)
        at = now_iso()
        with self._connect() as conn:
            cur = conn.execute(
                "INSERT INTO world_thumbnails (server, tenant_id, run_id, status, requested_at)"
                " SELECT ?, ?, ?, 'queued', ?"
                " WHERE (SELECT COUNT(*) FROM events WHERE tenant_id = ? AND server_name = ?"
                "        AND kind = ? AND at > ?) < ?"
                " ON CONFLICT(server) DO UPDATE SET tenant_id = excluded.tenant_id,"
                "  run_id = excluded.run_id, status = 'queued', phase = NULL, error = NULL,"
                "  requested_at = excluded.requested_at"
                " WHERE world_thumbnails.status NOT IN ('queued', 'running')",
                (
                    server,
                    tenant_id,
                    run_id,
                    at,
                    tenant_id,
                    server,
                    THUMBNAIL_REQUESTED,
                    since,
                    daily_limit,
                ),
            )
            if cur.rowcount != 1:
                return None
            self._insert_event(conn, tenant_id, server, THUMBNAIL_REQUESTED, run_id)
        return self.get_thumbnail(server)

    def count_thumbnails_since(
        self, tenant_id: str, server: str, window: timedelta
    ) -> tuple[int, str | None]:
        """Runs of this server's thumbnail within ``window``, and the oldest start."""
        since = _iso(datetime.now(UTC) - window)
        with self._connect() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS n, MIN(at) AS oldest FROM events"
                " WHERE tenant_id = ? AND server_name = ? AND kind = ? AND at > ?",
                (tenant_id, server, THUMBNAIL_REQUESTED, since),
            ).fetchone()
        return int(row["n"]), row["oldest"]

    def update_thumbnail(self, server: str, run_id: str, **fields: object) -> bool:
        """Update the row only while it still belongs to ``run_id``."""
        allowed = {"status", "phase", "error", "rendered_at", "meta"}
        if not fields or not set(fields) <= allowed:
            raise ValueError(f"cannot update {sorted(set(fields) - allowed)}")
        values = [json.dumps(v) if k == "meta" and v is not None else v for k, v in fields.items()]
        assignments = ", ".join(f"{k} = ?" for k in fields)
        with self._connect() as conn:
            cur = conn.execute(
                f"UPDATE world_thumbnails SET {assignments} WHERE server = ? AND run_id = ?",
                (*values, server, run_id),
            )
        return cur.rowcount == 1

    def thumbnails_with_status(self, *statuses: str) -> list[ThumbnailRow]:
        marks = ",".join("?" * len(statuses))
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM world_thumbnails WHERE status IN ({marks})", statuses
            ).fetchall()
        return [_thumbnail_row(r) for r in rows]

    def all_thumbnails(self) -> list[ThumbnailRow]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM world_thumbnails").fetchall()
        return [_thumbnail_row(r) for r in rows]

    def delete_thumbnail(self, server: str) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM world_thumbnails WHERE server = ?", (server,))

    # --- dsh-link (RFC 0045) ------------------------------------------------------

    def server_by_link_token_hash(self, token_hash: str) -> ServerRow | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM servers WHERE link_token_hash = ? AND server_type = 'arbor'",
                (token_hash,),
            ).fetchone()
        return _server_row(row, self._box) if row else None

    def set_link_token_hash(self, name: str, token_hash: str) -> None:
        with self._connect() as conn:
            conn.execute(
                "UPDATE servers SET link_token_hash = ? WHERE name = ?", (token_hash, name)
            )

    def set_link_toggles(
        self, name: str, link_enabled: bool | None = None, shared_enabled: bool | None = None
    ) -> None:
        with self._connect() as conn:
            if link_enabled is not None:
                conn.execute(
                    "UPDATE servers SET link_enabled = ? WHERE name = ?",
                    (int(link_enabled), name),
                )
            if shared_enabled is not None:
                conn.execute(
                    "UPDATE servers SET shared_enabled = ? WHERE name = ?",
                    (int(shared_enabled), name),
                )

    def set_events_webhook(self, name: str, url: str | None) -> None:
        with self._connect() as conn:
            conn.execute(
                "UPDATE servers SET events_webhook_url = ? WHERE name = ?",
                (seal_secret(self._box, url), name),
            )

    def set_arbor_mods(self, name: str, mods: tuple[dict, ...]) -> None:
        with self._connect() as conn:
            conn.execute(
                "UPDATE servers SET arbor_mods = ? WHERE name = ?", (json.dumps(list(mods)), name)
            )

    def is_opted_out(self, tenant_id: str, player_uuid: str) -> bool:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM link_privacy WHERE tenant_id = ? AND player_uuid = ?",
                (tenant_id, player_uuid),
            ).fetchone()
        return row is not None

    def set_opt_out(self, tenant_id: str, player_uuid: str, opt_out: bool) -> None:
        """Opting out also deletes the player's events and chat lines (the
        shared records stay under the tenant's own control); opting back in
        only lifts the flag."""
        with self._connect() as conn:
            if not opt_out:
                conn.execute(
                    "DELETE FROM link_privacy WHERE tenant_id = ? AND player_uuid = ?",
                    (tenant_id, player_uuid),
                )
                return
            conn.execute(
                "INSERT OR IGNORE INTO link_privacy (tenant_id, player_uuid, opted_out_at)"
                " VALUES (?, ?, ?)",
                (tenant_id, player_uuid, now_iso()),
            )
            conn.execute(
                "DELETE FROM link_events WHERE tenant_id = ? AND player_uuid = ?",
                (tenant_id, player_uuid),
            )
            conn.execute(
                "DELETE FROM link_chat WHERE tenant_id = ? AND player_uuid = ?",
                (tenant_id, player_uuid),
            )

    def put_link_hello(self, server: str, data: dict) -> None:
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO link_hello (server, at, data) VALUES (?, ?, ?)"
                " ON CONFLICT(server) DO UPDATE SET at = excluded.at, data = excluded.data",
                (server, now_iso(), json.dumps(data)),
            )

    def get_link_hello(self, server: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute("SELECT at, data FROM link_hello WHERE server = ?", (server,))
            row = row.fetchone()
        return {"at": row["at"], **json.loads(row["data"])} if row else None

    def add_link_status(self, server: str, data: dict) -> None:
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO link_status (server, at, data) VALUES (?, ?, ?)",
                (server, now_iso(), json.dumps(data)),
            )

    def latest_link_status(self, server: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT at, data FROM link_status WHERE server = ? ORDER BY id DESC LIMIT 1",
                (server,),
            ).fetchone()
        return {"at": row["at"], **json.loads(row["data"])} if row else None

    def link_status_history(self, server: str, limit: int = 100) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT at, data FROM link_status WHERE server = ? ORDER BY id DESC LIMIT ?",
                (server, limit),
            ).fetchall()
        return [{"at": r["at"], **json.loads(r["data"])} for r in rows]

    def add_link_signal(self, server: str, kind: str, at: str) -> None:
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO link_signals (server, kind, at, received_at) VALUES (?, ?, ?, ?)",
                (server, kind, at, now_iso()),
            )

    def recent_link_signals(self, server: str, limit: int = 10) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT kind, at, received_at FROM link_signals WHERE server = ?"
                " ORDER BY id DESC LIMIT ?",
                (server, limit),
            ).fetchall()
        return [dict(r) for r in rows]

    def add_link_events(self, tenant_id: str, server: str, events: list[dict]) -> None:
        received = now_iso()
        with self._connect() as conn:
            conn.executemany(
                "INSERT INTO link_events (tenant_id, server, kind, at, player_uuid,"
                " player_name, detail, received_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        tenant_id,
                        server,
                        e["kind"],
                        e["at"],
                        e["player"]["uuid"],
                        e["player"]["name"],
                        e["detail"],
                        received,
                    )
                    for e in events
                ],
            )

    def recent_link_events(self, server: str, limit: int = 20) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT kind, at, player_uuid, player_name, detail FROM link_events"
                " WHERE server = ? ORDER BY id DESC LIMIT ?",
                (server, limit),
            ).fetchall()
        return [
            {
                "kind": r["kind"],
                "at": r["at"],
                "player": {"uuid": r["player_uuid"], "name": r["player_name"]},
                "detail": r["detail"],
            }
            for r in rows
        ]

    # shared data: one tenant's records, each a JSON object with a version

    def get_shared(self, tenant_id: str, namespace: str, key: str) -> dict | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT value, version, updated_at FROM link_shared"
                " WHERE tenant_id = ? AND namespace = ? AND key = ?",
                (tenant_id, namespace, key),
            ).fetchone()
        return _shared(row) if row else None

    def put_shared(
        self,
        tenant_id: str,
        namespace: str,
        key: str,
        value: str,
        *,
        check_version: bool,
        if_version: int | None,
    ) -> dict | None:
        """Write one record; None when ``check_version`` and the stored version is
        not ``if_version`` (None meaning the record must not exist yet).

        Each case is one statement, so two writers cannot both pass the check.
        """
        at = now_iso()
        with self._connect() as conn:
            if not check_version:
                conn.execute(
                    "INSERT INTO link_shared (tenant_id, namespace, key, value, version,"
                    " updated_at) VALUES (?, ?, ?, ?, 1, ?)"
                    " ON CONFLICT(tenant_id, namespace, key) DO UPDATE SET"
                    " value = excluded.value, version = link_shared.version + 1,"
                    " updated_at = excluded.updated_at",
                    (tenant_id, namespace, key, value, at),
                )
            elif if_version is None:
                cur = conn.execute(
                    "INSERT OR IGNORE INTO link_shared (tenant_id, namespace, key, value,"
                    " version, updated_at) VALUES (?, ?, ?, ?, 1, ?)",
                    (tenant_id, namespace, key, value, at),
                )
                if cur.rowcount != 1:
                    return None
            else:
                cur = conn.execute(
                    "UPDATE link_shared SET value = ?, version = version + 1, updated_at = ?"
                    " WHERE tenant_id = ? AND namespace = ? AND key = ? AND version = ?",
                    (value, at, tenant_id, namespace, key, if_version),
                )
                if cur.rowcount != 1:
                    return None
        return self.get_shared(tenant_id, namespace, key)

    def delete_shared(self, tenant_id: str, namespace: str, key: str) -> bool:
        with self._connect() as conn:
            cur = conn.execute(
                "DELETE FROM link_shared WHERE tenant_id = ? AND namespace = ? AND key = ?",
                (tenant_id, namespace, key),
            )
        return cur.rowcount == 1

    def list_shared(self, tenant_id: str, namespace: str, prefix: str, limit: int) -> list[dict]:
        # Escaped, so a ``%`` or ``_`` in the prefix matches itself.
        escaped = prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT key, version, updated_at FROM link_shared"
                " WHERE tenant_id = ? AND namespace = ? AND key LIKE ? ESCAPE '\\'"
                " ORDER BY key LIMIT ?",
                (tenant_id, namespace, escaped + "%", limit),
            ).fetchall()
        return [dict(r) for r in rows]

    # chat: lines in transit between a tenant's servers

    def add_link_chat(self, tenant_id: str, server: str, uuid: str, name: str, text: str) -> int:
        with self._connect() as conn:
            cur = conn.execute(
                "INSERT INTO link_chat (tenant_id, server, player_uuid, player_name, text, at)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (tenant_id, server, uuid, name, text, now_iso()),
            )
        return int(cur.lastrowid or 0)

    def link_chat_after(self, tenant_id: str, after: int, limit: int = 100) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT id, server, player_uuid, player_name, text, at FROM link_chat"
                " WHERE tenant_id = ? AND id > ? ORDER BY id LIMIT ?",
                (tenant_id, after, limit),
            ).fetchall()
        return [
            {
                "cursor": str(r["id"]),
                "server": r["server"],
                "player": {"uuid": r["player_uuid"], "name": r["player_name"]},
                "text": r["text"],
                "at": r["at"],
            }
            for r in rows
        ]

    def link_chat_cursor(self, tenant_id: str) -> int:
        """The newest chat id the tenant's servers have seen, kept past pruning."""
        with self._connect() as conn:
            (n,) = conn.execute(
                "SELECT COALESCE(MAX(id), 0) FROM link_chat WHERE tenant_id = ?", (tenant_id,)
            ).fetchone()
            if n == 0:
                # Pruned empty: sqlite_sequence still knows the last id handed out.
                row = conn.execute(
                    "SELECT seq FROM sqlite_sequence WHERE name = 'link_chat'"
                ).fetchone()
                n = row["seq"] if row else 0
        return int(n)

    def delete_player_data(self, tenant_id: str, uuid: str) -> dict[str, int]:
        """Everything the link holds about one player for one tenant: shared
        records keyed by the UUID (or ``<uuid>:<anything>``) or naming it as
        ``by_uuid`` in their JSON value (a warp the player set), chat lines, events."""
        uuid = uuid.lower()
        with self._connect() as conn:
            shared = conn.execute(
                "DELETE FROM link_shared WHERE tenant_id = ?"
                " AND (lower(key) = ? OR substr(lower(key), 1, ?) = ?"
                " OR lower(CASE WHEN json_valid(value)"
                " THEN json_extract(value, '$.by_uuid') END) = ?)",
                (tenant_id, uuid, len(uuid) + 1, uuid + ":", uuid),
            ).rowcount
            chat = conn.execute(
                "DELETE FROM link_chat WHERE tenant_id = ? AND player_uuid = ?",
                (tenant_id, uuid),
            ).rowcount
            events = conn.execute(
                "DELETE FROM link_events WHERE tenant_id = ? AND player_uuid = ?",
                (tenant_id, uuid),
            ).rowcount
        return {"shared": shared, "chat": chat, "events": events}

    def prune_link(
        self, status_before: str, events_before: str, chat_before: str
    ) -> dict[str, int]:
        """Drop link history older than the given ISO timestamps (retention)."""
        with self._connect() as conn:
            status = conn.execute("DELETE FROM link_status WHERE at < ?", (status_before,))
            signals = conn.execute(
                "DELETE FROM link_signals WHERE received_at < ?", (status_before,)
            )
            events = conn.execute("DELETE FROM link_events WHERE received_at < ?", (events_before,))
            chat = conn.execute("DELETE FROM link_chat WHERE at < ?", (chat_before,))
        return {
            "status": status.rowcount,
            "signals": signals.rowcount,
            "events": events.rowcount,
            "chat": chat.rowcount,
        }


def _shared(row: sqlite3.Row) -> dict:
    return {
        "value": json.loads(row["value"]),
        "version": row["version"],
        "updated_at": row["updated_at"],
    }
