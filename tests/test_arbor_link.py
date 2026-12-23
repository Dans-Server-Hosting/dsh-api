"""Arbor servers and the dsh-link API (RFC 0045), behind ``DSH_ARBOR``."""

import json
import logging
import sqlite3
import threading
import time
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from dsh_api.arbor import (
    ArborCatalogue,
    InvalidMods,
    clean_catalogue,
    generate_link_token,
    hash_link_token,
    validate_mods,
)
from dsh_api.auth import FakeValidator
from dsh_api.cluster import (
    ReleaseSpec,
    arbor_helm_args,
    helm_install_argv,
    link_token_secret_manifest,
)
from dsh_api.config import Settings
from dsh_api.db import Database
from dsh_api.link import DiscordSink, RateLimiter
from dsh_api.main import create_app
from dsh_api.service import ServerView

ALICE = {"Authorization": "Bearer alice-token"}
BOB = {"Authorization": "Bearer bob-token"}
PLAYER = {"uuid": "8667ba71-b85a-4004-af54-457a9734eed7", "name": "Steve"}
OTHER = {"uuid": "11111111-2222-3333-4444-555555555555", "name": "Alex"}
SHA = "ab" * 32
MOD = {"id": "homes", "url": "https://example.com/homes-0.1.0.jar", "sha256": SHA}

OLD_SCHEMA = """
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
    status TEXT NOT NULL DEFAULT 'ready'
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
"""  # the schema on main before RFC 0045


class Sink:
    """An event sink that remembers what it was given."""

    def __init__(self, fail: bool = False) -> None:
        self.got: list[tuple[str, list[dict]]] = []
        self.fail = fail

    def emit(self, server, events) -> None:
        if self.fail:
            raise RuntimeError("the feed is down")
        self.got.append((server.name, events))


class Ticker:
    """A controllable monotonic clock for the rate limiter."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class Wall:
    """A controllable wall clock for freshness and retention."""

    def __init__(self) -> None:
        self.now = datetime.now(UTC)

    def __call__(self) -> datetime:
        return self.now


@pytest.fixture
def arbor_settings(settings) -> Settings:
    return replace(
        settings,
        arbor=True,
        arbor_agent_url="https://example.com/arbor-agent.jar",
        arbor_agent_sha256="a1" * 32,
        arbor_bridge_url="https://example.com/arbor-bridge.jar",
        arbor_bridge_sha256="b2" * 32,
        arbor_server_jar_url="https://example.com/server.jar",
        arbor_server_jar_sha1="c3" * 20,
        max_servers_per_tenant=2,
        link_cleanup_seconds=0,
        link_chat_wait_seconds=0.4,
    )


@pytest.fixture
def sink() -> Sink:
    return Sink()


@pytest.fixture
def ticker() -> Ticker:
    return Ticker()


@pytest.fixture
def wall() -> Wall:
    return Wall()


@pytest.fixture
def make_client(db, cluster, resolver, jobs, catalog, sink, ticker, wall):
    def make(settings: Settings, catalogue: object = "test") -> TestClient:
        # "test": the module's CATALOGUE; None: the app builds its own from settings.
        app = create_app(
            settings,
            db=db,
            cluster=cluster,
            validator=FakeValidator({"alice-token": "alice", "bob-token": "bob"}),
            uuids=resolver,
            jobs=jobs,
            catalog=catalog,
            link_sink=sink,
            link_rate_clock=ticker,
            link_now=wall,
            arbor_catalogue=ArborCatalogue(
                "https://example.com/catalogue.json", fetch=lambda url: CATALOGUE
            )
            if catalogue == "test"
            else catalogue,
        )
        return TestClient(app)

    return make


@pytest.fixture
def client(make_client, arbor_settings) -> TestClient:
    return make_client(arbor_settings)


def create(client, jobs, name="alpha", headers=ALICE, run=True, **body) -> dict:
    resp = client.post("/api/v1/servers", json={"name": name, **body}, headers=headers)
    assert resp.status_code == 202, resp.text
    if run:
        jobs.run()
    return resp.json()


@pytest.fixture
def alpha(client, jobs) -> dict:
    """alice's Arbor server, provisioned, link and shared data switched on."""
    made = create(client, jobs, server_type="arbor", link_enabled=True, shared_enabled=True)
    return made


def auth(server: dict) -> dict:
    return {"Authorization": f"Bearer {server['link_token']}"}


def post(client, path, server, **body):
    return client.post(f"/v1/link/{path}", json={"v": 1, **body}, headers=auth(server))


WEBHOOK = "https://discord.com/api/webhooks/123456789012345678/abcDEF_ghi-JKL0123456789xyz"


# --- the flag is off: nothing changes ----


def test_the_flag_defaults_off_and_reads_the_environment():
    assert Settings().arbor is False
    assert Settings.from_env({"DSH_ARBOR": "true"}).arbor is True
    s = Settings.from_env({"DSH_ARBOR_AGENT_URL": "https://x/a.jar", "DSH_ARBOR_AGENT_SHA256": SHA})
    assert (s.arbor_agent_url, s.arbor_agent_sha256) == ("https://x/a.jar", SHA)


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("post", "/v1/link/hello"),
        ("post", "/v1/link/status"),
        ("post", "/v1/link/signal"),
        ("post", "/v1/link/events"),
        ("get", "/v1/link/shared/homes/k"),
        ("put", "/v1/link/shared/homes/k"),
        ("get", "/v1/link/chat"),
        ("post", "/v1/link/chat"),
        ("delete", f"/v1/link/players/{PLAYER['uuid']}"),
        ("put", f"/v1/link/players/{PLAYER['uuid']}/privacy"),
        ("get", f"/v1/link/players/{PLAYER['uuid']}/privacy"),
        ("get", "/v1/arbor/catalogue"),
        ("get", "/api/v1/servers/alpha/live"),
        ("put", "/api/v1/servers/alpha/link"),
        ("post", "/api/v1/servers/alpha/link/token"),
        ("get", "/api/v1/servers/alpha/mods"),
        ("put", "/api/v1/servers/alpha/mods/homes"),
    ],
)
def test_every_new_route_is_a_404_while_the_flag_is_off(make_client, settings, method, path):
    c = make_client(settings)
    resp = getattr(c, method)(path, headers=ALICE)
    assert resp.status_code in (404, 405) and resp.json() == {"detail": "Not Found"}


def test_with_the_flag_off_server_json_is_what_it_was(make_client, settings, jobs):
    c = make_client(settings)
    made = create(c, jobs)
    expected = set(asdict(ServerView(*[None] * 10))) | {"admin_username", "admin_password"}
    assert set(made) == expected
    assert set(c.get("/api/v1/servers/alpha", headers=ALICE).json()) == set(
        asdict(ServerView(*[None] * 10))
    )
    assert set(c.get("/api/v1/servers", headers=ALICE).json()[0]) == set(
        asdict(ServerView(*[None] * 10))
    )


def test_with_the_flag_off_an_arbor_server_is_refused_not_made_a_spigot_one(
    make_client, settings, cluster
):
    c = make_client(settings)
    resp = c.post("/api/v1/servers", json={"name": "alpha", "server_type": "arbor"}, headers=ALICE)
    assert resp.status_code == 422 and cluster.releases == {}
    ok = c.post("/api/v1/servers", json={"name": "alpha", "server_type": "spigot"}, headers=ALICE)
    assert ok.status_code == 202 and "server_type" not in ok.json()


# --- server model ----


def test_creating_an_arbor_server_hands_omcsi_the_arbor_values(client, jobs, cluster, db):
    made = create(client, jobs, server_type="arbor", arbor_mods=[{**MOD, "sha256": SHA.upper()}])
    assert (made["server_type"], made["game_version"]) == ("arbor", "26.3")
    assert made["link_enabled"] is False and made["shared_enabled"] is False
    assert made["arbor_mods"] == [MOD]
    spec = cluster.releases["alpha"]
    assert spec.server_type == "arbor" and spec.game_version == "26.3"
    assert spec.arbor_agent_url == "https://example.com/arbor-agent.jar"
    assert spec.arbor_agent_sha256 == "a1" * 32
    assert spec.arbor_mods == (MOD,)
    assert spec.default_plugins == ()  # no Spigot plugins on an Arbor server
    assert "write_plugin_selection" not in [op[0] for op in cluster.ops]


def test_an_arbor_servers_token_is_shown_once_and_only_its_hash_is_kept(client, jobs, cluster, db):
    made = create(client, jobs, server_type="arbor")
    token = made["link_token"]
    assert token.startswith("dshl_") and len(token) > 40
    row = db.get_server("alpha")
    assert row.link_token_hash == hash_link_token(token) != token
    assert token not in json.dumps(client.get("/api/v1/servers/alpha", headers=ALICE).json())
    assert "link_token" not in client.get("/api/v1/servers", headers=ALICE).json()[0]
    # The Secret that carries it into the pod is written before the release is installed.
    assert cluster.link_tokens["alpha"] == (token, "https://api.example.com")
    names = [op[0] for op in cluster.ops]
    assert names.index("create_credentials") < names.index("write_link_token")
    assert names.index("write_link_token") < names.index("install_release")


def test_link_api_url_overrides_the_public_url_in_the_secret(
    make_client, arbor_settings, jobs, cluster
):
    c = make_client(replace(arbor_settings, link_api_url="http://dsh-api.dsh-api.svc:8080/"))
    made = create(c, jobs, server_type="arbor")
    assert cluster.link_tokens["alpha"] == (made["link_token"], "http://dsh-api.dsh-api.svc:8080")


def test_a_spigot_server_is_unchanged_with_the_flag_on(client, jobs, cluster, db):
    made = create(client, jobs)
    assert (made["server_type"], made["game_version"]) == ("spigot", "26.2")
    assert "link_token" not in made and "link_enabled" not in made
    assert cluster.releases["alpha"].server_type == "spigot"
    assert cluster.releases["alpha"].default_plugins  # DEFAULT_PLUGINS, as before
    assert "write_link_token" not in [op[0] for op in cluster.ops]
    assert db.get_server("alpha").link_token_hash is None
    assert client.get("/api/v1/servers", headers=ALICE).json()[0]["server_type"] == "spigot"


def test_an_arbor_server_needs_the_agent_pins(make_client, arbor_settings, cluster):
    c = make_client(replace(arbor_settings, arbor_agent_sha256=""))
    resp = c.post("/api/v1/servers", json={"name": "alpha", "server_type": "arbor"}, headers=ALICE)
    assert resp.status_code == 503 and cluster.releases == {}


def test_an_unknown_server_type_is_refused(client):
    resp = client.post(
        "/api/v1/servers", json={"name": "alpha", "server_type": "forge"}, headers=ALICE
    )
    assert resp.status_code == 422


@pytest.mark.parametrize(
    "mod",
    [
        {**MOD, "url": "http://example.com/m.jar"},
        {**MOD, "url": "https://example.com/a,b.jar"},
        {**MOD, "url": "https://example.com/a|b.jar"},
        {**MOD, "url": "https:///m.jar"},
        {**MOD, "url": "https://ex\u2100mple.com/m.jar"},  # urlsplit itself refuses this host
        {**MOD, "sha256": "abc"},
        {**MOD, "sha256": "zz" * 32},
        {**MOD, "id": "bad id"},
        {"id": "x"},
    ],
)
def test_malformed_mods_are_refused_at_create(client, cluster, mod):
    resp = client.post(
        "/api/v1/servers",
        json={"name": "alpha", "server_type": "arbor", "arbor_mods": [mod]},
        headers=ALICE,
    )
    assert resp.status_code == 422 and cluster.releases == {}


def test_validate_mods_rejects_duplicates_non_objects_and_too_many():
    with pytest.raises(InvalidMods):
        validate_mods([MOD, MOD])
    with pytest.raises(InvalidMods):
        validate_mods(["nope"])
    with pytest.raises(InvalidMods):
        validate_mods([{**MOD, "id": f"m{i}"} for i in range(51)])
    assert validate_mods([]) == ()
    assert validate_mods([{**MOD, "version": "1.2"}])[0]["version"] == "1.2"


def test_helm_arbor_args_use_set_string_and_escape_mod_commas():
    spec = ReleaseSpec(
        name="a", hostname="h", sslip_hostname="s", motd="m", server_type="arbor",
        game_version="26.3", arbor_agent_url="https://x/a.jar", arbor_agent_sha256="12" * 32,
        arbor_mods=(MOD, {**MOD, "id": "warps", "url": "https://example.com/w.jar"}),
    )  # fmt: skip
    args = arbor_helm_args(spec)
    assert all(a == "--set-string" for a in args[::2])
    assert "minecraftWrapper.env.SERVER_TYPE=arbor" in args
    assert "minecraftWrapper.env.MINECRAFT_VERSION=26.3" in args
    assert f"minecraftWrapper.env.ARBOR_AGENT_SHA256={'12' * 32}" in args
    assert (
        f"minecraftWrapper.env.ARBOR_MODS=https://example.com/homes-0.1.0.jar|{SHA}"
        f"\\,https://example.com/w.jar|{SHA}"
    ) in args
    assert not any("BRIDGE" in a for a in args)  # unset values are omitted
    argv = helm_install_argv(spec, replace_creds(), "/opt/omcsi")
    assert "minecraftWrapper.env.SERVER_TYPE=arbor" in argv


def replace_creds():
    from dsh_api.cluster import Credentials

    return Credentials("r", "a", "d", "dd")


def test_the_link_secret_manifest_carries_token_and_api_url():
    m = link_token_secret_manifest("alpha", "tok", "https://api")
    assert m["metadata"] == {"name": "dsh-link-token", "namespace": "t-alpha"}
    assert m["stringData"] == {"DSH_LINK_TOKEN": "tok", "DSH_API_URL": "https://api"}


# --- tenant endpoints: toggles, token rotation, live status ----


def test_the_owner_switches_link_and_shared_data(client, jobs):
    create(client, jobs, server_type="arbor")
    resp = client.put("/api/v1/servers/alpha/link", json={"link_enabled": True}, headers=ALICE)
    assert resp.status_code == 200
    assert (resp.json()["link_enabled"], resp.json()["shared_enabled"]) == (True, False)
    resp = client.put("/api/v1/servers/alpha/link", json={"shared_enabled": True}, headers=ALICE)
    assert (resp.json()["link_enabled"], resp.json()["shared_enabled"]) == (True, True)
    assert client.get("/api/v1/servers/alpha", headers=ALICE).json()["shared_enabled"] is True


def test_toggles_and_live_are_the_owners_alone_and_arbors_alone(client, jobs):
    create(client, jobs, server_type="arbor")
    for method, path in [
        ("put", "/api/v1/servers/alpha/link"),
        ("get", "/api/v1/servers/alpha/live"),
        ("post", "/api/v1/servers/alpha/link/token"),
    ]:
        kwargs = {"json": {"link_enabled": True}} if method == "put" else {}
        assert getattr(client, method)(path, headers=BOB, **kwargs).status_code == 404
        assert getattr(client, method)(path, **kwargs).status_code == 401
    create(client, jobs, name="beta", headers=BOB)  # a Spigot server
    assert client.get("/api/v1/servers/beta/live", headers=BOB).status_code == 404
    assert client.put("/api/v1/servers/beta/link", json={}, headers=BOB).status_code == 404
    assert client.post("/api/v1/servers/beta/link/token", headers=BOB).status_code == 404


def test_rotating_the_token_replaces_it_everywhere(client, jobs, cluster, alpha):
    old = alpha["link_token"]
    resp = client.post("/api/v1/servers/alpha/link/token", headers=ALICE)
    assert resp.status_code == 200
    new = resp.json()["link_token"]
    assert new != old and cluster.link_tokens["alpha"][0] == new
    assert (
        client.post(
            "/v1/link/hello", json={"v": 1}, headers={"Authorization": f"Bearer {old}"}
        ).status_code
        == 401
    )
    assert post(client, "hello", {"link_token": new}).status_code == 200


def test_a_failed_secret_write_leaves_the_old_token_working(client, cluster, alpha):
    cluster.fail_on.add("write_link_token")
    assert client.post("/api/v1/servers/alpha/link/token", headers=ALICE).status_code == 502
    assert post(client, "hello", alpha).status_code == 200


def test_rotation_waits_for_the_create(client, jobs):
    create(client, jobs, server_type="arbor", run=False)
    assert client.post("/api/v1/servers/alpha/link/token", headers=ALICE).status_code == 409


def test_live_is_empty_before_the_mod_says_anything(client, alpha):
    live = client.get("/api/v1/servers/alpha/live", headers=ALICE).json()
    assert live["status"] is None and live["hello"] is None and live["fresh"] is False
    assert live["signals"] == [] and live["events"] == []
    assert live["events_webhook"] == {"set": False, "hint": None}


def test_live_shows_the_latest_status_signals_and_events(client, alpha, wall):
    post(client, "hello", alpha, arbor_version="0.3.0", game_version="26.3",
         mods=[{"id": "homes", "version": "0.1.0"}, "junk"])  # fmt: skip
    post(
        client, "status", alpha, players_online=2, players_max=20, tps=19.8, mspt=12.5, uptime_s=60
    )
    post(client, "signal", alpha, kind="empty", at="2026-12-08T01:00:00Z")
    post(client, "events", alpha, events=[{"kind": "join", "player": PLAYER}])
    live = client.get("/api/v1/servers/alpha/live", headers=ALICE).json()
    assert live["hello"]["mods"] == [{"id": "homes", "version": "0.1.0"}]
    assert live["hello"]["arbor_version"] == "0.3.0"
    assert (live["status"]["players_online"], live["status"]["tps"]) == (2, 19.8)
    assert (
        live["signals"][0]["kind"] == "empty" and live["signals"][0]["at"] == "2026-12-08T01:00:00Z"
    )
    assert live["events"][0]["player"] == PLAYER and live["fresh"] is True
    wall.now += timedelta(seconds=91)  # three polls of silence
    assert client.get("/api/v1/servers/alpha/live", headers=ALICE).json()["fresh"] is False


# --- auth, opt-in and errors ----------------------------------------------------------------------


def test_the_link_needs_a_known_token(client, alpha):
    for headers in (
        {},
        {"Authorization": "Basic abc"},
        {"Authorization": "Bearer nope"},
        ALICE,  # a UserAuth token is not a link token
    ):
        resp = client.post("/v1/link/hello", json={"v": 1}, headers=headers)
        assert resp.status_code == 401
        assert resp.json()["v"] == 1 and resp.json()["error"] == "unauthorized"
        assert resp.headers["www-authenticate"] == "Bearer"


def test_the_link_answers_403_until_the_tenant_opts_in(client, jobs):
    made = create(client, jobs, server_type="arbor")
    for path in ("hello", "status", "signal", "events", "chat"):
        resp = post(client, path, made)
        assert resp.status_code == 403 and resp.json()["error"] == "link_disabled"
    client.put("/api/v1/servers/alpha/link", json={"link_enabled": True}, headers=ALICE)
    assert post(client, "hello", made).status_code == 200
    client.put("/api/v1/servers/alpha/link", json={"link_enabled": False}, headers=ALICE)
    assert post(client, "hello", made).status_code == 403


def test_shared_data_and_chat_need_their_own_opt_in(client, jobs):
    made = create(client, jobs, server_type="arbor", link_enabled=True)
    assert post(client, "hello", made).json()["features"]["shared"] is False
    calls = [
        client.get("/v1/link/shared/homes/k", headers=auth(made)),
        client.put("/v1/link/shared/homes/k", json={"v": 1, "value": {}}, headers=auth(made)),
        client.delete("/v1/link/shared/homes/k", headers=auth(made)),
        client.get("/v1/link/shared/homes", headers=auth(made)),
        post(client, "chat", made, player=PLAYER, text="hi"),
        client.get("/v1/link/chat", headers=auth(made)),
    ]
    for resp in calls:
        assert resp.status_code == 403 and resp.json()["error"] == "shared_disabled"
    assert post(client, "status", made, players_online=0).status_code == 204


def test_a_deleted_servers_token_stops_working(client, jobs, cluster, alpha):
    assert client.delete("/api/v1/servers/alpha?force=true", headers=ALICE).status_code == 202
    jobs.run()
    assert post(client, "hello", alpha).status_code == 401


@pytest.mark.parametrize("raw", [b"not json", b"[]", b'{"v": 2}', b"{}", b""])
def test_bodies_must_be_json_objects_with_v_1(client, alpha, raw):
    resp = client.post("/v1/link/hello", content=raw, headers=auth(alpha))
    assert resp.status_code == 400 and resp.json()["error"] == "bad_request"


@pytest.mark.parametrize("path", ["hello", "events", "chat"])
def test_text_with_an_unpaired_surrogate_is_400(client, alpha, path):
    body = {
        "v": 1,
        "arbor_version": "\ud800",
        "events": [{"kind": "death", "player": PLAYER, "detail": "\ud800"}],
        "player": PLAYER,
        "text": "\ud800",
    }
    resp = client.post(f"/v1/link/{path}", content=json.dumps(body), headers=auth(alpha))
    assert resp.status_code == 400 and resp.json()["error"] == "bad_request"


def test_unknown_fields_are_ignored(client, alpha):
    assert post(client, "signal", alpha, kind="saved", extra={"x": 1}).status_code == 204


# --- hello / status / signal / events ----


def test_hello_names_the_server_and_its_features(client, alpha):
    body = post(client, "hello", alpha, arbor_version="0.3.0").json()
    assert body == {
        "v": 1,
        "server_id": "alpha",
        "features": {"status": True, "events": True, "shared": True},
        "poll_seconds": 30,
    }
    assert post(client, "hello", alpha, mods="x").status_code == 400


def test_status_is_kept_without_names_and_rate_limited_to_one_per_ten_seconds(
    client, alpha, db, ticker
):
    resp = post(client, "status", alpha, players_online=3, players_max=20, tps=20, mspt=9.5,
                uptime_s=5, empty_since=None, last_save="2026-12-08T01:00:00+00:00",
                players=[PLAYER], player_names=["Steve"])  # fmt: skip
    assert resp.status_code == 204
    kept = db.latest_link_status("alpha")
    assert "Steve" not in json.dumps(kept) and kept["last_save"] == "2026-12-08T01:00:00Z"
    again = post(client, "status", alpha, players_online=3)
    assert again.status_code == 429 and again.json()["error"] == "rate_limited"
    assert again.headers["retry-after"] == "10"
    ticker.now += 10
    assert post(client, "status", alpha, players_online=4).status_code == 204
    assert [h["players_online"] for h in db.link_status_history("alpha")] == [4, 3]


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"players_online": -1},
        {"players_online": True},
        {"players_online": "2"},
        {"players_online": 1, "tps": "fast"},
        {"players_online": 1, "tps": 10**400},  # no float holds it
        {"players_online": 1, "empty_since": "yesterday"},
        {"players_online": 1, "last_save": "0001-01-01T00:00:00+14:00"},  # before year 1 in UTC
        {"players_online": 1, "uptime_s": 1.5},
    ],
)
def test_a_bad_status_is_400(client, alpha, body):
    assert post(client, "status", alpha, **body).status_code == 400


def test_signals_are_recorded_and_checked(client, alpha, db):
    for kind in ("empty", "saved", "stopping"):
        assert post(client, "signal", alpha, kind=kind).status_code == 204
    assert [s["kind"] for s in db.recent_link_signals("alpha")] == ["stopping", "saved", "empty"]
    assert post(client, "signal", alpha, kind="sleep").status_code == 400  # no sleep requests
    assert post(client, "signal", alpha, kind="saved", at="soon").status_code == 400


def test_events_are_kept_and_forwarded_to_the_sink(client, alpha, db, sink):
    events = [
        {"kind": "join", "at": "2026-12-08T01:00:00Z", "player": PLAYER},
        {"kind": "death", "player": OTHER, "detail": "Alex fell from a high place"},
        {"kind": "advancement", "player": PLAYER, "detail": "Stone Age"},
        {"kind": "leave", "player": {**PLAYER, "uuid": PLAYER["uuid"].upper()}},
    ]
    assert post(client, "events", alpha, events=events).status_code == 204
    stored = db.recent_link_events("alpha", 10)
    assert [e["kind"] for e in stored] == ["leave", "advancement", "death", "join"]
    assert stored[0]["player"]["uuid"] == PLAYER["uuid"]  # normalised
    assert sink.got[0][0] == "alpha" and len(sink.got[0][1]) == 4


@pytest.mark.parametrize(
    "events",
    [
        [],
        "x",
        [{"kind": "chat", "player": PLAYER}],
        [{"kind": "join", "player": {"uuid": "nope", "name": "S"}}],
        [{"kind": "join", "player": {"uuid": PLAYER["uuid"], "name": ""}}],
        [{"kind": "join"}],
        [{"kind": "join", "player": PLAYER, "at": "later"}],
    ],
)
def test_bad_events_are_400(client, alpha, events):
    assert post(client, "events", alpha, events=events).status_code == 400


def test_events_have_size_and_rate_limits(client, alpha, ticker):
    big = [{"kind": "join", "player": PLAYER}] * 101
    assert post(client, "events", alpha, events=big).status_code == 413
    long = [{"kind": "death", "player": PLAYER, "detail": "x" * 257}]
    assert post(client, "events", alpha, events=long).json()["error"] == "too_large"
    full = [{"kind": "join", "player": PLAYER}] * 100
    assert post(client, "events", alpha, events=full).status_code == 204  # the burst
    limited = post(client, "events", alpha, events=full[:10])
    assert limited.status_code == 429 and limited.headers["retry-after"] == "1"
    ticker.now += 1  # 10 events a second come back
    assert post(client, "events", alpha, events=full[:10]).status_code == 204


def test_a_broken_sink_never_fails_the_mods_request(make_client, arbor_settings, jobs, db):
    c = make_client(arbor_settings)
    c.app.state.link.sink = Sink(fail=True)
    made = create(c, jobs, server_type="arbor", link_enabled=True)
    assert post(c, "events", made, events=[{"kind": "join", "player": PLAYER}]).status_code == 204
    assert len(db.recent_link_events("alpha")) == 1


# --- the tenant's own Discord webhook ----


def test_the_webhook_is_set_by_the_owner_and_never_shown_back_in_full(client, alpha, db):
    resp = client.put(
        "/api/v1/servers/alpha/link", json={"events_webhook_url": WEBHOOK}, headers=ALICE
    )
    assert resp.status_code == 200
    shown = resp.json()["events_webhook"]
    assert shown["set"] is True and "abcDEF" not in json.dumps(resp.json())
    assert shown["hint"].endswith("/123456789012345678/…")
    assert db.get_server("alpha").events_webhook_url == WEBHOOK
    for path in ("/api/v1/servers/alpha", "/api/v1/servers", "/api/v1/servers/alpha/live"):
        assert "abcDEF" not in client.get(path, headers=ALICE).text
    assert not any("abcDEF" in e["detail"] for e in db.events("alpha"))
    # A toggle that does not mention it leaves it; null clears it.
    client.put("/api/v1/servers/alpha/link", json={"link_enabled": True}, headers=ALICE)
    assert db.get_server("alpha").events_webhook_url == WEBHOOK
    cleared = client.put(
        "/api/v1/servers/alpha/link", json={"events_webhook_url": None}, headers=ALICE
    )
    assert cleared.json()["events_webhook"]["set"] is False
    assert db.get_server("alpha").events_webhook_url is None


@pytest.mark.parametrize(
    "url",
    [
        "http://discord.com/api/webhooks/123456789012/abcdefghijklmnop",
        "https://evil.example/api/webhooks/123456789012/abcdefghijklmnop",
        "https://discord.com.evil.example/api/webhooks/123456789012/abcdefghijklmnop",
        "https://discord.com/api/webhooks/abc/abcdefghijklmnop",
        "https://discord.com/api/webhooks/123456789012/short",
        "https://hooks.slack.com/services/x",
    ],
)
def test_only_discord_webhook_urls_are_accepted(client, alpha, db, url):
    resp = client.put("/api/v1/servers/alpha/link", json={"events_webhook_url": url}, headers=ALICE)
    assert resp.status_code == 422 and db.get_server("alpha").events_webhook_url is None


def test_events_go_to_the_tenants_webhook_only_and_without_one_stay_in_the_portal(
    make_client, arbor_settings, jobs, db
):
    posted = []
    c = make_client(arbor_settings)
    from dsh_api.link import WebhookSink

    c.app.state.link.sink = WebhookSink(lambda url, payload: posted.append((url, payload)))
    made = create(c, jobs, server_type="arbor", link_enabled=True)
    events = [
        {"kind": "join", "player": PLAYER},
        {"kind": "death", "player": OTHER, "detail": "@everyone died"},
    ]
    post(c, "events", made, events=events)
    assert posted == [] and len(db.recent_link_events("alpha")) == 2  # portal only
    c.put("/api/v1/servers/alpha/link", json={"events_webhook_url": WEBHOOK}, headers=ALICE)
    post(c, "events", made, events=events)
    (url, payload) = posted[0]
    assert url == WEBHOOK and payload["allowed_mentions"] == {"parse": []}
    assert "[alpha] Steve joined" in payload["content"] and "@everyone" not in payload["content"]


def test_the_discord_sink_formats_each_kind():
    sent = []
    sink = DiscordSink(WEBHOOK, lambda url, payload: sent.append(payload["content"]))

    class Row:
        name = "alpha"

    sink.emit(Row, [
        {"kind": "join", "player": PLAYER, "detail": ""},
        {"kind": "leave", "player": PLAYER, "detail": ""},
        {"kind": "death", "player": PLAYER, "detail": ""},
        {"kind": "advancement", "player": PLAYER, "detail": "Stone Age"},
    ])  # fmt: skip
    assert sent[0].splitlines() == [
        "[alpha] Steve joined",
        "[alpha] Steve left",
        "[alpha] Steve died",
        "[alpha] Steve made the advancement Stone Age",
    ]


# --- shared data ----


def put(client, server, ns, key, value, **extra):
    return client.put(
        f"/v1/link/shared/{ns}/{key}", json={"v": 1, "value": value, **extra}, headers=auth(server)
    )


def test_shared_records_are_versioned(client, alpha):
    first = put(client, alpha, "homes", "k1", {"x": 1}, if_version=None)
    assert first.status_code == 200
    assert first.json()["version"] == 1 and first.json()["value"] == {"x": 1}
    assert first.json()["updated_at"].endswith("Z")
    second = put(client, alpha, "homes", "k1", {"x": 2}, if_version=1)
    assert second.json()["version"] == 2
    got = client.get("/v1/link/shared/homes/k1", headers=auth(alpha))
    assert got.json()["value"] == {"x": 2} and got.json()["version"] == 2 and got.json()["v"] == 1
    stale = put(client, alpha, "homes", "k1", {"x": 3}, if_version=1)
    assert stale.status_code == 409
    assert stale.json()["error"] == "version_conflict" and stale.json()["current_version"] == 2
    exists = put(client, alpha, "homes", "k1", {"x": 3}, if_version=None)
    assert exists.status_code == 409
    missing = put(client, alpha, "homes", "k2", {"x": 3}, if_version=4)
    assert missing.status_code == 409 and missing.json()["current_version"] is None
    assert client.get("/v1/link/shared/homes/k1", headers=auth(alpha)).json()["version"] == 2


def test_an_unconditional_put_overwrites_and_bumps_the_version(client, alpha):
    put(client, alpha, "warps", "w", {"a": 1})
    again = put(client, alpha, "warps", "w", {"a": 2})
    assert again.status_code == 200 and again.json()["version"] == 2


def test_delete_removes_a_record_and_is_idempotent(client, alpha):
    put(client, alpha, "profiles", "p", {"a": 1})
    assert client.delete("/v1/link/shared/profiles/p", headers=auth(alpha)).status_code == 204
    assert client.delete("/v1/link/shared/profiles/p", headers=auth(alpha)).status_code == 204
    assert (
        client.get("/v1/link/shared/profiles/p", headers=auth(alpha)).json()["error"] == "not_found"
    )


def test_a_value_is_at_most_16_kib(client, alpha):
    # {"s":"..."} is 8 bytes of JSON around the string.
    fits = put(client, alpha, "homes", "big", {"s": "x" * (16 * 1024 - 8)})
    assert fits.status_code == 200
    over = put(client, alpha, "homes", "big", {"s": "x" * (16 * 1024 - 7)})
    assert over.status_code == 413 and over.json()["error"] == "too_large"
    huge = put(client, alpha, "homes", "big", {"s": "x" * 100_000})
    assert huge.status_code == 413
    assert client.get("/v1/link/shared/homes/big", headers=auth(alpha)).json()["version"] == 1


@pytest.mark.parametrize("value", [None, [], "s", 3])
def test_a_value_must_be_an_object(client, alpha, value):
    assert put(client, alpha, "homes", "k", value).status_code == 400


def put_raw(client, server, key, value: bytes):
    return client.put(
        f"/v1/link/shared/homes/{key}",
        content=b'{"v": 1, "value": ' + value + b"}",
        headers=auth(server),
    )


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(b'{"x": NaN}', id="nan"),
        pytest.param(b'{"x": -Infinity}', id="infinity"),
        pytest.param(b'{"x": 1e999}', id="overflows-to-infinity"),
        pytest.param(b'{"x": "\\ud800"}', id="surrogate"),
        pytest.param(b'{"\\udfff": 1}', id="surrogate-key"),
        pytest.param(b'{"x": ' + b"[" * 63 + b"]" * 63 + b"}", id="65-levels"),
        pytest.param(b'{"x": ' + b"[" * 7000 + b"]" * 7000 + b"}", id="thousands-of-levels"),
    ],
)
def test_a_value_that_could_not_be_read_back_is_refused_not_stored(client, alpha, db, value):
    resp = put_raw(client, alpha, "k", value)
    assert resp.status_code == 400 and resp.json()["error"] == "bad_request"
    assert db.get_shared("alice", "homes", "k") is None


def test_a_value_nested_to_the_limit_and_a_surrogate_pair_are_read_back(client, alpha):
    deep = b'{"x": ' + b"[" * 62 + b"]" * 62 + b"}"  # 64 levels with the body and the value
    for key, value in (("deep", deep), ("pair", b'{"x": "\\ud83d\\ude00"}')):
        assert put_raw(client, alpha, key, value).status_code == 200
        got = client.get(f"/v1/link/shared/homes/{key}", headers=auth(alpha))
        assert got.status_code == 200 and got.json()["value"] == json.loads(value)


@pytest.mark.parametrize("version", [0, -1, "1", True, 1.5, 2**63])
def test_if_version_must_be_a_positive_integer_or_null(client, alpha, version):
    assert put(client, alpha, "homes", "k", {}, if_version=version).status_code == 400


def test_namespaces_and_keys_are_checked(client, alpha):
    assert put(client, alpha, "mod:homes-ui", "k", {}).status_code == 200  # reserved for mods
    assert put(client, alpha, "other", "k", {}).status_code == 400
    assert put(client, alpha, "mod:Bad", "k", {}).status_code == 400
    assert put(client, alpha, "homes", "bad key", {}).status_code == 400
    assert put(client, alpha, "homes", "k" * 129, {}).status_code == 400
    assert client.get("/v1/link/shared/nope/k", headers=auth(alpha)).status_code == 400
    assert client.get("/v1/link/shared/nope", headers=auth(alpha)).status_code == 400


def test_keys_are_listed_by_prefix_with_a_limit(client, alpha):
    for key in ("a:1", "a:2", "a_3", "b:1"):
        put(client, alpha, "homes", key, {})
    listed = client.get("/v1/link/shared/homes?prefix=a:", headers=auth(alpha)).json()
    assert listed["v"] == 1 and [k["key"] for k in listed["keys"]] == ["a:1", "a:2"]
    assert listed["keys"][0]["version"] == 1 and "updated_at" in listed["keys"][0]
    assert [k["key"] for k in client.get("/v1/link/shared/homes", headers=auth(alpha)).json()["keys"]] == [  # noqa: E501
        "a:1", "a:2", "a_3", "b:1"
    ]  # fmt: skip
    assert len(client.get("/v1/link/shared/homes?limit=2", headers=auth(alpha)).json()["keys"]) == 2
    assert [
        k["key"]
        for k in client.get("/v1/link/shared/homes?prefix=a_", headers=auth(alpha)).json()["keys"]
    ] == ["a_3"]
    assert [
        k["key"]
        for k in client.get("/v1/link/shared/homes?prefix=%25", headers=auth(alpha)).json()["keys"]
    ] == []
    assert len(client.get("/v1/link/shared/homes?limit=0", headers=auth(alpha)).json()["keys"]) == 1


def test_shared_data_is_the_tenants_own_across_its_servers_only(client, jobs, alpha):
    beta = create(
        client, jobs, name="beta", server_type="arbor", link_enabled=True, shared_enabled=True
    )
    put(client, alpha, "homes", "k", {"from": "alpha"})
    assert client.get("/v1/link/shared/homes/k", headers=auth(beta)).json()["value"] == {
        "from": "alpha"
    }
    bobs = create(
        client,
        jobs,
        name="gamma",
        headers=BOB,
        server_type="arbor",
        link_enabled=True,
        shared_enabled=True,
    )
    assert client.get("/v1/link/shared/homes/k", headers=auth(bobs)).status_code == 404
    assert client.get("/v1/link/shared/homes", headers=auth(bobs)).json()["keys"] == []
    put(client, bobs, "homes", "k", {"from": "gamma"}, if_version=None)  # no clash with alice's
    assert client.get("/v1/link/shared/homes/k", headers=auth(alpha)).json()["value"] == {
        "from": "alpha"
    }


def test_two_writers_with_the_same_version_cannot_both_win(db):
    db.put_shared("alice", "homes", "k", "{}", check_version=False, if_version=None)
    results = []

    def writer(n):
        results.append(
            db.put_shared("alice", "homes", "k", f'{{"n":{n}}}', check_version=True, if_version=1)
        )

    threads = [threading.Thread(target=writer, args=(n,)) for n in range(4)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert len([r for r in results if r]) == 1
    assert db.get_shared("alice", "homes", "k")["version"] == 2


def test_shared_calls_are_limited_to_20_a_second(client, alpha, ticker):
    for _ in range(20):
        assert client.get("/v1/link/shared/homes", headers=auth(alpha)).status_code == 200
    limited = client.get("/v1/link/shared/homes", headers=auth(alpha))
    assert limited.status_code == 429 and limited.json()["error"] == "rate_limited"
    assert limited.headers["retry-after"] == "1"
    ticker.now += 1
    assert client.get("/v1/link/shared/homes", headers=auth(alpha)).status_code == 200


def test_rate_limits_are_per_server_and_per_bucket(client, jobs, alpha, ticker):
    beta = create(
        client, jobs, name="beta", server_type="arbor", link_enabled=True, shared_enabled=True
    )
    post(client, "status", alpha, players_online=0)
    assert post(client, "status", alpha, players_online=0).status_code == 429
    assert post(client, "status", beta, players_online=0).status_code == 204
    assert client.get("/v1/link/shared/homes", headers=auth(alpha)).status_code == 200


def test_the_rate_limiter_refills_and_forgets():
    clock = Ticker()
    limiter = RateLimiter({"x": (1.0, 2)}, clock)
    assert limiter.take("s", "x") is None and limiter.take("s", "x") is None
    assert limiter.take("s", "x") == 1
    assert limiter.take("s", "x", 5) == 5
    clock.now += 100
    assert limiter.take("s", "x", 2) is None  # never more than the burst
    limiter.forget("s")
    assert limiter.take("s", "x", 2) is None


# --- chat ----


def test_chat_lines_reach_a_tenants_other_servers_by_cursor(client, jobs, alpha):
    beta = create(
        client, jobs, name="beta", server_type="arbor", link_enabled=True, shared_enabled=True
    )
    start = client.get("/v1/link/chat", headers=auth(beta)).json()
    assert start["messages"] == [] and start["cursor"] == "0"
    assert post(client, "chat", alpha, player=PLAYER, text="hello").status_code == 204
    assert post(client, "chat", alpha, player=OTHER, text="again").status_code == 204
    got = client.get(f"/v1/link/chat?after={start['cursor']}", headers=auth(beta)).json()
    assert [m["text"] for m in got["messages"]] == ["hello", "again"]
    first = got["messages"][0]
    assert first["server"] == "alpha" and first["player"] == PLAYER and first["at"].endswith("Z")
    assert got["cursor"] == got["messages"][-1]["cursor"]
    rest = client.get(
        f"/v1/link/chat?after={got['messages'][0]['cursor']}", headers=auth(beta)
    ).json()
    assert [m["text"] for m in rest["messages"]] == ["again"]
    assert client.get("/v1/link/chat", headers=auth(beta)).json()["cursor"] == got["cursor"]


def test_chat_is_scoped_to_the_tenant(client, jobs, alpha):
    bobs = create(
        client,
        jobs,
        name="gamma",
        headers=BOB,
        server_type="arbor",
        link_enabled=True,
        shared_enabled=True,
    )
    post(client, "chat", alpha, player=PLAYER, text="private")
    assert client.get("/v1/link/chat?after=0&wait=0", headers=auth(bobs)).json()["messages"] == []


@pytest.mark.parametrize(
    "body",
    [
        {"player": PLAYER},
        {"player": PLAYER, "text": "  "},
        {"player": PLAYER, "text": 5},
        {"player": {"uuid": "x", "name": "S"}, "text": "hi"},
        {"text": "hi"},
    ],
)
def test_bad_chat_is_400(client, alpha, body):
    assert post(client, "chat", alpha, **body).status_code == 400


def test_chat_text_is_at_most_256_characters(client, alpha):
    assert post(client, "chat", alpha, player=PLAYER, text="x" * 256).status_code == 204
    over = post(client, "chat", alpha, player=PLAYER, text="x" * 257)
    assert over.status_code == 413 and over.json()["error"] == "too_large"


def test_a_bad_cursor_is_400(client, alpha):
    # The last three pass str.isdigit() but are no id SQLite could have handed out.
    for after in ("abc", "-1", "1.5", "\u00b2", str(2**63), "9" * 5000):
        assert client.get(f"/v1/link/chat?after={after}", headers=auth(alpha)).status_code == 400


def test_a_long_poll_times_out_empty_after_the_wait(client, alpha):
    started = time.monotonic()
    resp = client.get("/v1/link/chat?after=0", headers=auth(alpha))  # waits at most 0.4 s here
    took = time.monotonic() - started
    assert resp.json() == {"v": 1, "messages": [], "cursor": "0"}
    assert 0.3 <= took < 3


def test_a_long_poll_is_capped_by_the_configured_wait(client, alpha):
    started = time.monotonic()
    client.get("/v1/link/chat?after=0&wait=600", headers=auth(alpha))
    assert time.monotonic() - started < 3
    started = time.monotonic()
    client.get("/v1/link/chat?after=0&wait=0", headers=auth(alpha))
    assert time.monotonic() - started < 0.3


def test_a_long_poll_returns_as_soon_as_a_line_arrives(make_client, arbor_settings, jobs, db):
    c = make_client(replace(arbor_settings, link_chat_wait_seconds=10))
    made = create(c, jobs, server_type="arbor", link_enabled=True, shared_enabled=True)
    threading.Timer(
        0.3, db.add_link_chat, ("alice", "alpha", PLAYER["uuid"], "Steve", "wake up")
    ).start()
    started = time.monotonic()
    resp = c.get("/v1/link/chat?after=0", headers=auth(made))
    assert [m["text"] for m in resp.json()["messages"]] == ["wake up"]
    assert time.monotonic() - started < 5


def test_the_real_wait_is_25_seconds():
    assert Settings().link_chat_wait_seconds == 25.0


# --- player privacy ----


def privacy(client, server, uuid, **body):
    return client.put(
        f"/v1/link/players/{uuid}/privacy", json={"v": 1, **body}, headers=auth(server)
    )


def test_a_player_can_opt_out_and_back_in(client, alpha):
    path = f"/v1/link/players/{PLAYER['uuid']}/privacy"
    assert client.get(path, headers=auth(alpha)).json() == {"v": 1, "opt_out": False}
    assert privacy(client, alpha, PLAYER["uuid"], opt_out=True).status_code == 204
    assert client.get(path, headers=auth(alpha)).json() == {"v": 1, "opt_out": True}
    assert (
        privacy(client, alpha, PLAYER["uuid"].upper(), opt_out=True).status_code == 204
    )  # idempotent
    assert privacy(client, alpha, PLAYER["uuid"], opt_out=False).status_code == 204
    assert client.get(path, headers=auth(alpha)).json()["opt_out"] is False


def test_privacy_input_is_checked(client, alpha):
    assert privacy(client, alpha, PLAYER["uuid"], opt_out="yes").status_code == 400
    assert privacy(client, alpha, PLAYER["uuid"]).status_code == 400
    assert privacy(client, alpha, "nope", opt_out=True).status_code == 400
    assert client.get("/v1/link/players/nope/privacy", headers=auth(alpha)).status_code == 400
    assert client.get(f"/v1/link/players/{PLAYER['uuid']}/privacy").status_code == 401
    assert (
        client.put(
            f"/v1/link/players/{PLAYER['uuid']}/privacy", json={"v": 1, "opt_out": True}
        ).status_code
        == 401
    )


def test_the_flag_is_per_tenant(client, jobs, alpha):
    bobs = create(client, jobs, name="gamma", headers=BOB, server_type="arbor", link_enabled=True)
    privacy(client, alpha, PLAYER["uuid"], opt_out=True)
    path = f"/v1/link/players/{PLAYER['uuid']}/privacy"
    assert client.get(path, headers=auth(bobs)).json()["opt_out"] is False


def test_opting_out_deletes_the_players_events_and_drops_new_ones(client, alpha, db, sink):
    post(
        client,
        "events",
        alpha,
        events=[{"kind": "join", "player": PLAYER}, {"kind": "join", "player": OTHER}],
    )
    post(client, "chat", alpha, player=PLAYER, text="hi")
    privacy(client, alpha, PLAYER["uuid"], opt_out=True)
    assert [e["player"]["uuid"] for e in db.recent_link_events("alpha")] == [OTHER["uuid"]]
    assert db.link_chat_after("alice", 0) == []
    sink.got.clear()
    mixed = [{"kind": "leave", "player": PLAYER}, {"kind": "leave", "player": OTHER}]
    assert post(client, "events", alpha, events=mixed).status_code == 204
    assert [e["player"]["uuid"] for e in db.recent_link_events("alpha")] == [OTHER["uuid"]] * 2
    assert [e["player"]["uuid"] for e in sink.got[0][1]] == [OTHER["uuid"]]
    only = post(client, "events", alpha, events=[{"kind": "join", "player": PLAYER}])
    assert only.status_code == 204 and len(sink.got) == 1  # nothing stored, nothing forwarded
    assert len(db.recent_link_events("alpha")) == 2
    privacy(client, alpha, PLAYER["uuid"], opt_out=False)
    post(client, "events", alpha, events=[{"kind": "join", "player": PLAYER}])
    assert len(db.recent_link_events("alpha")) == 3  # back in, but nothing old comes back


def test_an_opted_out_players_shared_writes_and_chat_are_dropped(client, alpha, db):
    privacy(client, alpha, PLAYER["uuid"], opt_out=True)
    for ns, key in [("profiles", PLAYER["uuid"]), ("homes", PLAYER["uuid"] + ":home1")]:
        resp = put(client, alpha, ns, key, {"a": 1})
        assert resp.status_code == 403 and resp.json()["error"] == "opted_out"
    assert put(client, alpha, "profiles", OTHER["uuid"], {"a": 1}).status_code == 200
    assert put(client, alpha, "profiles", "not-a-uuid", {"a": 1}).status_code == 200
    assert post(client, "chat", alpha, player=PLAYER, text="skipped").status_code == 204
    assert db.link_chat_after("alice", 0) == []
    assert post(client, "chat", alpha, player=OTHER, text="kept").status_code == 204
    assert len(db.link_chat_after("alice", 0)) == 1


def test_privacy_works_without_shared_data_enabled(client, jobs):
    made = create(client, jobs, server_type="arbor", link_enabled=True)
    assert privacy(client, made, PLAYER["uuid"], opt_out=True).status_code == 204


# --- deletion by UUID ----


def test_the_tenant_deletes_every_shared_record_of_a_player(client, jobs, alpha, db):
    uid = PLAYER["uuid"]
    for ns, key in [
        ("profiles", uid),
        ("homes", f"{uid}:home"),
        ("warps", f"{uid}:w"),
        ("homes", OTHER["uuid"]),
        ("homes", uid + "x"),
    ]:
        put(client, alpha, ns, key, {"a": 1})
    # Name-keyed records that name the player as their setter go too; others stay.
    put(client, alpha, "warps", "base", {"x": 1, "by_uuid": uid.upper(), "by_name": "Alex"})
    put(client, alpha, "warps", "spawn", {"x": 2, "by_uuid": OTHER["uuid"]})
    # Values that are not JSON objects with a string by_uuid must not break the delete.
    with db._connect() as conn:
        tenant = conn.execute("SELECT tenant_id FROM link_shared LIMIT 1").fetchone()[0]
        for key, raw in [("raw", "not json"), ("scalar", "5")]:
            conn.execute(
                "INSERT INTO link_shared (tenant_id, namespace, key, value, version, updated_at)"
                " VALUES (?, 'warps', ?, ?, 1, '2026-01-01T00:00:00+00:00')",
                (tenant, key, raw),
            )
    put(client, alpha, "warps", "numeric", {"by_uuid": 7})
    # Keys are stored as the client sent them, so an upper-case UUID key must go too.
    put(client, alpha, "homes", f"{uid.upper()}:bed", {"a": 1})
    post(client, "chat", alpha, player=PLAYER, text="mine")
    post(client, "chat", alpha, player=OTHER, text="theirs")
    post(
        client,
        "events",
        alpha,
        events=[{"kind": "join", "player": PLAYER}, {"kind": "join", "player": OTHER}],
    )
    bobs = create(
        client,
        jobs,
        name="gamma",
        headers=BOB,
        server_type="arbor",
        link_enabled=True,
        shared_enabled=True,
    )
    put(client, bobs, "profiles", uid, {"b": 1})
    resp = client.delete(f"/v1/link/players/{uid.upper()}", headers=ALICE)
    assert resp.status_code == 200
    assert resp.json() == {"v": 1, "deleted": {"shared": 5, "chat": 1, "events": 1}}
    keys = [
        k["key"]
        for ns in ("homes", "warps", "profiles")
        for k in client.get(f"/v1/link/shared/{ns}", headers=auth(alpha)).json()["keys"]
    ]
    assert sorted(keys) == sorted([OTHER["uuid"], uid + "x", "spawn", "raw", "scalar", "numeric"])
    assert [m["text"] for m in db.link_chat_after("alice", 0)] == ["theirs"]
    assert [e["player"]["uuid"] for e in db.recent_link_events("alpha")] == [OTHER["uuid"]]
    assert client.get(f"/v1/link/shared/profiles/{uid}", headers=auth(bobs)).status_code == 200
    again = client.delete(f"/v1/link/players/{uid}", headers=ALICE).json()
    assert again["deleted"] == {"shared": 0, "chat": 0, "events": 0}


def test_deleting_a_player_needs_the_tenants_own_token_and_a_uuid(client, alpha):
    uid = PLAYER["uuid"]
    for headers in ({}, {"Authorization": "Bearer nope"}, auth(alpha)):  # not the server token
        resp = client.delete(f"/v1/link/players/{uid}", headers=headers)
        assert resp.status_code == 401 and resp.json()["error"] == "unauthorized"
    assert client.delete("/v1/link/players/nope", headers=ALICE).status_code == 400


def test_deleting_a_player_works_with_sharing_switched_off_and_keeps_the_opt_out(client, alpha, db):
    privacy(client, alpha, PLAYER["uuid"], opt_out=True)
    client.put(
        "/api/v1/servers/alpha/link",
        json={"shared_enabled": False, "link_enabled": False},
        headers=ALICE,
    )
    assert client.delete(f"/v1/link/players/{PLAYER['uuid']}", headers=ALICE).status_code == 200
    assert db.is_opted_out("alice", PLAYER["uuid"])


# --- retention ----


def test_retention_prunes_status_events_and_chat_on_their_own_clocks(client, alpha, db):
    link = client.app.state.link
    now = link.clock()
    post(client, "status", alpha, players_online=1)
    post(client, "signal", alpha, kind="saved")
    post(client, "events", alpha, events=[{"kind": "join", "player": PLAYER}])
    post(client, "chat", alpha, player=PLAYER, text="hi")
    put(client, alpha, "homes", "k", {})
    assert link.prune(now + timedelta(hours=23)) == {
        "status": 0,
        "signals": 0,
        "events": 0,
        "chat": 0,
    }
    assert link.prune(now + timedelta(hours=25)) == {
        "status": 1,
        "signals": 1,
        "events": 0,
        "chat": 1,
    }
    assert db.latest_link_status("alpha") is None and db.recent_link_signals("alpha") == []
    assert len(db.recent_link_events("alpha")) == 1
    assert link.prune(now + timedelta(days=29)) == {
        "status": 0,
        "signals": 0,
        "events": 0,
        "chat": 0,
    }
    assert link.prune(now + timedelta(days=31))["events"] == 1
    assert db.get_shared("alice", "homes", "k")["version"] == 1  # shared data is kept


def test_a_pruned_chat_cursor_never_goes_back(client, alpha, db):
    post(client, "chat", alpha, player=PLAYER, text="a")
    post(client, "chat", alpha, player=PLAYER, text="b")
    client.app.state.link.prune(datetime.now(UTC) + timedelta(days=2))
    assert client.get("/v1/link/chat", headers=auth(alpha)).json()["cursor"] == "2"
    post(client, "chat", alpha, player=PLAYER, text="c")
    assert [
        m["cursor"]
        for m in client.get("/v1/link/chat?after=2&wait=0", headers=auth(alpha)).json()["messages"]
    ] == ["3"]


def test_retention_windows_follow_the_settings(make_client, arbor_settings, jobs, db):
    c = make_client(
        replace(
            arbor_settings,
            link_status_retention_hours=1,
            link_event_retention_days=1,
            link_chat_retention_hours=2,
        )
    )
    made = create(c, jobs, server_type="arbor", link_enabled=True, shared_enabled=True)
    post(c, "status", made, players_online=1)
    post(c, "chat", made, player=PLAYER, text="hi")
    now = c.app.state.link.clock()
    assert c.app.state.link.prune(now + timedelta(minutes=90)) == {
        "status": 1,
        "signals": 0,
        "events": 0,
        "chat": 0,
    }
    assert c.app.state.link.prune(now + timedelta(hours=3))["chat"] == 1


def test_the_cleanup_job_prunes_on_its_own(client, alpha, db):
    post(client, "status", alpha, players_online=1)
    link = client.app.state.link
    link.clock = lambda: datetime.now(UTC) + timedelta(days=2)
    stop = link.start_cleanup(0.05)
    try:
        for _ in range(100):
            if db.latest_link_status("alpha") is None:
                break
            time.sleep(0.05)
        assert db.latest_link_status("alpha") is None
    finally:
        stop.set()


def test_the_cleanup_job_survives_a_failed_run(client, alpha, caplog):
    link = client.app.state.link
    calls = []

    def boom(now=None):
        calls.append(1)
        raise RuntimeError("disk")

    link.prune = boom
    with caplog.at_level(logging.ERROR):
        stop = link.start_cleanup(0.02)
        time.sleep(0.2)
        stop.set()
    assert len(calls) >= 2 and "pruning dsh-link history failed" in caplog.text


def test_deleting_the_last_arbor_server_takes_the_tenants_shared_data(client, jobs, alpha, db):
    beta = create(
        client, jobs, name="beta", server_type="arbor", link_enabled=True, shared_enabled=True
    )
    put(client, alpha, "homes", "k", {})
    post(client, "events", alpha, events=[{"kind": "join", "player": PLAYER}])
    post(client, "chat", alpha, player=PLAYER, text="hi")
    privacy(client, alpha, PLAYER["uuid"], opt_out=True)
    client.delete("/api/v1/servers/alpha?force=true", headers=ALICE)
    jobs.run()
    assert db.recent_link_events("alpha") == [] and db.get_link_hello("alpha") is None
    assert db.get_shared("alice", "homes", "k") is not None  # beta still shares it
    client.delete("/api/v1/servers/beta?force=true", headers=ALICE)
    jobs.run()
    assert db.get_shared("alice", "homes", "k") is None
    assert not db.is_opted_out("alice", PLAYER["uuid"])
    assert client.get("/v1/link/shared/homes", headers=auth(beta)).status_code == 401


# --- the mod catalogue ----


CATALOGUE = [
    {"id": "homes", "name": "Homes", "description": "Set homes.", "version": "0.1.0",
     "url": "https://example.com/homes-0.1.0.jar", "sha256": SHA, "requires_arbor": ">=0.3",
     "game_version": "26.3"},
    {"id": "warps", "name": "Warps", "version": "0.2.0", "url": "https://example.com/warps.jar",
     "sha256": "cd" * 32, "game_version": "26.3"},
    {"id": "old", "name": "Old", "version": "1.0", "url": "https://example.com/old.jar",
     "sha256": "ef" * 32, "game_version": "26.2"},
    {"id": "bad", "name": "Bad", "version": "1", "url": "http://example.com/bad.jar", "sha256": SHA},  # noqa: E501
    {"id": "nover", "name": "No version", "url": "https://example.com/n.jar", "sha256": SHA},
    "junk",
]  # fmt: skip


@pytest.fixture
def mods_client(db, cluster, resolver, jobs, catalog, arbor_settings):
    from dsh_api.arbor import ArborCatalogue

    box = {"entries": CATALOGUE}
    app = create_app(
        arbor_settings, db=db, cluster=cluster,
        validator=FakeValidator({"alice-token": "alice", "bob-token": "bob"}),
        uuids=resolver, jobs=jobs, catalog=catalog,
        arbor_catalogue=ArborCatalogue("https://example.com/catalogue.json", fetch=lambda url: box["entries"]),  # noqa: E501
    )  # fmt: skip
    return TestClient(app), box


def test_the_catalogue_lists_the_usable_entries_with_every_field(mods_client):
    c, _ = mods_client
    entries = c.get("/v1/arbor/catalogue").json()  # no token needed
    assert [e["id"] for e in entries] == ["homes", "warps", "old"]
    assert entries[0] == CATALOGUE[0]
    assert entries[1]["description"] == "" and entries[1]["requires_arbor"] is None


def test_an_entry_with_an_unparseable_host_does_not_take_the_catalogue_down():
    broken = {**CATALOGUE[0], "id": "broken", "url": "https://ex\u2100mple.com/m.jar"}
    assert [e["id"] for e in clean_catalogue([broken, *CATALOGUE[:2]])] == ["homes", "warps"]


def test_the_catalogue_is_cached_and_survives_a_failed_refresh():
    from dsh_api.arbor import ArborCatalogue, CatalogueUnavailable

    clock = Ticker()
    state = {"calls": 0, "fail": False, "data": CATALOGUE[:1]}

    def fetch(url):
        state["calls"] += 1
        if state["fail"]:
            raise OSError("down")
        return state["data"]

    cat = ArborCatalogue("https://x/c.json", ttl=600, fetch=fetch, clock=clock)
    assert len(cat.entries()) == 1 and len(cat.entries()) == 1 and state["calls"] == 1
    state["data"] = CATALOGUE[:2]
    clock.now += 601
    assert len(cat.entries()) == 2 and state["calls"] == 2
    state["fail"] = True
    clock.now += 601
    assert len(cat.entries()) == 2  # the last good copy
    fresh = ArborCatalogue("https://x/c.json", fetch=fetch, clock=clock)
    with pytest.raises(CatalogueUnavailable):
        fresh.entries()
    with pytest.raises(CatalogueUnavailable):
        ArborCatalogue("").entries()
    with pytest.raises(CatalogueUnavailable):
        ArborCatalogue("https://x", fetch=lambda url: {"not": "a list"}).entries()


def test_the_catalogue_is_503_when_unset_or_unreadable(make_client, arbor_settings):
    c = make_client(arbor_settings, catalogue=None)  # no DSH_ARBOR_CATALOGUE_URL
    assert c.get("/v1/arbor/catalogue").status_code == 503
    assert c.put("/api/v1/servers/alpha/mods/homes", headers=ALICE).status_code in (404, 503)


def test_selecting_a_mod_pins_its_release_and_writes_the_configmap(mods_client, jobs, cluster, db):
    c, box = mods_client
    create(c, jobs, server_type="arbor")
    resp = c.put("/api/v1/servers/alpha/mods/homes", headers=ALICE)
    assert resp.status_code == 200 and resp.json()["applies"] == "next_start"
    assert resp.json()["mods"] == [
        {"id": "homes", "url": CATALOGUE[0]["url"], "sha256": SHA, "version": "0.1.0"}
    ]
    saved = json.loads(cluster.mod_selections["alpha"])
    assert saved == {"version": 1, "mods": resp.json()["mods"]}
    box["entries"] = [{**CATALOGUE[0], "version": "0.2.0", "sha256": "99" * 32}, *CATALOGUE[1:]]
    # a newer catalogue does not move what is pinned
    again = c.put("/api/v1/servers/alpha/mods/homes", headers=ALICE)
    assert again.json()["mods"][0]["version"] == "0.1.0"
    assert c.get("/api/v1/servers/alpha/mods", headers=ALICE).json()["mods"] == again.json()["mods"]
    assert (
        c.put("/api/v1/servers/alpha/mods/warps", headers=ALICE).json()["mods"][1]["id"] == "warps"
    )
    assert [m["id"] for m in db.get_server("alpha").arbor_mods] == ["homes", "warps"]


def test_mod_selection_errors(mods_client, jobs, cluster):
    c, _ = mods_client
    create(c, jobs, server_type="arbor")
    assert c.put("/api/v1/servers/alpha/mods/nope", headers=ALICE).status_code == 404
    assert c.put("/api/v1/servers/alpha/mods/bad", headers=ALICE).status_code == 404  # left out
    wrong = c.put("/api/v1/servers/alpha/mods/old", headers=ALICE)
    assert wrong.status_code == 422 and "26.2" in wrong.json()["detail"]
    assert c.put("/api/v1/servers/alpha/mods/homes", headers=BOB).status_code == 404
    assert c.put("/api/v1/servers/alpha/mods/homes").status_code == 401
    assert (
        c.delete("/api/v1/servers/alpha/mods/homes", headers=ALICE).status_code == 404
    )  # not selected
    assert cluster.mod_selections == {}
    create(c, jobs, name="beta", headers=BOB)  # Spigot
    assert c.put("/api/v1/servers/beta/mods/homes", headers=BOB).status_code == 404
    assert c.get("/api/v1/servers/beta/mods", headers=BOB).status_code == 404
    assert c.delete("/api/v1/servers/beta/mods/homes", headers=BOB).status_code == 404


def test_a_mod_can_be_removed_and_nothing_changes_while_creating(mods_client, jobs, cluster):
    c, _ = mods_client
    create(c, jobs, server_type="arbor", arbor_mods=[MOD], run=False)
    assert c.put("/api/v1/servers/alpha/mods/warps", headers=ALICE).status_code == 409
    assert c.delete("/api/v1/servers/alpha/mods/homes", headers=ALICE).status_code == 409
    jobs.run()
    out = c.delete("/api/v1/servers/alpha/mods/homes", headers=ALICE)
    assert out.status_code == 200 and out.json()["mods"] == []
    assert json.loads(cluster.mod_selections["alpha"])["mods"] == []
    assert c.get("/api/v1/servers/alpha", headers=ALICE).json()["arbor_mods"] == []


# --- migration ----


def test_a_database_from_before_arbor_is_migrated_and_its_rows_stay_spigot(tmp_path):
    path = tmp_path / "old.db"
    with sqlite3.connect(path) as conn:
        conn.executescript(OLD_SCHEMA)
        conn.execute("INSERT INTO tenants (id, created_at) VALUES ('alice', 'x')")
        conn.execute(
            "INSERT INTO servers (name, tenant_id, hostname, motd, operator_username, created_at,"
            " status) VALUES ('old', 'alice', 'h', 'm', NULL, 'x', 'ready')"
        )
        conn.execute(
            "INSERT INTO server_plugins VALUES ('old', 's', 't', 'f', 'u', '[]', 'default', 'x')"
        )
        columns = {r[1] for r in conn.execute("PRAGMA table_info(servers)")}
        assert "server_type" not in columns
    db = Database(str(path))
    row = db.get_server("old")
    assert (row.server_type, row.game_version) == ("spigot", "26.2")
    assert (row.link_enabled, row.shared_enabled, row.arbor_mods) == (False, False, ())
    assert row.link_token_hash is None and row.events_webhook_url is None
    assert db.server_by_link_token_hash("anything") is None
    assert len(db.selected_plugins("old")) == 1  # nothing else was touched
    # A migrated database takes an Arbor server, and opening it again changes nothing.
    made = db.reserve_server(
        "new", "alice", "h", "m", None, 5, server_type="arbor", link_token_hash="abc"
    )
    assert (made.server_type, made.game_version) == ("arbor", "26.3")
    again = Database(str(path))
    assert [s.name for s in again.list_servers("alice")] == ["new", "old"]
    with sqlite3.connect(path) as conn:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        indexes = {
            r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'index'")
        }
    assert {
        "link_hello",
        "link_status",
        "link_signals",
        "link_events",
        "link_shared",
        "link_chat",
        "link_privacy",
    } <= tables
    assert "servers_link_token" in indexes


def test_an_unknown_server_type_cannot_be_reserved(db):
    db.ensure_tenant("alice")
    with pytest.raises(ValueError):
        db.reserve_server("x", "alice", "h", "m", None, 1, server_type="forge")


def test_tokens_are_random_and_hashed_with_sha256():
    a, b = generate_link_token(), generate_link_token()
    assert a != b and hash_link_token(a) != hash_link_token(b)
    assert len(hash_link_token(a)) == 64


# --- create pins mods to the catalogue (a direct API caller cannot install other jars) ----


@pytest.mark.parametrize(
    "mod",
    [
        {**MOD, "id": "unknown"},
        {**MOD, "sha256": "cd" * 32},
        {**MOD, "url": "https://evil.example.com/homes-0.1.0.jar"},
        {"id": "old", "url": "https://example.com/old.jar", "sha256": "ef" * 32},
    ],
    ids=["unknown-id", "other-sha", "other-url", "wrong-game-version"],
)
def test_create_refuses_mods_that_are_not_exactly_a_catalogue_release(client, cluster, mod):
    resp = client.post(
        "/api/v1/servers",
        json={"name": "alpha", "server_type": "arbor", "arbor_mods": [mod]},
        headers=ALICE,
    )
    assert resp.status_code == 422 and cluster.releases == {}


def test_create_with_mods_needs_a_readable_catalogue(
    db, cluster, resolver, jobs, catalog, arbor_settings
):
    from dsh_api.arbor import CatalogueUnavailable

    def broken(url):
        raise CatalogueUnavailable("catalogue down")

    app = create_app(
        arbor_settings, db=db, cluster=cluster,
        validator=FakeValidator({"alice-token": "alice"}), uuids=resolver, jobs=jobs,
        catalog=catalog, arbor_catalogue=ArborCatalogue("https://x/c.json", fetch=broken),
    )  # fmt: skip
    resp = TestClient(app).post(
        "/api/v1/servers",
        json={"name": "alpha", "server_type": "arbor", "arbor_mods": [MOD]},
        headers=ALICE,
    )
    assert resp.status_code == 503 and cluster.releases == {}
