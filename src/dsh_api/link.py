"""The dsh-link API (RFC 0045): what the companion mod inside an Arbor server
tells the platform, and what the tenant's servers share with each other.

The mod authenticates with its server's link token (``Authorization: Bearer``);
the token identifies the tenant and the server. Everything is scoped to that
tenant. Routes exist only while ``DSH_ARBOR`` is on. Errors on ``/v1/link`` are
``{"v": 1, "error": <code>, "message": <text>}``.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import re
import threading
import time
import urllib.request
import uuid as uuidlib
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Protocol

from fastapi import APIRouter, Header, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, field_validator
from starlette.concurrency import run_in_threadpool

from dsh_api.arbor import hash_link_token
from dsh_api.auth import InvalidToken, bearer_token
from dsh_api.config import Settings
from dsh_api.db import Database, ServerRow, _iso, now_iso

log = logging.getLogger(__name__)

API_VERSION = 1
SHARED_VALUE_MAX_BYTES = 16 * 1024
SHARED_BODY_MAX_BYTES = SHARED_VALUE_MAX_BYTES + 1024
BODY_MAX_BYTES = 64 * 1024
BODY_MAX_DEPTH = 64  # nested lists and objects, the body itself included
INTEGER_MAX = 2**63 - 1  # the largest SQLite holds: no version or cursor is above it
CHAT_TEXT_MAX = 256
EVENT_DETAIL_MAX = 256
EVENTS_PER_REQUEST = 100
PLAYER_NAME_MAX = 32
LIST_LIMIT_DEFAULT = 100
LIST_LIMIT_MAX = 500
CHAT_BATCH = 100
CHAT_POLL_INTERVAL = 0.5

NAMESPACES = ("homes", "warps", "profiles")
NAMESPACE_MOD = re.compile(r"^mod:[a-z0-9][a-z0-9_.-]{0,63}$")
KEY_PATTERN = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
CURSOR_PATTERN = re.compile(r"^[0-9]{1,19}$")
EVENT_KINDS = ("join", "leave", "death", "advancement")
SIGNAL_KINDS = ("empty", "saved", "stopping")

# (tokens per second, burst) per server, from the contract's proposal.
RATE_RULES: dict[str, tuple[float, float]] = {
    "status": (0.1, 1),  # 1 per 10 s
    "events": (10.0, 100),  # events, not requests
    "shared": (20.0, 20),
}


class LinkError(Exception):
    def __init__(
        self, status: int, code: str, message: str, headers: dict[str, str] | None = None, **extra
    ) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.headers = headers or {}
        self.extra = extra

    def response(self) -> JSONResponse:
        body = {"v": API_VERSION, "error": self.code, "message": self.message, **self.extra}
        return JSONResponse(body, status_code=self.status, headers=self.headers)


def bad_request(message: str) -> LinkError:
    return LinkError(400, "bad_request", message)


# --- rate limits ----------------------------------------------------------------


class RateLimiter:
    """Token buckets per (server, bucket); in memory, so a restart forgives."""

    def __init__(
        self,
        rules: dict[str, tuple[float, float]] | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.rules = dict(rules or RATE_RULES)
        self.clock = clock
        self._buckets: dict[tuple[str, str], tuple[float, float]] = {}
        self._lock = threading.Lock()

    def take(self, server: str, bucket: str, cost: float = 1) -> int | None:
        """Spend ``cost`` tokens; None if allowed, else seconds until it would be."""
        rate, burst = self.rules[bucket]
        now = self.clock()
        with self._lock:
            tokens, at = self._buckets.get((server, bucket), (burst, now))
            tokens = min(burst, tokens + (now - at) * rate)
            if cost <= tokens:
                self._buckets[(server, bucket)] = (tokens - cost, now)
                return None
            self._buckets[(server, bucket)] = (tokens, now)
            return max(1, math.ceil((cost - tokens) / rate))

    def forget(self, server: str) -> None:
        with self._lock:
            for key in [k for k in self._buckets if k[0] == server]:
                del self._buckets[key]


# --- where events go ------------------------------------------------------------


class EventSink(Protocol):
    def emit(self, server: ServerRow, events: list[dict]) -> None:
        """Forward accepted events (``kind``, ``at``, ``player``, ``detail``)."""


def _post_json(url: str, payload: dict) -> None:
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json", "User-Agent": "dsh-api"},
    )
    with urllib.request.urlopen(request, timeout=5):  # noqa: S310 - the operator's webhook
        pass


class DiscordSink:
    """Posts events to one Discord webhook (a tenant's own, RFC 0045)."""

    def __init__(self, webhook_url: str, post: Callable[[str, dict], None] = _post_json) -> None:
        self.webhook_url = webhook_url
        self.post = post

    @staticmethod
    def format(server: str, event: dict) -> str:
        who = event["player"]["name"]
        detail = event.get("detail") or ""
        text = {
            "join": f"{who} joined",
            "leave": f"{who} left",
            "death": detail or f"{who} died",
            "advancement": f"{who} made the advancement {detail}".strip(),
        }[event["kind"]]
        return f"[{server}] {text}".replace("@", "@​")

    def emit(self, server: ServerRow, events: list[dict]) -> None:
        lines = "\n".join(self.format(server.name, e) for e in events)
        self.post(self.webhook_url, {"content": lines[:1900], "allowed_mentions": {"parse": []}})


class WebhookSink:
    """The default sink: each server's own Discord webhook, if its tenant set
    one (``events_webhook_url``). Without one, events are kept for the portal
    only; nothing is posted anywhere else."""

    def __init__(self, post: Callable[[str, dict], None] = _post_json) -> None:
        self.post = post

    def emit(self, server: ServerRow, events: list[dict]) -> None:
        if server.events_webhook_url:
            DiscordSink(server.events_webhook_url, self.post).emit(server, events)


WEBHOOK_PATTERN = re.compile(
    r"^https://(?:discord|discordapp)\.com/api/webhooks/\d{5,25}/[A-Za-z0-9_-]{16,128}$"
)


def validate_webhook(url: str) -> str:
    if not WEBHOOK_PATTERN.fullmatch(url):
        raise ValueError("expected a https://discord.com/api/webhooks/<id>/<token> URL")
    return url


def mask_webhook(url: str | None) -> dict:
    """What the tenant is shown of the secret: that one is set, and its id."""
    if not url:
        return {"set": False, "hint": None}
    webhook_id = url.rsplit("/", 2)[-2]
    return {"set": True, "hint": f"https://discord.com/api/webhooks/{webhook_id}/…"}


# --- parsing --------------------------------------------------------------------


def _too_deep(value: Any, levels: int = BODY_MAX_DEPTH) -> bool:
    if not isinstance(value, dict | list):
        return False
    items = value.values() if isinstance(value, dict) else value
    return levels == 0 or any(_too_deep(item, levels - 1) for item in items)


def parse_body(raw: bytes, limit: int = BODY_MAX_BYTES) -> dict:
    if len(raw) > limit:
        raise LinkError(413, "too_large", f"the body is larger than {limit} bytes")
    try:
        body = json.loads(raw or b"null")
        if _too_deep(body):
            raise bad_request(f"the body is nested deeper than {BODY_MAX_DEPTH} levels")
        # Python also reads NaN, infinities and unpaired surrogates, which are not
        # strict JSON: SQLite cannot store the last, and its json_valid refuses the
        # others, so deleting a player's data would miss a record holding one.
        json.dumps(body, allow_nan=False, ensure_ascii=False).encode()
    except (ValueError, RecursionError):
        raise bad_request("the body must be JSON") from None
    if not isinstance(body, dict):
        raise bad_request("the body must be a JSON object")
    if body.get("v") != API_VERSION:
        raise bad_request('the body must carry "v": 1')
    return body


def _int(body: dict, field: str, minimum: int = 0, required: bool = False) -> int | None:
    value = body.get(field)
    if value is None:
        if required:
            raise bad_request(f"{field} is required")
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise bad_request(f"{field} must be an integer >= {minimum}")
    return value


def _number(body: dict, field: str) -> float | None:
    value = body.get(field)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise bad_request(f"{field} must be a number")
    try:
        return float(value)
    except OverflowError:  # an integer past the largest float
        raise bad_request(f"{field} must be a number") from None


def _iso_time(value: Any, field: str, default_now: bool = False) -> str | None:
    if value is None:
        return now_iso() if default_now else None
    if not isinstance(value, str):
        raise bad_request(f"{field} must be an ISO-8601 time")
    try:
        at = datetime.fromisoformat(value)
        if at.tzinfo is None:
            at = at.replace(tzinfo=UTC)
        return _iso(at.astimezone(UTC))
    except (ValueError, OverflowError):  # OverflowError: outside years 1-9999 once in UTC
        raise bad_request(f"{field} must be an ISO-8601 time") from None


def _text(value: Any, field: str, limit: int, required: bool = True) -> str:
    if value is None and not required:
        return ""
    if not isinstance(value, str) or (required and not value.strip()):
        raise bad_request(f"{field} must be text")
    if len(value) > limit:
        raise LinkError(413, "too_large", f"{field} is longer than {limit} characters")
    return value


def parse_player(value: Any) -> dict:
    if not isinstance(value, dict):
        raise bad_request("player must be an object with uuid and name")
    try:
        player_uuid = str(uuidlib.UUID(str(value.get("uuid"))))
    except ValueError:
        raise bad_request("player.uuid must be a UUID") from None
    name = value.get("name")
    if not isinstance(name, str) or not name or len(name) > PLAYER_NAME_MAX:
        raise bad_request(f"player.name must be 1-{PLAYER_NAME_MAX} characters")
    return {"uuid": player_uuid, "name": name}


def parse_cursor(value: str) -> int:
    # Not str.isdigit(), which also accepts digits int() refuses ("²").
    if not CURSOR_PATTERN.fullmatch(value) or int(value) > INTEGER_MAX:
        raise bad_request("after must be a cursor from an earlier answer")
    return int(value)


def parse_uuid(value: str) -> str:
    try:
        return str(uuidlib.UUID(value))
    except ValueError:
        raise bad_request("the player id must be a UUID") from None


def key_player(key: str) -> str | None:
    """The player a shared key belongs to (``<uuid>`` or ``<uuid>:...``), if any."""
    try:
        return str(uuidlib.UUID(key.split(":", 1)[0]))
    except ValueError:
        return None


def check_namespace(namespace: str) -> str:
    if namespace in NAMESPACES or NAMESPACE_MOD.fullmatch(namespace):
        return namespace
    raise bad_request("namespace must be homes, warps, profiles or mod:<modid>")


def check_key(key: str) -> str:
    if not KEY_PATTERN.fullmatch(key):
        raise bad_request("key must be 1-128 letters, digits and . _ : -")
    return key


# --- the service ----------------------------------------------------------------


class LinkService:
    def __init__(
        self,
        settings: Settings,
        db: Database,
        sink: EventSink,
        limiter: RateLimiter,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.settings = settings
        self.db = db
        self.sink = sink
        self.limiter = limiter
        self.clock = clock

    # auth

    def authenticate(self, authorization: str | None) -> ServerRow:
        try:
            token = bearer_token(authorization)
        except InvalidToken as exc:
            raise LinkError(401, "unauthorized", str(exc), {"WWW-Authenticate": "Bearer"}) from None
        row = self.db.server_by_link_token_hash(hash_link_token(token))
        if row is None:
            raise LinkError(
                401, "unauthorized", "unknown link token", {"WWW-Authenticate": "Bearer"}
            )
        if row.status in ("deleting", "failed"):
            raise LinkError(403, "link_disabled", "this server is not running")
        if not row.link_enabled:
            raise LinkError(403, "link_disabled", "dsh-link is not enabled for this server")
        return row

    @staticmethod
    def require_shared(server: ServerRow) -> None:
        if not server.shared_enabled:
            raise LinkError(403, "shared_disabled", "shared data is not enabled for this server")

    def limit(self, server: ServerRow, bucket: str, cost: float = 1) -> None:
        wait = self.limiter.take(server.name, bucket, cost)
        if wait is not None:
            raise LinkError(
                429,
                "rate_limited",
                f"too many {bucket} requests; retry in {wait} s",
                {"Retry-After": str(wait)},
            )

    # hello / status / signal / events

    def hello(self, server: ServerRow, body: dict) -> dict:
        mods = body.get("mods") or []
        if not isinstance(mods, list):
            raise bad_request("mods must be a list")
        clean = [
            {"id": str(m.get("id"))[:64], "version": str(m.get("version", ""))[:64]}
            for m in mods[:200]
            if isinstance(m, dict) and m.get("id")
        ]
        self.db.put_link_hello(
            server.name,
            {
                "arbor_version": str(body.get("arbor_version") or "")[:64],
                "game_version": str(body.get("game_version") or "")[:32],
                "mods": clean,
            },
        )
        return {
            "v": API_VERSION,
            "server_id": server.name,
            "features": {"status": True, "events": True, "shared": server.shared_enabled},
            "poll_seconds": self.settings.link_poll_seconds,
        }

    def status(self, server: ServerRow, body: dict) -> None:
        self.limit(server, "status")
        data = {
            "players_online": _int(body, "players_online", required=True),
            "players_max": _int(body, "players_max"),
            "tps": _number(body, "tps"),
            "mspt": _number(body, "mspt"),
            "uptime_s": _int(body, "uptime_s"),
            "empty_since": _iso_time(body.get("empty_since"), "empty_since"),
            "last_save": _iso_time(body.get("last_save"), "last_save"),
        }
        # Only these fields are kept: the status carries no names or UUIDs.
        self.db.add_link_status(server.name, data)

    def signal(self, server: ServerRow, body: dict) -> None:
        kind = body.get("kind")
        if kind not in SIGNAL_KINDS:
            raise bad_request("kind must be empty, saved or stopping")
        self.db.add_link_signal(server.name, kind, _iso_time(body.get("at"), "at", True) or "")

    def events(self, server: ServerRow, body: dict) -> None:
        raw = body.get("events")
        if not isinstance(raw, list) or not raw:
            raise bad_request("events must be a non-empty list")
        if len(raw) > EVENTS_PER_REQUEST:
            raise LinkError(413, "too_large", f"at most {EVENTS_PER_REQUEST} events per request")
        events = []
        for item in raw:
            if not isinstance(item, dict) or item.get("kind") not in EVENT_KINDS:
                raise bad_request("event kind must be join, leave, death or advancement")
            events.append(
                {
                    "kind": item["kind"],
                    "at": _iso_time(item.get("at"), "at", True),
                    "player": parse_player(item.get("player")),
                    "detail": _text(item.get("detail"), "detail", EVENT_DETAIL_MAX, False),
                }
            )
        self.limit(server, "events", len(events))
        # Opted-out players are dropped here as well as in the mod.
        events = [
            e for e in events if not self.db.is_opted_out(server.tenant_id, e["player"]["uuid"])
        ]
        if not events:
            return
        self.db.add_link_events(server.tenant_id, server.name, events)
        try:
            self.sink.emit(server, events)
        except Exception:  # a broken feed never fails the mod's request
            log.exception("forwarding link events of %s failed", server.name)

    # shared data

    def shared_get(self, server: ServerRow, namespace: str, key: str) -> dict:
        self.require_shared(server)
        self.limit(server, "shared")
        found = self.db.get_shared(server.tenant_id, check_namespace(namespace), check_key(key))
        if found is None:
            raise LinkError(404, "not_found", "no such record")
        return {"v": API_VERSION, **found}

    def shared_put(self, server: ServerRow, namespace: str, key: str, body: dict) -> dict:
        self.require_shared(server)
        self.limit(server, "shared")
        namespace, key = check_namespace(namespace), check_key(key)
        value = body.get("value")
        if not isinstance(value, dict):
            raise bad_request("value must be a JSON object")
        text = json.dumps(value, separators=(",", ":"), ensure_ascii=False)
        if len(text.encode()) > SHARED_VALUE_MAX_BYTES:
            raise LinkError(
                413, "too_large", f"value is larger than {SHARED_VALUE_MAX_BYTES} bytes"
            )
        owner = key_player(key)
        if owner and self.db.is_opted_out(server.tenant_id, owner):
            raise LinkError(403, "opted_out", "this player has opted out of shared data")
        check = "if_version" in body
        if_version = body.get("if_version")
        if (
            check
            and if_version is not None
            and (
                isinstance(if_version, bool)
                or not isinstance(if_version, int)
                or not 1 <= if_version <= INTEGER_MAX
            )
        ):
            raise bad_request("if_version must be a positive integer or null")
        saved = self.db.put_shared(
            server.tenant_id, namespace, key, text, check_version=check, if_version=if_version
        )
        if saved is None:
            current = self.db.get_shared(server.tenant_id, namespace, key)
            raise LinkError(
                409,
                "version_conflict",
                "the record changed; read it and try again",
                current_version=current["version"] if current else None,
            )
        return {"v": API_VERSION, **saved}

    def shared_delete(self, server: ServerRow, namespace: str, key: str) -> None:
        self.require_shared(server)
        self.limit(server, "shared")
        self.db.delete_shared(server.tenant_id, check_namespace(namespace), check_key(key))

    def shared_list(
        self, server: ServerRow, namespace: str, prefix: str, limit: int | None
    ) -> dict:
        self.require_shared(server)
        self.limit(server, "shared")
        limit = LIST_LIMIT_DEFAULT if limit is None else max(1, min(limit, LIST_LIMIT_MAX))
        keys = self.db.list_shared(server.tenant_id, check_namespace(namespace), prefix, limit)
        return {"v": API_VERSION, "keys": keys}

    # chat

    def chat_post(self, server: ServerRow, body: dict) -> None:
        self.require_shared(server)
        self.limit(server, "shared")
        player = parse_player(body.get("player"))
        text = _text(body.get("text"), "text", CHAT_TEXT_MAX)
        if self.db.is_opted_out(server.tenant_id, player["uuid"]):
            return  # the relay skips opted-out players
        self.db.add_link_chat(server.tenant_id, server.name, player["uuid"], player["name"], text)

    def chat_read(self, server: ServerRow, after: int | None) -> dict:
        """Lines after the cursor, or the current cursor when there is none yet
        (a mod that has just started sees only what is said from now on)."""
        if after is None:
            cursor = self.db.link_chat_cursor(server.tenant_id)
            return {"v": API_VERSION, "messages": [], "cursor": str(cursor)}
        messages = self.db.link_chat_after(server.tenant_id, after, CHAT_BATCH)
        cursor = messages[-1]["cursor"] if messages else str(after)
        return {"v": API_VERSION, "messages": messages, "cursor": cursor}

    async def chat_poll(self, server: ServerRow, after: int | None, wait: float | None) -> dict:
        self.require_shared(server)
        self.limit(server, "shared")
        limit = self.settings.link_chat_wait_seconds
        deadline = time.monotonic() + max(0.0, limit if wait is None else min(wait, limit))
        while True:
            answer = await run_in_threadpool(self.chat_read, server, after)
            remaining = deadline - time.monotonic()
            if answer["messages"] or after is None or remaining <= 0:
                return answer
            await asyncio.sleep(min(CHAT_POLL_INTERVAL, remaining))

    # privacy

    def set_privacy(self, server: ServerRow, player_uuid: str, body: dict) -> None:
        opt_out = body.get("opt_out")
        if not isinstance(opt_out, bool):
            raise bad_request("opt_out must be true or false")
        self.limit(server, "shared")
        self.db.set_opt_out(server.tenant_id, player_uuid, opt_out)

    def get_privacy(self, server: ServerRow, player_uuid: str) -> dict:
        self.limit(server, "shared")
        return {"v": API_VERSION, "opt_out": self.db.is_opted_out(server.tenant_id, player_uuid)}

    def delete_player(self, tenant_id: str, player_uuid: str) -> dict:
        deleted = self.db.delete_player_data(tenant_id, player_uuid)
        return {"v": API_VERSION, "deleted": deleted}

    # retention

    def prune(self, now: datetime | None = None) -> dict[str, int]:
        now = now or self.clock()
        s = self.settings
        return self.db.prune_link(
            _iso(now - timedelta(hours=s.link_status_retention_hours)),
            _iso(now - timedelta(days=s.link_event_retention_days)),
            _iso(now - timedelta(hours=s.link_chat_retention_hours)),
        )

    def start_cleanup(self, interval_seconds: float) -> threading.Event:
        """Prune now and then every ``interval_seconds`` on a daemon thread;
        set the returned event to stop it."""
        stop = threading.Event()

        def loop() -> None:
            while not stop.is_set():
                try:
                    self.prune()
                except Exception:
                    log.exception("pruning dsh-link history failed")
                stop.wait(interval_seconds)

        threading.Thread(target=loop, name="dsh-link-prune", daemon=True).start()
        return stop

    # the tenant's own view (portal)

    def live(self, server: ServerRow) -> dict:
        status = self.db.latest_link_status(server.name)
        fresh = False
        if status is not None:
            seen = datetime.fromisoformat(status["at"])
            fresh = self.clock() - seen <= timedelta(seconds=3 * self.settings.link_poll_seconds)
        return {
            "server": server.name,
            "server_type": server.server_type,
            "game_version": server.game_version,
            "link_enabled": server.link_enabled,
            "shared_enabled": server.shared_enabled,
            "events_webhook": mask_webhook(server.events_webhook_url),
            "fresh": fresh,
            "hello": self.db.get_link_hello(server.name),
            "status": status,
            "signals": self.db.recent_link_signals(server.name, 10),
            "events": self.db.recent_link_events(server.name, 20),
        }


# --- routes ---------------------------------------------------------------------


Auth = Annotated[str | None, Header()]


class LinkToggles(BaseModel):
    link_enabled: bool | None = None
    shared_enabled: bool | None = None
    events_webhook_url: str | None = None
    """The tenant's Discord webhook for events; null or empty clears it."""

    @field_validator("events_webhook_url")
    @classmethod
    def _webhook(cls, value: str | None) -> str | None:
        return validate_webhook(value) if value else None


def build_link_router(link: LinkService, tenant_of: Callable[[str | None], str]) -> APIRouter:
    """``/v1/link`` for the mod, plus the player-deletion route the portal calls
    with the tenant's own UserAuth token."""
    router = APIRouter(prefix="/v1/link")

    async def body_of(request: Request, limit: int = BODY_MAX_BYTES) -> dict:
        return parse_body(await request.body(), limit)

    @router.post("/hello")
    async def hello(request: Request, authorization: Auth = None) -> dict:
        server = await run_in_threadpool(link.authenticate, authorization)
        return await run_in_threadpool(link.hello, server, await body_of(request))

    @router.post("/status", status_code=204)
    async def status(request: Request, authorization: Auth = None) -> Response:
        server = await run_in_threadpool(link.authenticate, authorization)
        await run_in_threadpool(link.status, server, await body_of(request))
        return Response(status_code=204)

    @router.post("/signal", status_code=204)
    async def signal(request: Request, authorization: Auth = None) -> Response:
        server = await run_in_threadpool(link.authenticate, authorization)
        await run_in_threadpool(link.signal, server, await body_of(request))
        return Response(status_code=204)

    @router.post("/events", status_code=204)
    async def events(request: Request, authorization: Auth = None) -> Response:
        server = await run_in_threadpool(link.authenticate, authorization)
        await run_in_threadpool(link.events, server, await body_of(request))
        return Response(status_code=204)

    @router.get("/shared/{namespace}")
    async def shared_list(
        namespace: str, authorization: Auth = None, prefix: str = "", limit: int | None = None
    ) -> dict:
        server = await run_in_threadpool(link.authenticate, authorization)
        return await run_in_threadpool(link.shared_list, server, namespace, prefix, limit)

    @router.get("/shared/{namespace}/{key}")
    async def shared_get(namespace: str, key: str, authorization: Auth = None) -> dict:
        server = await run_in_threadpool(link.authenticate, authorization)
        return await run_in_threadpool(link.shared_get, server, namespace, key)

    @router.put("/shared/{namespace}/{key}")
    async def shared_put(
        namespace: str, key: str, request: Request, authorization: Auth = None
    ) -> dict:
        server = await run_in_threadpool(link.authenticate, authorization)
        body = await body_of(request, SHARED_BODY_MAX_BYTES)
        return await run_in_threadpool(link.shared_put, server, namespace, key, body)

    @router.delete("/shared/{namespace}/{key}", status_code=204)
    async def shared_delete(namespace: str, key: str, authorization: Auth = None) -> Response:
        server = await run_in_threadpool(link.authenticate, authorization)
        await run_in_threadpool(link.shared_delete, server, namespace, key)
        return Response(status_code=204)

    @router.post("/chat", status_code=204)
    async def chat_post(request: Request, authorization: Auth = None) -> Response:
        server = await run_in_threadpool(link.authenticate, authorization)
        await run_in_threadpool(link.chat_post, server, await body_of(request))
        return Response(status_code=204)

    @router.get("/chat")
    async def chat_get(
        authorization: Auth = None, after: str | None = None, wait: float | None = None
    ) -> dict:
        server = await run_in_threadpool(link.authenticate, authorization)
        cursor = None if after is None else parse_cursor(after)
        return await link.chat_poll(server, cursor, wait)

    @router.put("/players/{player_uuid}/privacy", status_code=204)
    async def set_privacy(player_uuid: str, request: Request, authorization: Auth = None):
        server = await run_in_threadpool(link.authenticate, authorization)
        body = await body_of(request)
        await run_in_threadpool(link.set_privacy, server, parse_uuid(player_uuid), body)
        return Response(status_code=204)

    @router.get("/players/{player_uuid}/privacy")
    async def get_privacy(player_uuid: str, authorization: Auth = None) -> dict:
        server = await run_in_threadpool(link.authenticate, authorization)
        return await run_in_threadpool(link.get_privacy, server, parse_uuid(player_uuid))

    @router.delete("/players/{player_uuid}")
    async def delete_player(player_uuid: str, authorization: Auth = None) -> dict:
        try:
            tenant = tenant_of(authorization)
        except InvalidToken as exc:
            raise LinkError(401, "unauthorized", str(exc), {"WWW-Authenticate": "Bearer"}) from None
        return await run_in_threadpool(link.delete_player, tenant, parse_uuid(player_uuid))

    return router
