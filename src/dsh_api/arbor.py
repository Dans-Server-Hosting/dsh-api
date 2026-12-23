"""Arbor servers (RFC 0045): the mod selection and the per-server link token.

Everything here is used only while ``DSH_ARBOR`` is on.
"""

from __future__ import annotations

import hashlib
import re
import secrets
from collections.abc import Iterable
from urllib.parse import urlsplit

LINK_TOKEN_PREFIX = "dshl_"

MOD_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
MAX_MODS = 50
MAX_URL_LENGTH = 512


class InvalidMods(ValueError):
    """The mod list is malformed; the message is safe to show to the caller."""


class ArborNotConfigured(Exception):
    """An Arbor server was asked for but the agent pins are not configured."""


def generate_link_token() -> str:
    return LINK_TOKEN_PREFIX + secrets.token_urlsafe(32)


def hash_link_token(token: str) -> str:
    """Only this goes in the database; the token itself is shown once."""
    return hashlib.sha256(token.encode()).hexdigest()


def validate_mods(mods: Iterable[dict]) -> tuple[dict, ...]:
    """The normalised ``{id, url, sha256}`` list: https URLs that survive
    ``helm --set`` and OMCSI's ``URL|SHA256`` entries, 64-hex checksums (lower-cased),
    unique ids."""
    out: list[dict] = []
    seen: set[str] = set()
    for i, mod in enumerate(mods):
        if not isinstance(mod, dict):
            raise InvalidMods(f"mod {i}: expected an object with id, url and sha256")
        mod_id, url, sha = mod.get("id"), mod.get("url"), mod.get("sha256")
        if not isinstance(mod_id, str) or not MOD_ID_PATTERN.fullmatch(mod_id):
            raise InvalidMods(f"mod {i}: id must be 1-64 letters, digits, '_', '.' or '-'")
        if mod_id in seen:
            raise InvalidMods(f"mod {mod_id}: listed twice")
        seen.add(mod_id)
        if not isinstance(url, str) or len(url) > MAX_URL_LENGTH or not _https_url(url):
            raise InvalidMods(f"mod {mod_id}: url must be an https:// URL without spaces or , |")
        if not isinstance(sha, str) or not SHA256_PATTERN.fullmatch(sha.lower()):
            raise InvalidMods(f"mod {mod_id}: sha256 must be 64 hex digits")
        pinned = {"id": mod_id, "url": url, "sha256": sha.lower()}
        version = mod.get("version")
        if isinstance(version, str) and version and len(version) <= 64:
            pinned["version"] = version  # informational: the release chosen from the catalogue
        out.append(pinned)
    if len(out) > MAX_MODS:
        raise InvalidMods(f"at most {MAX_MODS} mods")
    return tuple(out)


def _https_url(url: str) -> bool:
    if any(c in url for c in ", |\\\"'{}[]") or not url.isprintable():
        return False
    try:
        parts = urlsplit(url)
    except ValueError:  # a host that normalises to one with a "/", "?", "#", "@" or ":" in it
        return False
    return parts.scheme == "https" and bool(parts.hostname)


# --- the mod catalogue (Arborworks/catalogue, catalogue.json) ------------------------


class CatalogueUnavailable(Exception):
    pass


class UnknownMod(Exception):
    def __init__(self, mod_id: str) -> None:
        super().__init__(mod_id)
        self.mod_id = mod_id


class ModNotSelected(Exception):
    pass


class WrongGameVersion(Exception):
    def __init__(self, mod_id: str, needs: str, have: str) -> None:
        super().__init__(f"{mod_id} is for game version {needs}, this server runs {have}")


def clean_catalogue(raw: object) -> list[dict]:
    """The usable entries of ``catalogue.json``; a malformed one is left out and
    the rest are served."""
    if not isinstance(raw, list):
        raise CatalogueUnavailable("the catalogue is not a list")
    out = []
    for item in raw:
        try:
            if not isinstance(item, dict):
                continue
            (pinned,) = validate_mods([item])
            version = item.get("version")
            name = item.get("name")
            if not (isinstance(version, str) and version and isinstance(name, str) and name):
                continue
            out.append(
                {
                    "id": pinned["id"],
                    "name": name,
                    "description": str(item.get("description") or ""),
                    "version": version,
                    "url": pinned["url"],
                    "sha256": pinned["sha256"],
                    "requires_arbor": item.get("requires_arbor"),
                    "game_version": item.get("game_version"),
                }
            )
        except InvalidMods:
            continue
    return out


def _fetch_json(url: str) -> object:
    import json
    import urllib.request

    request = urllib.request.Request(url, headers={"User-Agent": "dsh-api"})
    with urllib.request.urlopen(request, timeout=5) as response:  # noqa: S310
        return json.loads(response.read(1_048_576))


class ArborCatalogue:
    """Reads ``catalogue.json`` and caches it; a failed refresh serves the last
    good copy, and with none the route answers 503."""

    def __init__(self, url: str, ttl: float = 600, fetch=_fetch_json, clock=None) -> None:
        import time

        self.url = url
        self.ttl = ttl
        self.fetch = fetch
        self.clock = clock or time.monotonic
        self._cached: list[dict] | None = None
        self._at = 0.0

    def entries(self) -> list[dict]:
        if not self.url:
            raise CatalogueUnavailable("the Arbor catalogue is not configured")
        now = self.clock()
        if self._cached is not None and now - self._at < self.ttl:
            return self._cached
        try:
            self._cached = clean_catalogue(self.fetch(self.url))
            self._at = now
        except CatalogueUnavailable:
            raise
        except Exception as exc:
            if self._cached is None:
                raise CatalogueUnavailable(f"the Arbor catalogue cannot be read: {exc}") from None
        return self._cached  # type: ignore[return-value]


class FakeArborCatalogue:
    def __init__(self, entries: list[dict] | None = None) -> None:
        self._entries = entries or []

    def entries(self) -> list[dict]:
        return list(self._entries)


def pin_to_catalogue(
    mods: Iterable[dict], catalogue: Iterable[dict], game_version: str
) -> tuple[dict, ...]:
    """Keep only mods that are exactly a release in ``catalogue``: the same id, URL and
    SHA-256 as the catalogue entry, for ``game_version``. A caller cannot install a jar
    the catalogue does not list (the portal sends what it read from the catalogue, but
    the API is reachable directly). Raises ``InvalidMods`` naming the first mismatch."""
    by_id = {e["id"]: e for e in catalogue if isinstance(e, dict) and "id" in e}
    for mod in mods:
        entry = by_id.get(mod["id"])
        if entry is None:
            raise InvalidMods(f"{mod['id']} is not in the mod catalogue")
        if entry.get("url") != mod["url"] or str(entry.get("sha256", "")).lower() != mod["sha256"]:
            raise InvalidMods(f"{mod['id']} does not match the catalogue's pinned release")
        if entry.get("game_version") and entry["game_version"] != game_version:
            raise InvalidMods(
                f"{mod['id']} is for game version {entry['game_version']}, not {game_version}"
            )
    return tuple(mods)
