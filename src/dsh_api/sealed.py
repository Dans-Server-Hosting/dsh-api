"""Tenant secrets at rest (for now, the dsh-link events webhook).

A sealed value is ``enc1:`` plus a Fernet token (AES-128-CBC with an
HMAC-SHA256 tag). The Fernet key is derived from the configured secret, so
the deployment needs no new secret: ``DSH_SECRET_KEY`` if set, else the JWT
secret, the same fallback the export links use.

Changing the key makes the old values unreadable. They read as "not set" and
log a warning, so dsh-link keeps working and only stops posting to Discord
until the tenant enters the webhook again. Nothing is lost that the tenant
can't put back, and nothing is ever posted to the wrong place.
"""

from __future__ import annotations

import base64
import hashlib
import logging

from cryptography.fernet import Fernet, InvalidToken

log = logging.getLogger(__name__)

SEALED_PREFIX = "enc1:"
_KEY_CONTEXT = b"dsh-api tenant secrets v1\0"


class SecretBox:
    def __init__(self, secret: str) -> None:
        if not secret:
            raise ValueError("a SecretBox needs a non-empty secret")
        digest = hashlib.sha256(_KEY_CONTEXT + secret.encode()).digest()
        self._fernet = Fernet(base64.urlsafe_b64encode(digest))

    def seal(self, value: str) -> str:
        return SEALED_PREFIX + self._fernet.encrypt(value.encode()).decode()

    def open(self, sealed: str) -> str | None:
        try:
            return self._fernet.decrypt(sealed[len(SEALED_PREFIX) :].encode()).decode()
        except InvalidToken:
            return None


def seal_secret(box: SecretBox | None, value: str | None) -> str | None:
    """What goes in the database: sealed with a key, as is without one."""
    if value is None or box is None:
        return value
    return box.seal(value)


def open_secret(box: SecretBox | None, stored: str | None) -> str | None:
    """The plain value, or None when it can't be read (no key, or another key)."""
    if stored is None or not stored.startswith(SEALED_PREFIX):
        return stored
    if box is None:
        log.warning("a sealed tenant secret is stored but no key is set; treating it as unset")
        return None
    value = box.open(stored)
    if value is None:
        log.warning("a sealed tenant secret does not open with this key; treating it as unset")
    return value
