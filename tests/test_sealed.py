"""Tenant secrets at rest: the events webhook is stored sealed when a key is set."""

import logging
import sqlite3

from dsh_api.config import Settings
from dsh_api.db import Database
from dsh_api.sealed import SEALED_PREFIX, SecretBox, open_secret, seal_secret

WEBHOOK = "https://discord.com/api/webhooks/123456789012345678/abcDEF_ghi-JKL0123456789xyz"


def _stored(path, name):
    with sqlite3.connect(path) as conn:
        return conn.execute(
            "SELECT events_webhook_url FROM servers WHERE name = ?", (name,)
        ).fetchone()[0]


def _server(db, name):
    assert db.reserve_server(name, f"t-{name}", "h", "m", None, 5, server_type="arbor")


def test_box_round_trip_and_fresh_ciphertext():
    box = SecretBox("k")
    one, two = box.seal(WEBHOOK), box.seal(WEBHOOK)
    assert one.startswith(SEALED_PREFIX) and WEBHOOK not in one
    assert one != two  # a fresh IV each time
    assert box.open(one) == box.open(two) == WEBHOOK


def test_helpers_pass_through_without_a_key_or_value():
    assert seal_secret(None, WEBHOOK) == WEBHOOK
    assert seal_secret(SecretBox("k"), None) is None
    assert open_secret(None, WEBHOOK) == WEBHOOK
    assert open_secret(SecretBox("k"), None) is None


def test_webhook_is_sealed_on_disk_and_plain_in_the_row(tmp_path):
    path = str(tmp_path / "db.sqlite")
    db = Database(path, "secret")
    _server(db, "alpha")
    db.set_events_webhook("alpha", WEBHOOK)
    assert _stored(path, "alpha").startswith(SEALED_PREFIX)
    assert WEBHOOK not in _stored(path, "alpha")
    assert db.get_server("alpha").events_webhook_url == WEBHOOK
    assert db.list_servers("t-alpha")[0].events_webhook_url == WEBHOOK
    db.set_events_webhook("alpha", None)
    assert _stored(path, "alpha") is None and db.get_server("alpha").events_webhook_url is None


def test_plain_rows_are_sealed_when_a_key_arrives(tmp_path):
    """The migration: a database written before encryption keeps its webhooks."""
    path = str(tmp_path / "db.sqlite")
    plain = Database(path)
    _server(plain, "alpha")
    _server(plain, "beta")
    plain.set_events_webhook("alpha", WEBHOOK)
    assert _stored(path, "alpha") == WEBHOOK  # no key: plain text, as before

    sealed = Database(path, "secret")
    first = _stored(path, "alpha")
    assert first.startswith(SEALED_PREFIX)
    assert sealed.get_server("alpha").events_webhook_url == WEBHOOK
    assert _stored(path, "beta") is None  # an unset webhook stays unset

    Database(path, "secret")  # opening again leaves sealed values alone
    assert _stored(path, "alpha") == first


def test_another_key_reads_as_unset_and_warns(tmp_path, caplog):
    path = str(tmp_path / "db.sqlite")
    db = Database(path, "old")
    _server(db, "alpha")
    db.set_events_webhook("alpha", WEBHOOK)
    with caplog.at_level(logging.WARNING, logger="dsh_api.sealed"):
        assert Database(path, "new").get_server("alpha").events_webhook_url is None
        assert Database(path).get_server("alpha").events_webhook_url is None
    assert len(caplog.records) == 2
    assert "discord" not in caplog.text  # the secret itself never reaches the log
    assert _stored(path, "alpha").startswith(SEALED_PREFIX)  # nothing overwritten
    assert Database(path, "old").get_server("alpha").events_webhook_url == WEBHOOK


def test_settings_read_the_key():
    assert Settings.from_env({"DSH_SECRET_KEY": "s"}).secret_key == "s"
    assert Settings.from_env({}).secret_key == ""


def test_a_corrupt_sealed_value_reads_as_unset(tmp_path, caplog):
    path = str(tmp_path / "db.sqlite")
    db = Database(path, "secret")
    _server(db, "alpha")
    with sqlite3.connect(path) as conn:
        conn.execute(
            "UPDATE servers SET events_webhook_url = ? WHERE name = 'alpha'",
            (SEALED_PREFIX + "garbage",),
        )
    with caplog.at_level(logging.WARNING, logger="dsh_api.sealed"):
        assert db.get_server("alpha").events_webhook_url is None
        assert (
            Database(path, "secret").get_server("alpha").events_webhook_url is None
        )  # start-up survives it
    assert _stored(path, "alpha") == SEALED_PREFIX + "garbage"


def _app(settings, db, cluster, **changes):
    from dataclasses import replace

    from dsh_api.auth import FakeValidator
    from dsh_api.main import create_app

    return create_app(
        replace(settings, **changes), db=db, cluster=cluster, validator=FakeValidator({})
    )


def test_warns_at_startup_when_no_key_is_available(caplog, settings, db, cluster):
    with caplog.at_level(logging.WARNING, logger="dsh_api.main"):
        _app(settings, db, cluster, secret_key="", jwt_secret="")
    assert "DSH_SECRET_KEY" in caplog.text


def test_no_warning_when_a_key_is_available(caplog, settings, db, cluster):
    with caplog.at_level(logging.WARNING, logger="dsh_api.main"):
        _app(settings, db, cluster, secret_key="k", jwt_secret="")
        _app(settings, db, cluster, secret_key="", jwt_secret="j")
    assert "DSH_SECRET_KEY" not in caplog.text
