from __future__ import annotations

import sys
from types import SimpleNamespace

from screener_bot import turso

# conftest stubs ``turso._load_env_file`` so no test reads a real .env; keep
# the real parser to test it directly.
_REAL_LOAD_ENV_FILE = turso._load_env_file


def _clear_env(monkeypatch) -> None:
    monkeypatch.delenv("TURSO_DATABASE_URL", raising=False)
    monkeypatch.delenv("TURSO_AUTH_TOKEN", raising=False)


def test_load_env_file_parses_values(tmp_path) -> None:
    env = tmp_path / ".env"
    env.write_text(
        "# comment\n\nNO_EQUALS\nTURSO_DATABASE_URL=\"libsql://db\"\nTOKEN='abc'\n"
    )
    assert _REAL_LOAD_ENV_FILE(env) == {
        "TURSO_DATABASE_URL": "libsql://db",
        "TOKEN": "abc",
    }


def test_load_env_file_missing_returns_empty(tmp_path) -> None:
    assert _REAL_LOAD_ENV_FILE(tmp_path / "missing") == {}


def test_database_url_rewrites_libsql_scheme(monkeypatch) -> None:
    monkeypatch.setenv("TURSO_DATABASE_URL", "libsql://db.turso.io")
    assert turso._database_url() == "https://db.turso.io"
    monkeypatch.setenv("TURSO_DATABASE_URL", "https://db.turso.io")
    assert turso._database_url() == "https://db.turso.io"


def test_env_value_falls_back_to_env_file(monkeypatch, tmp_path) -> None:
    _clear_env(monkeypatch)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(turso, "_load_env_file", _REAL_LOAD_ENV_FILE)
    (tmp_path / ".env").write_text("TURSO_AUTH_TOKEN=from-file\n")
    assert turso._env_value("TURSO_AUTH_TOKEN") == "from-file"


def test_connect_without_credentials_returns_none(monkeypatch, tmp_path) -> None:
    _clear_env(monkeypatch)
    monkeypatch.chdir(tmp_path)
    assert turso.connect() is None


def test_connect_creates_client(monkeypatch, tmp_path) -> None:
    _clear_env(monkeypatch)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("TURSO_DATABASE_URL", "libsql://db.turso.io")
    monkeypatch.setenv("TURSO_AUTH_TOKEN", "secret")
    calls: list[tuple[str, str]] = []

    def create_client_sync(url, auth_token):
        calls.append((url, auth_token))
        return "client"

    monkeypatch.setitem(
        sys.modules,
        "libsql_client",
        SimpleNamespace(create_client_sync=create_client_sync),
    )
    assert turso.connect() == "client"
    assert calls == [("https://db.turso.io", "secret")]
