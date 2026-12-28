"""Spec 07 case 43 — store URL validation and normalisation."""

from __future__ import annotations

import pytest

from slowquery_detective.store_url import normalise_store_url


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("postgres://u:p@h/db", "postgresql+asyncpg://u:p@h/db"),
        ("postgresql://u:p@h:5432/db", "postgresql+asyncpg://u:p@h:5432/db"),
        ("postgresql+asyncpg://u:p@h/db", "postgresql+asyncpg://u:p@h/db"),
        (
            "postgresql://u:p@ep-x-pooler.neon.tech/db?sslmode=require&channel_binding=require",
            "postgresql+asyncpg://u:p@ep-x-pooler.neon.tech/db?ssl=require",
        ),
        (
            "postgresql+asyncpg://u:p@h/db?ssl=require&sslmode=verify-full",
            "postgresql+asyncpg://u:p@h/db?ssl=require",
        ),
        (
            "postgresql+psycopg://u:p@h/db?sslmode=require&channel_binding=require",
            "postgresql+psycopg://u:p@h/db?sslmode=require&channel_binding=require",
        ),
        ("POSTGRESQL://u:p@h/db", "postgresql+asyncpg://u:p@h/db"),
        ("postgresql:///db?host=/run/postgresql", "postgresql+asyncpg:///db?host=/run/postgresql"),
    ],
)
def test_43_normalises_postgres_urls(url: str, expected: str) -> None:
    assert normalise_store_url(url) == expected


@pytest.mark.parametrize(
    "url",
    [
        "",
        "   ",
        "mysql://u:p@h/db",
        "sqlite+aiosqlite:///x.db",
        "postgresql+psycopg2://u:p@h/db",
        "postgresql+pg8000://u:p@h/db",
        "not a url",
        "postgresql://",
    ],
)
def test_43_rejects_non_async_postgres_urls(url: str) -> None:
    with pytest.raises(ValueError):
        normalise_store_url(url)


@pytest.mark.parametrize(
    "url",
    [
        "postgresql://user:zqsecret",  # the host is forgotten, so this reads as a port
        "postgresql+psycopg://user:zqsecret",
        "postgresql://u:a@b:zqsecret@h/db",  # an @ that is not encoded
        "postgresql://u:zq\u2105secret@h/db",  # urlsplit refuses the character and quotes it all
        "postgresql://u:zqsecret@[h/db",
        "postgresql://u:zqsecret@h:port/db",
        "postgresql://u:zqsecret@h:70000/db",
    ],
)
def test_43_a_url_that_cannot_be_read_is_refused_without_a_word_of_it(url: str) -> None:
    with pytest.raises(ValueError, match="store_url") as info:
        normalise_store_url(url)
    assert "zq" not in str(info.value) + repr(info.value)
    assert info.value.__cause__ is None and info.value.__suppress_context__


def test_43_error_never_echoes_the_password() -> None:
    with pytest.raises(ValueError) as info:
        normalise_store_url("mysql://user:hunter2@h/db")
    assert "hunter2" not in str(info.value)
