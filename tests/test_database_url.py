import pytest

from bot.database import normalize_database_url


@pytest.mark.parametrize(
    "raw,expected",
    [
        ('"postgresql://user:pass@host.example/db?sslmode=require"',
         "postgresql://user:pass@host.example/db?sslmode=require"),
        ("'postgresql://user:pass@host.example/db?sslmode=require'",
         "postgresql://user:pass@host.example/db?sslmode=require"),
        ("  postgresql://user:pass@host.example/db?sslmode=require  ",
         "postgresql://user:pass@host.example/db?sslmode=require"),
        ("postgres://user:pass@host.example/db",
         "postgresql://user:pass@host.example/db"),
    ],
)
def test_normalize_database_url(raw, expected):
    assert normalize_database_url(raw) == expected


@pytest.mark.parametrize("raw", ["", "   ", '"not-a-url"', "postgresql://", "https://host/db"])
def test_reject_invalid_database_url_without_echoing_secret(raw):
    with pytest.raises(ValueError) as exc:
        normalize_database_url(raw)
    assert "DATABASE_URL" in str(exc.value)
    if raw:
        assert raw not in str(exc.value)
