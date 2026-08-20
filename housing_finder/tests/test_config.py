import pytest

from housing_finder.config import ALL_SOURCE_NAMES, Settings


def set_required_env(monkeypatch):
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "chat")


def test_defaults_to_all_sources(monkeypatch):
    set_required_env(monkeypatch)
    monkeypatch.delenv("ENABLED_SOURCES", raising=False)
    settings = Settings.from_env()
    assert settings.enabled_sources == ALL_SOURCE_NAMES


def test_parses_subset_of_sources(monkeypatch):
    set_required_env(monkeypatch)
    monkeypatch.setenv("ENABLED_SOURCES", "pararius, craigslist")
    settings = Settings.from_env()
    assert settings.enabled_sources == ["pararius", "craigslist"]


def test_rejects_unknown_source_name(monkeypatch):
    set_required_env(monkeypatch)
    monkeypatch.setenv("ENABLED_SOURCES", "pararius,not-a-real-site")
    with pytest.raises(RuntimeError):
        Settings.from_env()


def test_raises_without_telegram_credentials(monkeypatch):
    monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)
    monkeypatch.delenv("TELEGRAM_CHAT_ID", raising=False)
    with pytest.raises(RuntimeError):
        Settings.from_env()
