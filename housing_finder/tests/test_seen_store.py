from housing_finder.storage.seen_store import SeenStore


def test_unseen_listing_is_not_seen(tmp_path):
    store = SeenStore(tmp_path / "seen.sqlite3")
    assert store.is_seen("abc123") is False
    store.close()


def test_marking_seen_persists_within_session(tmp_path):
    store = SeenStore(tmp_path / "seen.sqlite3")
    store.mark_seen("abc123")
    assert store.is_seen("abc123") is True
    store.close()


def test_marking_seen_persists_across_sessions(tmp_path):
    db_path = tmp_path / "seen.sqlite3"
    store = SeenStore(db_path)
    store.mark_seen("abc123")
    store.close()

    reopened = SeenStore(db_path)
    assert reopened.is_seen("abc123") is True
    reopened.close()


def test_marking_seen_twice_does_not_error(tmp_path):
    store = SeenStore(tmp_path / "seen.sqlite3")
    store.mark_seen("abc123")
    store.mark_seen("abc123")
    assert store.is_seen("abc123") is True
    store.close()


def test_creates_parent_directories(tmp_path):
    db_path = tmp_path / "nested" / "dir" / "seen.sqlite3"
    store = SeenStore(db_path)
    assert db_path.exists()
    store.close()
