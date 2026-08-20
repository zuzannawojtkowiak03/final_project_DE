import sqlite3
from pathlib import Path
from typing import Union


class SeenStore:
    """Tracks which listing IDs have already triggered a notification.

    Backed by SQLite so state survives restarts of the polling loop.
    """

    def __init__(self, db_path: Union[str, Path]):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.db_path)
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS seen_listings ("
            "id TEXT PRIMARY KEY, seen_at TEXT NOT NULL DEFAULT (datetime('now')))"
        )
        self._conn.commit()

    def is_seen(self, listing_id: str) -> bool:
        cursor = self._conn.execute(
            "SELECT 1 FROM seen_listings WHERE id = ?", (listing_id,)
        )
        return cursor.fetchone() is not None

    def mark_seen(self, listing_id: str) -> None:
        self._conn.execute(
            "INSERT OR IGNORE INTO seen_listings (id) VALUES (?)", (listing_id,)
        )
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()
