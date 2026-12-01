"""Write-ahead buffer on the Protectli. Every batch is saved here first,
then sent. If the internet drops, readings wait here and replay in order.

Batches the portal refuses outright (4xx) move to `rejected` so the next batch can go (G3).
Over BUFFER_MAX_MB the oldest pending batches are dropped, newest kept (G7)."""
import json
import os
import sqlite3

KEEP_REJECTED = 100   # newest rejected batches kept for a look; older ones go


class Buffer:
    def __init__(self, path: str):
        self.path = path
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("CREATE TABLE IF NOT EXISTS pending (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
        self.db.execute("""CREATE TABLE IF NOT EXISTS rejected (id INTEGER PRIMARY KEY, payload TEXT NOT NULL,
                           error TEXT NOT NULL, at TEXT NOT NULL DEFAULT (datetime('now')))""")
        self.db.execute("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT NOT NULL)")
        self.db.commit()

    def add(self, readings: list[dict]) -> None:
        self.db.execute("INSERT INTO pending (payload) VALUES (?)", (json.dumps(readings),))
        self.db.commit()

    def oldest(self, limit: int = 20) -> list[tuple[int, list[dict]]]:
        rows = self.db.execute("SELECT id, payload FROM pending ORDER BY id LIMIT ?", (limit,)).fetchall()
        return [(i, json.loads(p)) for i, p in rows]

    def done(self, row_id: int) -> None:
        self.db.execute("DELETE FROM pending WHERE id=?", (row_id,))
        self.db.commit()

    def count(self) -> int:
        return self.db.execute("SELECT count(*) FROM pending").fetchone()[0]

    # --- rejected: the portal said no to the whole batch (bad request), so it must not block the queue ---
    def reject(self, row_id: int, error: str) -> None:
        self.db.execute("INSERT INTO rejected (payload, error) SELECT payload, ? FROM pending WHERE id=?", (error, row_id))
        self.db.execute("DELETE FROM pending WHERE id=?", (row_id,))
        self.db.execute("DELETE FROM rejected WHERE id NOT IN (SELECT id FROM rejected ORDER BY id DESC LIMIT ?)", (KEEP_REJECTED,))
        self.db.commit()

    def rejected(self) -> list[tuple[int, list[dict], str]]:
        rows = self.db.execute("SELECT id, payload, error FROM rejected ORDER BY id").fetchall()
        return [(i, json.loads(p), e) for i, p, e in rows]

    # --- size cap ---
    def size_bytes(self) -> int:
        """The buffer on disk: the database file plus its write-ahead log."""
        return sum(os.path.getsize(p) for p in (self.path, self.path + "-wal") if os.path.exists(p))

    def payload_bytes(self) -> int:
        return self.db.execute("SELECT coalesce(sum(length(payload)), 0) FROM pending").fetchone()[0]

    def trim(self, max_bytes: int | None) -> int:
        """Over max_bytes on disk: drop the oldest pending batches until the pending data fits in 60 % of
        it (SQLite adds about a third on top of the payload), then give the space back to the OS.
        Returns how many batches were dropped."""
        if not max_bytes or self.size_bytes() <= max_bytes:
            return 0
        target = max_bytes * 0.6
        dropped = 0
        while self.payload_bytes() > target:
            row = self.db.execute("SELECT id FROM pending ORDER BY id LIMIT 1").fetchone()
            if row is None:
                break
            self.db.execute("DELETE FROM pending WHERE id=?", (row[0],))
            dropped += 1
        self.db.commit()
        self.db.execute("VACUUM")                          # compact copy, written through the WAL...
        self.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")  # ...then folded in and the WAL emptied
        return dropped

    # allowlist cache, so the agent still records after a reboot with no internet
    def save_allowlist(self, entities: set[str]) -> None:
        self.db.execute("INSERT OR REPLACE INTO kv VALUES ('allowlist', ?)", (json.dumps(sorted(entities)),))
        self.db.commit()

    def load_allowlist(self) -> set[str]:
        row = self.db.execute("SELECT v FROM kv WHERE k='allowlist'").fetchone()
        return set(json.loads(row[0])) if row else set()
