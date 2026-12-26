"""
db.py — нормалізована SQLite-БД для PixGrabber Bot.

Схема:
  downloads        — основний запис про завантаження
  zip_parts        — частини ZIP-архіву
  archive_messages — Telegram-повідомлення з архівами
  image_messages   — Telegram-повідомлення з окремими фото
  preview_messages — Telegram-повідомлення з превʼю
  download_requests — збережені посилання до натискання кнопки завантаження
  authors          — ідентичності авторів окремо для кожного сервісу
  download_authors — автори завантаження, їхні ролі та джерело метаданих

Публічний API повністю сумісний зі старим (history як list[dict]),
тому bot.py потребує мінімальних змін.
"""

import json
import logging
import sqlite3
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Optional
from urllib.parse import urlparse
from uuid import uuid4

log = logging.getLogger(__name__)

HISTORY_DB_FILE = Path("history.sqlite3")
HISTORY_FILE = Path("history.json")  # старий файл — для міграції


@contextmanager
def get_db():
    """Context-manager: відкриває з'єднання, комітить або rollback-ає."""
    conn = sqlite3.connect(HISTORY_DB_FILE)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


_SCHEMA = """
CREATE TABLE IF NOT EXISTS downloads (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    url           TEXT    NOT NULL,
    gallery_name  TEXT    NOT NULL DEFAULT 'in_progress',
    image_count   INTEGER NOT NULL DEFAULT 0,
    status        TEXT    NOT NULL DEFAULT 'in_progress',
    resume_url    TEXT    NOT NULL DEFAULT '',
    download_dir  TEXT    NOT NULL DEFAULT '',
    date          TEXT    NOT NULL,
    archived_at   TEXT    NOT NULL DEFAULT '',
    auto_resume_at TEXT    NOT NULL DEFAULT '',
    auto_resume_chat_id TEXT NOT NULL DEFAULT '',
    retry_count   INTEGER NOT NULL DEFAULT 0,
    media_kind    TEXT NOT NULL DEFAULT 'gallery',
    owner_chat_id TEXT NOT NULL DEFAULT '',
    author_status TEXT NOT NULL DEFAULT 'pending',
    author_checked_at TEXT NOT NULL DEFAULT '',
    author_error TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_downloads_url    ON downloads(url);
CREATE INDEX IF NOT EXISTS idx_downloads_status ON downloads(status);

CREATE TABLE IF NOT EXISTS authors (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    platform TEXT NOT NULL,
    identity_key TEXT NOT NULL,
    external_id TEXT NOT NULL DEFAULT '',
    username TEXT NOT NULL DEFAULT '',
    name TEXT NOT NULL DEFAULT '',
    profile_url TEXT NOT NULL DEFAULT '',
    UNIQUE(platform, identity_key)
);
CREATE INDEX IF NOT EXISTS idx_authors_name ON authors(name COLLATE NOCASE);
CREATE TABLE IF NOT EXISTS download_authors (
    download_id INTEGER NOT NULL REFERENCES downloads(id) ON DELETE CASCADE,
    author_id INTEGER NOT NULL REFERENCES authors(id),
    role TEXT NOT NULL,
    source TEXT NOT NULL,
    PRIMARY KEY(download_id, author_id, role)
);
CREATE INDEX IF NOT EXISTS idx_download_authors_author ON download_authors(author_id, download_id);

CREATE TABLE IF NOT EXISTS zip_parts (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    download_id INTEGER NOT NULL REFERENCES downloads(id) ON DELETE CASCADE,
    path        TEXT    NOT NULL,
    part_number INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_zip_parts_download ON zip_parts(download_id);

CREATE TABLE IF NOT EXISTS archive_messages (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    download_id INTEGER NOT NULL REFERENCES downloads(id) ON DELETE CASCADE,
    chat_id     TEXT    NOT NULL,
    message_id  INTEGER NOT NULL,
    part_number INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_archive_messages_download ON archive_messages(download_id);

CREATE TABLE IF NOT EXISTS image_messages (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    download_id INTEGER NOT NULL REFERENCES downloads(id) ON DELETE CASCADE,
    file_name   TEXT    NOT NULL DEFAULT '',
    chat_id     TEXT    NOT NULL,
    message_id  INTEGER NOT NULL,
    kind        TEXT    NOT NULL DEFAULT 'photo'
);

CREATE INDEX IF NOT EXISTS idx_image_messages_download ON image_messages(download_id);

CREATE TABLE IF NOT EXISTS preview_messages (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    download_id INTEGER NOT NULL REFERENCES downloads(id) ON DELETE CASCADE,
    chat_id     TEXT    NOT NULL,
    message_id  INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_preview_messages_download ON preview_messages(download_id);

CREATE TABLE IF NOT EXISTS download_requests (
    token      TEXT PRIMARY KEY,
    chat_id    TEXT NOT NULL,
    url        TEXT NOT NULL,
    pending    INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    UNIQUE(chat_id, url)
);

CREATE TABLE IF NOT EXISTS download_links (
    token_hash TEXT PRIMARY KEY,
    download_id INTEGER NOT NULL REFERENCES downloads(id) ON DELETE CASCADE,
    chat_id TEXT NOT NULL,
    path TEXT NOT NULL,
    size INTEGER NOT NULL,
    mtime_ns INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_download_links_expiry ON download_links(expires_at);
CREATE INDEX IF NOT EXISTS idx_download_links_download ON download_links(download_id);

CREATE TABLE IF NOT EXISTS schema_version (
    version INTEGER PRIMARY KEY
);
"""

CURRENT_SCHEMA_VERSION = 8


def init_db():
    """Створює таблиці та запускає міграцію зі старої схеми."""
    with get_db() as conn:
        conn.executescript(_SCHEMA)

        version_row = conn.execute(
            "SELECT version FROM schema_version ORDER BY version DESC LIMIT 1"
        ).fetchone()
        current_version = version_row["version"] if version_row else 0

        if current_version < CURRENT_SCHEMA_VERSION:
            _migrate(conn, current_version)
            conn.execute(
                "INSERT OR REPLACE INTO schema_version(version) VALUES (?)",
                (CURRENT_SCHEMA_VERSION,)
            )
            log.info(f"БД оновлено до версії {CURRENT_SCHEMA_VERSION}")


def _migrate(conn: sqlite3.Connection, from_version: int):
    """Запускає всі pending-міграції по порядку."""
    if from_version < 7:
        _ensure_downloads_column(conn, "author_status", "TEXT NOT NULL DEFAULT 'pending'")
        _ensure_downloads_column(conn, "author_checked_at", "TEXT NOT NULL DEFAULT ''")
        _ensure_downloads_column(conn, "author_error", "TEXT NOT NULL DEFAULT ''")
    if from_version < 6:
        _ensure_downloads_column(conn, "media_kind", "TEXT NOT NULL DEFAULT 'gallery'")
        _ensure_downloads_column(conn, "owner_chat_id", "TEXT NOT NULL DEFAULT ''")
    if from_version < 1:
        _migrate_v0_to_v1(conn)
    if from_version < 2:
        _migrate_v1_to_v2(conn)
    if from_version < 3:
        _migrate_v2_to_v3(conn)
    if from_version < 4:
        _migrate_v3_to_v4(conn)


def _migrate_v0_to_v1(conn: sqlite3.Connection):
    """
    Конвертує дані зі старої схеми (одна таблиця history_entries з JSON-блобом)
    або зі старого history.json у нормалізовані таблиці.
    """
  # 1) Спробуємо взяти дані зі старої таблиці history_entries
    old_entries: list[dict] = []

    try:
        rows = conn.execute(
            "SELECT data FROM history_entries ORDER BY id"
        ).fetchall()
        old_entries = [json.loads(row["data"]) for row in rows]
        log.info(f"Міграція: знайдено {len(old_entries)} записів у history_entries")
    except Exception:
        pass  # таблиці немає — не страшно

  # 2) Якщо в старій таблиці нічого — беремо з history.json
    if not old_entries and HISTORY_FILE.exists():
        try:
            with open(HISTORY_FILE, "r", encoding="utf-8") as f:
                old_entries = json.load(f)
            log.info(f"Міграція: знайдено {len(old_entries)} записів у history.json")
        except Exception as e:
            log.error(f"Міграція: не вдалося прочитати history.json: {e}")

    if not old_entries:
        log.info("Міграція v0→v1: нічого переносити")
        return

    for entry in old_entries:
        _insert_legacy_entry(conn, entry)

    log.info(f"Міграція v0→v1: перенесено {len(old_entries)} записів")



def _migrate_v1_to_v2(conn: sqlite3.Connection):
    """Додає службові поля для автодокачки."""
    _ensure_downloads_column(conn, "auto_resume_at", "TEXT NOT NULL DEFAULT ''")
    _ensure_downloads_column(conn, "auto_resume_chat_id", "TEXT NOT NULL DEFAULT ''")
    _ensure_downloads_column(conn, "retry_count", "INTEGER NOT NULL DEFAULT 0")


def _ensure_downloads_column(conn: sqlite3.Connection, name: str, definition: str):
    _ensure_column(conn, "downloads", name, definition)


def _ensure_column(conn: sqlite3.Connection, table: str, name: str, definition: str):
    columns = [row["name"] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()]
    if name not in columns:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")


def _migrate_v2_to_v3(conn: sqlite3.Connection):
    """Додає тип повідомлення (photo/document) для окремих фото — потрібно, щоб
    коректно розрізняти вже конвертовані WebP-фото від надісланих як документ."""
    _ensure_column(conn, "image_messages", "kind", "TEXT NOT NULL DEFAULT 'photo'")


def _migrate_v3_to_v4(conn: sqlite3.Connection):
    """Прибирає накопичені дублікати image_messages (кожне повторне надсилання того
    самого файлу раніше додавало новий рядок замість оновлення) і додає UNIQUE-індекс,
    щоб append_image_message міг робити upsert і дублікати більше не накопичувались."""
    conn.execute(
        """
        DELETE FROM image_messages
        WHERE id NOT IN (
            SELECT MAX(id) FROM image_messages GROUP BY download_id, file_name, kind
        )
        """
    )
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_image_messages_unique "
        "ON image_messages(download_id, file_name, kind)"
    )


def _insert_legacy_entry(conn: sqlite3.Connection, entry: dict):
    """Вставляє один legacy-запис у нормалізовані таблиці."""
    cur = conn.execute(
        """
        INSERT INTO downloads
            (url, gallery_name, image_count, status, resume_url, download_dir, date, archived_at,
             media_kind, owner_chat_id)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            entry.get("url", ""),
            entry.get("gallery_name", "in_progress"),
            int(entry.get("image_count", 0)),
            entry.get("status", "done"),
            entry.get("resume_url", ""),
            entry.get("download_dir", ""),
            entry.get("date", datetime.now().strftime("%Y-%m-%d %H:%M")),
            entry.get("archived_at", ""),
            entry.get("media_kind", "gallery"),
            entry.get("owner_chat_id", ""),
        )
    )
    download_id = cur.lastrowid

  # zip_parts
    zip_parts: list[str] = entry.get("zip_parts") or []
    if not zip_parts and entry.get("zip_path"):
        zip_parts = [entry["zip_path"]]
    for i, path in enumerate(zip_parts, start=1):
        conn.execute(
            "INSERT INTO zip_parts(download_id, path, part_number) VALUES (?, ?, ?)",
            (download_id, path, i)
        )

  # archive_messages
    archive_messages: list[dict] = entry.get("archive_messages") or []
    if not archive_messages:
        chat_id = entry.get("archive_chat_id", "")
        msg_id = entry.get("archive_message_id", "")
        if chat_id and msg_id:
            archive_messages = [{"chat_id": chat_id, "message_id": int(msg_id)}]
    for i, am in enumerate(archive_messages, start=1):
        conn.execute(
            "INSERT INTO archive_messages(download_id, chat_id, message_id, part_number) VALUES (?,?,?,?)",
            (download_id, str(am.get("chat_id", "")), int(am.get("message_id", 0)), i)
        )

  # image_messages
    for im in (entry.get("image_messages") or []):
        conn.execute(
            "INSERT INTO image_messages(download_id, file_name, chat_id, message_id, kind) VALUES (?,?,?,?,?)",
            (
                download_id,
                im.get("file_name", ""),
                str(im.get("chat_id", "")),
                int(im.get("message_id", 0)),
                im.get("kind", "photo")
            )
        )

  # preview_message
    preview = entry.get("preview_message") or {}
    if not preview:
        chat_id = entry.get("preview_chat_id", "")
        msg_id = entry.get("preview_message_id", "")
        if chat_id and msg_id:
            preview = {"chat_id": chat_id, "message_id": int(msg_id)}
    if preview.get("chat_id") and preview.get("message_id"):
        conn.execute(
            "INSERT INTO preview_messages(download_id, chat_id, message_id) VALUES (?,?,?)",
            (download_id, str(preview["chat_id"]), int(preview["message_id"]))
        )
    if entry.get("authors"):
        _merge_download_authors(conn, download_id, entry["authors"], "legacy-json")


def _author_rows(conn, download_id):
    return [dict(row) for row in conn.execute(
        """SELECT a.*, da.role, da.source FROM authors a JOIN download_authors da ON da.author_id=a.id
           WHERE da.download_id=? ORDER BY CASE da.role WHEN 'artist' THEN 0 WHEN 'creator' THEN 1 ELSE 2 END, a.name""",
        (download_id,),
    )]


def get_download_authors(download_id: int) -> list[dict]:
    with get_db() as conn:
        return _author_rows(conn, download_id)


def _merge_download_authors(conn, download_id, authors, source):
    if not conn.execute("SELECT 1 FROM downloads WHERE id=?", (download_id,)).fetchone():
        return False
    for author in authors:
        if not isinstance(author, dict) or not all(author.get(k) for k in ("platform", "identity_key", "role")):
            continue
        if author["role"] not in ("creator", "artist", "uploader"):
            continue
        conn.execute(
            """INSERT INTO authors(platform,identity_key,external_id,username,name,profile_url)
               VALUES (?,?,?,?,?,?) ON CONFLICT(platform,identity_key) DO UPDATE SET
               external_id=CASE WHEN excluded.external_id!='' THEN excluded.external_id ELSE authors.external_id END,
               username=CASE WHEN excluded.username!='' THEN excluded.username ELSE authors.username END,
               name=CASE WHEN excluded.name!='' AND (excluded.name!=excluded.username OR authors.name='' OR authors.name=authors.username)
                         THEN excluded.name ELSE authors.name END,
               profile_url=CASE WHEN excluded.profile_url!='' THEN excluded.profile_url ELSE authors.profile_url END""",
            tuple(str(author.get(k) or "") for k in ("platform", "identity_key", "external_id", "username", "name", "profile_url")),
        )
        author_id = conn.execute("SELECT id FROM authors WHERE platform=? AND identity_key=?",
                                 (author["platform"], author["identity_key"])).fetchone()[0]
        conn.execute(
            """INSERT INTO download_authors(download_id,author_id,role,source) VALUES (?,?,?,?)
               ON CONFLICT(download_id,author_id,role) DO UPDATE SET source=excluded.source""",
            (download_id, author_id, author["role"], source),
        )
    if conn.execute("SELECT 1 FROM download_authors WHERE download_id=? LIMIT 1", (download_id,)).fetchone():
        conn.execute("UPDATE downloads SET author_status='resolved',author_checked_at=?,author_error='' WHERE id=?",
                     (datetime.now().isoformat(), download_id))
    return True


def set_download_authors(download_id: int, authors: list[dict], source: str):
    with get_db() as conn:
        return _merge_download_authors(conn, download_id, authors, source)


def set_author_batch(records: list[dict]):
    """One transaction per migration batch, avoiding a disk sync for every author."""
    with get_db() as conn:
        for record in records:
            _merge_download_authors(conn, record["id"], record["authors"], record["source"])


def mark_author_check(download_id: int, error: str = "no_author_in_metadata"):
    with get_db() as conn:
        conn.execute("""UPDATE downloads SET author_status='unavailable',author_checked_at=?,author_error=?
                        WHERE id=? AND NOT EXISTS (SELECT 1 FROM download_authors WHERE download_id=downloads.id)""",
                     (datetime.now().isoformat(), error, download_id))


def _row_to_entry(conn: sqlite3.Connection, row: sqlite3.Row, related=None) -> dict:
    """Збирає повний dict-запис (сумісний зі старим форматом) з нормалізованих таблиць."""
    did = row["id"]
    authors = _author_rows(conn, did) if related is None else related["authors"]

    zip_parts_rows = conn.execute(
        "SELECT path FROM zip_parts WHERE download_id=? ORDER BY part_number", (did,)
    ).fetchall() if related is None else related["zip_parts"]
    zip_parts = [r["path"] for r in zip_parts_rows]

    archive_msg_rows = conn.execute(
        "SELECT chat_id, message_id FROM archive_messages WHERE download_id=? ORDER BY part_number",
        (did,)
    ).fetchall() if related is None else related["archive_messages"]
    archive_messages = [{"chat_id": r["chat_id"], "message_id": r["message_id"]} for r in archive_msg_rows]

    image_msg_rows = conn.execute(
        "SELECT file_name, chat_id, message_id, kind FROM image_messages WHERE download_id=? ORDER BY id",
        (did,)
    ).fetchall() if related is None else related["image_messages"]
    image_messages = [
        {
            "file_name": r["file_name"], "chat_id": r["chat_id"], "message_id": r["message_id"],
            "kind": r["kind"] if "kind" in r.keys() else "photo"
        }
        for r in image_msg_rows
    ]

    preview_row = conn.execute(
        "SELECT chat_id, message_id FROM preview_messages WHERE download_id=? LIMIT 1", (did,)
    ).fetchone() if related is None else next(iter(related["preview_messages"]), None)
    preview_message = (
        {"chat_id": preview_row["chat_id"], "message_id": preview_row["message_id"]}
        if preview_row else {}
    )

    return {
        "_id":              did,
        "media_kind":       row["media_kind"],
        "owner_chat_id":    row["owner_chat_id"],
        "authors":          authors,
        "author":           ", ".join(dict.fromkeys(a["name"] for a in authors if a["role"] != "uploader"))
                            or ", ".join(dict.fromkeys(a["name"] for a in authors)),
        "author_status":    row["author_status"],
        "author_checked_at": row["author_checked_at"],
        "author_error":     row["author_error"],
        "url":              row["url"],
        "gallery_name":     row["gallery_name"],
        "image_count":      row["image_count"],
        "status":           row["status"],
        "resume_url":       row["resume_url"],
        "download_dir":     row["download_dir"],
        "date":             row["date"],
        "archived_at":      row["archived_at"],
        "auto_resume_at":  row["auto_resume_at"] if "auto_resume_at" in row.keys() else "",
        "auto_resume_chat_id": row["auto_resume_chat_id"] if "auto_resume_chat_id" in row.keys() else "",
        "retry_count":     row["retry_count"] if "retry_count" in row.keys() else 0,
  # zip
        "zip_parts":        zip_parts,
        "zip_path":         zip_parts[0] if zip_parts else "",
  # archive messages
        "archive_messages": archive_messages,
        "archive_chat_id":  archive_messages[0]["chat_id"]     if archive_messages else "",
        "archive_message_id": archive_messages[0]["message_id"] if archive_messages else "",
  # image messages
        "image_messages":   image_messages,
  # preview
        "preview_message":  preview_message,
        "preview_chat_id":  preview_message.get("chat_id", ""),
        "preview_message_id": preview_message.get("message_id", ""),
    }


def load_history() -> list[dict]:
    """Повертає всі записи у вигляді list[dict] (сумісно зі старим форматом)."""
    with get_db() as conn:
        rows = conn.execute(
            "SELECT * FROM downloads ORDER BY id"
        ).fetchall()
        return [_row_to_entry(conn, row) for row in rows]


def load_history_summary() -> list[dict]:
    """Read navigation metadata without materializing every delivered media message."""
    with get_db() as conn:
        rows = conn.execute("""SELECT d.*, EXISTS(
            SELECT 1 FROM image_messages m WHERE m.download_id=d.id
        ) AS has_image_messages FROM downloads d ORDER BY d.id""").fetchall()
        related = {row["id"]: {name: [] for name in (
            "authors", "zip_parts", "archive_messages", "image_messages", "preview_messages"
        )} for row in rows}
        # These small metadata tables are read in bulk. The large image_messages
        # table is accessed only by indexed EXISTS probes above.
        queries = {
            "authors": """SELECT da.download_id, a.*, da.role, da.source
                FROM authors a JOIN download_authors da ON da.author_id=a.id
                ORDER BY CASE da.role WHEN 'artist' THEN 0 WHEN 'creator' THEN 1 ELSE 2 END, a.name""",
            "zip_parts": "SELECT download_id, path FROM zip_parts ORDER BY part_number, id",
            "archive_messages": "SELECT download_id, chat_id, message_id FROM archive_messages ORDER BY part_number, id",
            "preview_messages": "SELECT download_id, chat_id, message_id FROM preview_messages ORDER BY id",
        }
        for name, query in queries.items():
            for result in conn.execute(query):
                item = dict(result)
                download_id = item.pop("download_id")
                if download_id in related:
                    related[download_id][name].append(item)
        result = []
        for row in rows:
            entry = _row_to_entry(conn, row, related[row["id"]])
            entry["has_image_messages"] = bool(row["has_image_messages"])
            result.append(entry)
        return result


def get_history_entry(index: Optional[int]) -> Optional[dict]:
    """Load media references for one selected download, retaining legacy indexes."""
    if index is None or index < 0:
        return None
    with get_db() as conn:
        row = conn.execute("SELECT * FROM downloads ORDER BY id LIMIT 1 OFFSET ?", (index,)).fetchone()
        return _row_to_entry(conn, row) if row else None


def has_interrupted_downloads() -> bool:
    with get_db() as conn:
        return conn.execute("SELECT 1 FROM downloads WHERE status='interrupted' LIMIT 1").fetchone() is not None


def scheduled_downloads() -> list[dict]:
    """Read only scheduled jobs; background polling must not hydrate all history."""
    with get_db() as conn:
        return [dict(row, _id=row["id"]) for row in conn.execute("""SELECT * FROM downloads
            WHERE status='interrupted' AND resume_url!='' AND auto_resume_at!='' ORDER BY id""")]


def download_link_entry(download_id: int, chat_id: int) -> Optional[dict]:
    """Only the originating chat may publish a file; retain known legacy owners."""
    with get_db() as conn:
        row = conn.execute("""SELECT d.* FROM downloads d WHERE d.id=? AND (
            d.owner_chat_id=? OR (d.owner_chat_id='' AND d.media_kind='gallery' AND (
                d.auto_resume_chat_id=?
                OR EXISTS(SELECT 1 FROM archive_messages m WHERE m.download_id=d.id AND m.chat_id=?)
                OR EXISTS(SELECT 1 FROM preview_messages m WHERE m.download_id=d.id AND m.chat_id=?)
                OR EXISTS(SELECT 1 FROM image_messages m WHERE m.download_id=d.id AND m.chat_id=?)
            )))""", (download_id, *([str(chat_id)] * 5))).fetchone()
        if row is None:
            return None
        entry = dict(row)
        entry["zip_parts"] = [r[0] for r in conn.execute(
            "SELECT path FROM zip_parts WHERE download_id=? ORDER BY part_number", (download_id,))]
        return entry


def save_download_link(token_hash: str, download_id: int, chat_id: int, path: str,
                       size: int, mtime_ns: int, expires_at: int, now: int):
    with get_db() as conn:
        conn.execute("DELETE FROM download_links WHERE expires_at<=?", (now,))
        conn.execute("""INSERT INTO download_links
            (token_hash,download_id,chat_id,path,size,mtime_ns,expires_at) VALUES (?,?,?,?,?,?,?)""",
            (token_hash, download_id, str(chat_id), path, size, mtime_ns, expires_at))


def get_download_link(token_hash: str, now: int) -> Optional[dict]:
    with get_db() as conn:
        row = conn.execute("SELECT * FROM download_links WHERE token_hash=? AND expires_at>?",
                           (token_hash, now)).fetchone()
        return dict(row) if row else None


def revoke_download_link(token_hash: str):
    with get_db() as conn:
        conn.execute("DELETE FROM download_links WHERE token_hash=?", (token_hash,))


def linked_download_paths(download_id: int, now: int) -> set[str]:
    with get_db() as conn:
        return {row[0] for row in conn.execute(
            "SELECT DISTINCT path FROM download_links WHERE download_id=? AND expires_at>?",
            (download_id, now))}


def active_download_paths(now: int) -> set[str]:
    """Keep generated archives while any issued download link is still valid."""
    with get_db() as conn:
        return {row[0] for row in conn.execute(
            "SELECT DISTINCT path FROM download_links WHERE expires_at>?", (now,))}


def add_history_entry(url: str, download_dir: str) -> int:
    """
    Додає новий запис. Повертає його порядковий індекс у списку (0-based),
    сумісно зі старим API.
    """
    with get_db() as conn:
        conn.execute(
            """
            INSERT INTO downloads(url, gallery_name, image_count, status,
                                  resume_url, download_dir, date)
            VALUES (?, 'in_progress', 0, 'in_progress', '', ?, ?)
            """,
            (url, download_dir, datetime.now().strftime("%Y-%m-%d %H:%M"))
        )
        total = conn.execute("SELECT COUNT(*) FROM downloads").fetchone()[0]
    return total - 1


def register_download_request(chat_id: int, url: str, *, pending: bool = True) -> str:
    """Зберігає посилання до першого звернення до Telegram; повтори мають одну кнопку."""
    url = url.strip()
    with get_db() as conn:
        conn.execute(
            """INSERT INTO download_requests(token, chat_id, url, pending, created_at)
               VALUES (?, ?, ?, ?, ?)
               ON CONFLICT(chat_id, url) DO UPDATE SET pending=MAX(pending, excluded.pending)""",
            (uuid4().hex, str(chat_id), url, int(pending), datetime.now().isoformat()),
        )
        return conn.execute(
            "SELECT token FROM download_requests WHERE chat_id=? AND url=?", (str(chat_id), url)
        ).fetchone()["token"]


def get_download_request(token: str, chat_id: int) -> Optional[dict]:
    with get_db() as conn:
        row = conn.execute(
            "SELECT * FROM download_requests WHERE token=? AND chat_id=?", (token, str(chat_id))
        ).fetchone()
        return dict(row) if row else None


def list_pending_download_requests(chat_id: int) -> list[dict]:
    with get_db() as conn:
        return [dict(row) for row in conn.execute(
            "SELECT * FROM download_requests WHERE chat_id=? AND pending=1 ORDER BY created_at, rowid",
            (str(chat_id),),
        )]


def discard_download_request(token: str, chat_id: int):
    """Прибирає вже оброблене посилання та робить стару кнопку неактивною."""
    with get_db() as conn:
        conn.execute(
            "DELETE FROM download_requests WHERE token=? AND chat_id=?", (token, str(chat_id))
        )


def claim_download_request(token: str, chat_id: int, download_dir: str, *, media_kind: str = "gallery") -> Optional[int]:
    """Атомарно переносить запит в історію та повертає стабільний ID завантаження."""
    with get_db() as conn:
        conn.execute("BEGIN IMMEDIATE")
        request = conn.execute(
            "SELECT url FROM download_requests WHERE token=? AND chat_id=?", (token, str(chat_id))
        ).fetchone()
        if request is None:
            return None
        cursor = conn.execute(
            "INSERT INTO downloads(url, download_dir, date, media_kind, owner_chat_id) VALUES (?, ?, ?, ?, ?)",
            (request["url"], download_dir, datetime.now().strftime("%Y-%m-%d %H:%M"),
             media_kind, str(chat_id)),
        )
        conn.execute("DELETE FROM download_requests WHERE token=? AND chat_id=?", (token, str(chat_id)))
        return cursor.lastrowid


def list_chat_video_downloads(chat_id: int) -> list[dict]:
    """Read retry candidates without loading every file/message in global history."""
    with get_db() as conn:
        return [dict(row) for row in conn.execute(
            """SELECT id, url, status, download_dir, image_count FROM downloads
               WHERE media_kind='video' AND owner_chat_id=? ORDER BY id""", (str(chat_id),)
        )]


def claim_video_retry(download_id: int, chat_id: int, download_dir: str) -> bool:
    """Claim an existing failed job once, retaining its history and downloaded files."""
    if chat_id <= 0:
        return False
    with get_db() as conn:
        result = conn.execute(
            """UPDATE downloads SET status='in_progress', resume_url=url, download_dir=?,
                      auto_resume_at='', auto_resume_chat_id=''
               WHERE id=? AND owner_chat_id=? AND media_kind='video'
                 AND status IN ('interrupted', 'failed')""",
            (download_dir, download_id, str(chat_id)),
        )
        return result.rowcount == 1


def mark_download_interrupted(download_id: Optional[int]):
    """Не залишаємо аварійно завершену задачу активною; ID не зсувається при видаленні."""
    with get_db() as conn:
        conn.execute(
            """UPDATE downloads SET status='interrupted', auto_resume_at='',
                      auto_resume_chat_id='',
                      gallery_name=CASE WHEN gallery_name='in_progress'
                                        THEN 'Завантаження перервано' ELSE gallery_name END
               WHERE id=? AND status='in_progress'""",
            (download_id,)
        )


def promote_empty_video_download(download_id: int, chat_id: str, download_dir: str, *, gallery_name: str):
    """Preserve the original owner and ID when a newly supported video was misrouted."""
    with get_db() as conn:
        conn.execute(
            """UPDATE downloads SET media_kind='video', owner_chat_id=?, download_dir=?,
                      resume_url=url, status='interrupted', auto_resume_at='', auto_resume_chat_id='',
                      gallery_name=?, retry_count=0
               WHERE id=? AND media_kind='gallery' AND status IN ('interrupted', 'failed')
                 AND image_count=0 AND (owner_chat_id=? OR (owner_chat_id='' AND auto_resume_chat_id=?))
                 AND NOT EXISTS (SELECT 1 FROM zip_parts WHERE download_id=downloads.id)
                 AND NOT EXISTS (SELECT 1 FROM image_messages WHERE download_id=downloads.id)""",
            (chat_id, download_dir, gallery_name, download_id, chat_id, chat_id),
        )


def recover_video_downloads():
    """A restarted process has no workers for the old in-progress video jobs."""
    with get_db() as conn:
        conn.execute(
            """UPDATE downloads SET status='interrupted', resume_url=url,
                      auto_resume_at='', auto_resume_chat_id='',
                      gallery_name=CASE WHEN gallery_name='in_progress'
                                        THEN 'Відео — завантаження перервано' ELSE gallery_name END
               WHERE media_kind='video' AND status='in_progress'"""
        )


def recover_gallery_downloads() -> int:
    """Release jobs abandoned by the previous process without starting downloads."""
    with get_db() as conn:
        result = conn.execute("""UPDATE downloads SET status='interrupted',
            resume_url=CASE WHEN resume_url='' THEN url ELSE resume_url END,
            auto_resume_at='', auto_resume_chat_id='',
            gallery_name=CASE WHEN gallery_name='in_progress'
                             THEN 'Завантаження перервано' ELSE gallery_name END
            WHERE media_kind='gallery' AND status='in_progress'""")
        return result.rowcount


def update_history_entry(index: int, **kwargs):
    """
    Оновлює запис за порядковим індексом.
    Підтримує всі поля що раніше були в JSON-блобі.
    """
    download_id = _index_to_id(index)
    if download_id is None:
        return

    with get_db() as conn:
        scalar_map = {
            "gallery_name": "gallery_name",
            "image_count":  "image_count",
            "status":       "status",
            "resume_url":   "resume_url",
            "download_dir": "download_dir",
            "date":         "date",
            "archived_at":  "archived_at",
            "auto_resume_at": "auto_resume_at",
            "auto_resume_chat_id": "auto_resume_chat_id",
            "retry_count": "retry_count",
            "media_kind": "media_kind",
            "owner_chat_id": "owner_chat_id",
        }
        scalar_updates = {
            col: kwargs[key]
            for key, col in scalar_map.items()
            if key in kwargs
        }
        if scalar_updates:
            set_clause = ", ".join(f"{col}=?" for col in scalar_updates)
            values = list(scalar_updates.values()) + [download_id]
            conn.execute(f"UPDATE downloads SET {set_clause} WHERE id=?", values)

        if "zip_parts" in kwargs:
            conn.execute("DELETE FROM zip_parts WHERE download_id=?", (download_id,))
            for i, path in enumerate(kwargs["zip_parts"] or [], start=1):
                conn.execute(
                    "INSERT INTO zip_parts(download_id, path, part_number) VALUES (?,?,?)",
                    (download_id, path, i)
                )
        elif "zip_path" in kwargs and kwargs["zip_path"]:
            existing = conn.execute(
                "SELECT id FROM zip_parts WHERE download_id=? ORDER BY part_number LIMIT 1",
                (download_id,)
            ).fetchone()
            if existing:
                conn.execute(
                    "UPDATE zip_parts SET path=? WHERE id=?",
                    (kwargs["zip_path"], existing["id"])
                )
            else:
                conn.execute(
                    "INSERT INTO zip_parts(download_id, path, part_number) VALUES (?,?,1)",
                    (download_id, kwargs["zip_path"])
                )

        if "archive_messages" in kwargs:
            conn.execute("DELETE FROM archive_messages WHERE download_id=?", (download_id,))
            for i, am in enumerate(kwargs["archive_messages"] or [], start=1):
                conn.execute(
                    "INSERT INTO archive_messages(download_id, chat_id, message_id, part_number) VALUES (?,?,?,?)",
                    (download_id, str(am["chat_id"]), int(am["message_id"]), i)
                )
        elif "archive_message_id" in kwargs and kwargs.get("archive_message_id"):
            chat_id = kwargs.get("archive_chat_id", "")
            msg_id = int(kwargs["archive_message_id"])
            existing = conn.execute(
                "SELECT id FROM archive_messages WHERE download_id=? ORDER BY part_number LIMIT 1",
                (download_id,)
            ).fetchone()
            if existing:
                conn.execute(
                    "UPDATE archive_messages SET chat_id=?, message_id=? WHERE id=?",
                    (chat_id, msg_id, existing["id"])
                )
            else:
                conn.execute(
                    "INSERT INTO archive_messages(download_id, chat_id, message_id, part_number) VALUES (?,?,?,1)",
                    (download_id, chat_id, msg_id)
                )

        _update_preview(conn, download_id, kwargs)


def _update_preview(conn: sqlite3.Connection, download_id: int, kwargs: dict):
    preview = kwargs.get("preview_message") or {}
    chat_id = str(preview.get("chat_id", "")  or kwargs.get("preview_chat_id", ""))
    msg_id_v = preview.get("message_id", "")    or kwargs.get("preview_message_id", "")

    if not chat_id or not msg_id_v:
        return

    msg_id = int(msg_id_v)
    existing = conn.execute(
        "SELECT id FROM preview_messages WHERE download_id=? LIMIT 1", (download_id,)
    ).fetchone()
    if existing:
        conn.execute(
            "UPDATE preview_messages SET chat_id=?, message_id=? WHERE id=?",
            (chat_id, msg_id, existing["id"])
        )
    else:
        conn.execute(
            "INSERT INTO preview_messages(download_id, chat_id, message_id) VALUES (?,?,?)",
            (download_id, chat_id, msg_id)
        )


def delete_history_entry(index: int) -> Optional[dict]:
    """Видаляє запис за індексом. Повертає видалений dict або None."""
    entry = get_history_entry(index)
    if entry is None:
        return None
    download_id = entry["_id"]
    with get_db() as conn:
        conn.execute("DELETE FROM downloads WHERE id=?", (download_id,))
    return entry


def append_zip_part(download_id: int, path: str):
    with get_db() as conn:
        max_part = conn.execute(
            "SELECT COALESCE(MAX(part_number),0) FROM zip_parts WHERE download_id=?",
            (download_id,)
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO zip_parts(download_id, path, part_number) VALUES (?,?,?)",
            (download_id, path, max_part + 1)
        )


def append_archive_message(download_id: int, chat_id: str, message_id: int):
    with get_db() as conn:
        max_part = conn.execute(
            "SELECT COALESCE(MAX(part_number),0) FROM archive_messages WHERE download_id=?",
            (download_id,)
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO archive_messages(download_id, chat_id, message_id, part_number) VALUES (?,?,?,?)",
            (download_id, chat_id, message_id, max_part + 1)
        )


def append_image_message(download_id: int, file_name: str, chat_id: str, message_id: int, kind: str = "photo"):
    with get_db() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO image_messages(download_id, file_name, chat_id, message_id, kind) "
            "VALUES (?,?,?,?,?)",
            (download_id, file_name, chat_id, message_id, kind)
        )


def clear_video_delivery_messages(download_id: int, file_name: str, *, keep_generation: str | None = None):
    """Never mix Telegram volumes prepared from different sources or part sizes."""
    with get_db() as conn:
        rows = conn.execute(
            "SELECT id, file_name, kind, chat_id, message_id FROM image_messages WHERE download_id=?",
            (download_id,),
        ).fetchall()
        for row in rows:
            name = Path(row["file_name"]).name
            if keep_generation and row["file_name"].startswith(keep_generation + "/"):
                continue
            if ((row["kind"] == "video_part" and name.startswith(file_name + ".zip."))
                    or (row["kind"] == "video_preview" and name == file_name)):
                conn.execute("DELETE FROM image_messages WHERE id=?", (row["id"],))
                conn.execute("DELETE FROM preview_messages WHERE download_id=? AND chat_id=? AND message_id=?",
                             (download_id, row["chat_id"], row["message_id"]))


def set_preview_message(download_id: int, chat_id: str, message_id: int):
    with get_db() as conn:
        existing = conn.execute(
            "SELECT id FROM preview_messages WHERE download_id=? LIMIT 1", (download_id,)
        ).fetchone()
        if existing:
            conn.execute(
                "UPDATE preview_messages SET chat_id=?, message_id=? WHERE id=?",
                (chat_id, message_id, existing["id"])
            )
        else:
            conn.execute(
                "INSERT INTO preview_messages(download_id, chat_id, message_id) VALUES (?,?,?)",
                (download_id, chat_id, message_id)
            )


def find_download_id_by_index(index: int) -> Optional[int]:
    return _index_to_id(index)


def find_history_index_by_id(download_id: int) -> Optional[int]:
    return _id_to_index(download_id)


def _normalize_gallery_url(url: str) -> str:
    parsed = urlparse((url or "").strip())
    return parsed._replace(fragment="").geturl().rstrip("/")


def find_done_entry_by_url(normalized_url: str) -> Optional[int]:
    """
    Повертає порядковий індекс найкращого done-запису для URL або None.
    URL записів у БД зберігаються в оригінальному вигляді (з query/trailing slash),
    тому порівнюємо нормалізовані значення в Python, а не через SQL WHERE url=?.
    """
    best_index = None
    best_score = -1

    for idx, entry in enumerate(load_history_summary()):
        if entry.get("status") != "done":
            continue
        if _normalize_gallery_url(entry.get("url", "")) != normalized_url:
            continue

        has_zip = any(Path(p).exists() for p in entry["zip_parts"])
        has_archive_tg = bool(entry["archive_messages"])
        has_preview = bool(entry["preview_message"])

        if not has_zip and not has_archive_tg:
            continue

        score = 0
        if has_archive_tg: score += 100
        if has_preview:     score += 50
        if entry["zip_parts"]: score += 20
        if entry["zip_path"]:  score += 10
        score += idx

        if score > best_score:
            best_score = score
            best_index = idx

    return best_index


def dedup_history() -> tuple[int, int]:
    """
    Видаляє дублікати (однаковий URL).
    Повертає (кількість видалених записів, кількість видалених ZIP-файлів).
    """
    history = load_history()

    from collections import defaultdict
    url_groups: dict[str, list[int]] = defaultdict(list)
    for idx, entry in enumerate(history):
        if entry.get("media_kind") == "video":
            continue  # Originals are permanent; do not orphan videos or merge different chats.
        url_groups[entry["url"]].append(idx)

    indices_to_delete: set[int] = set()
    deleted_files = 0

    def _score(entry: dict, idx: int) -> int:
        s = 0
        if entry["archive_messages"] or entry["archive_message_id"]: s += 100
        if entry["preview_message"] or entry["preview_message_id"]:  s += 50
        if entry["zip_parts"]:  s += 20
        if entry["zip_path"]:   s += 10
        s += idx
        return s

    for _url, indices in url_groups.items():
        if len(indices) <= 1:
            continue

        done = [i for i in indices if history[i]["status"] == "done"]
        non_done = [i for i in indices if history[i]["status"] != "done"]

        if done:
            best = max(done, key=lambda i: _score(history[i], i))
            to_remove = non_done + [i for i in done if i != best]
        else:
            newest = max(non_done)
            to_remove = [i for i in non_done if i != newest]

        for i in to_remove:
            for path_str in history[i]["zip_parts"]:
                p = Path(path_str)
                try:
                    if p.exists():
                        p.unlink()
                        deleted_files += 1
                except Exception as e:
                    log.error(f"dedup: не вдалося видалити {p}: {e}")
            indices_to_delete.add(i)

    if not indices_to_delete:
        return 0, 0

    ids_to_delete = [history[i]["_id"] for i in indices_to_delete]
    with get_db() as conn:
        conn.executemany(
            "DELETE FROM downloads WHERE id=?",
            [(did,) for did in ids_to_delete]
        )

    return len(indices_to_delete), deleted_files


HISTORY_PAGE_SIZE = 5

def get_history_page_count(total_items: int) -> int:
    if total_items <= 0:
        return 1
    return (total_items + HISTORY_PAGE_SIZE - 1) // HISTORY_PAGE_SIZE


def normalize_history_page(page: int, total_items: int) -> int:
    return max(0, min(page, get_history_page_count(total_items) - 1))


def save_history(history: list[dict]):
    """
    Повністю замінює вміст БД на переданий список.
    Використовується тільки для сумісності зі старими викликами.
    """
    with get_db() as conn:
        conn.execute("DELETE FROM downloads")  # CASCADE видалить дочірні
        for entry in history:
            _insert_legacy_entry(conn, entry)


def _index_to_id(index: int) -> Optional[int]:
    """Конвертує порядковий індекс (0-based) у primary key downloads.id."""
    with get_db() as conn:
        if index < 0:
            return None
        row = conn.execute("SELECT id FROM downloads ORDER BY id LIMIT 1 OFFSET ?", (index,)).fetchone()
        return row["id"] if row else None


def _id_to_index(download_id: int) -> Optional[int]:
    with get_db() as conn:
        row = conn.execute("""SELECT (SELECT count(*) FROM downloads WHERE id < d.id) AS idx
                              FROM downloads d WHERE id=?""", (download_id,)).fetchone()
        return row["idx"] if row else None
