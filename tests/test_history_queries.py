import contextlib
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import db


class HistoryQueryTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        for name, path in [("HISTORY_DB_FILE", root / "history.sqlite3"),
                           ("HISTORY_FILE", root / "history.json")]:
            patcher = patch.object(db, name, path)
            patcher.start()
            self.addCleanup(patcher.stop)
        db.init_db()

    def populate(self):
        for number in range(3):
            index = db.add_history_entry(f"https://example.test/{number}", f"images/{number}")
            did = db.find_download_id_by_index(index)
            db.update_history_entry(index, status="done", gallery_name=f"Gallery {number}")
            db.append_zip_part(did, f"arhive/{number}.zip")
            db.append_archive_message(did, "123", 100 + number)
            db.set_preview_message(did, "123", 200 + number)
            for image in range(50):
                db.append_image_message(did, f"{image}.jpg", "123", 300 + image)
            db.set_download_authors(did, [{
                "platform": "example", "identity_key": str(number), "role": "artist",
                "name": f"Artist {number}",
            }], "test")

    def test_summaries_preserve_metadata_without_reading_media_payloads(self):
        self.populate()
        full = db.load_history()
        original = db.get_db

        def authorize(action, table, column, database, trigger):
            if action == sqlite3.SQLITE_READ and table == "image_messages" and column != "download_id":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        @contextlib.contextmanager
        def guarded():
            with original() as conn:
                conn.set_authorizer(authorize)
                yield conn

        with patch.object(db, "get_db", guarded):
            summaries = db.load_history_summary()
            self.assertFalse(db.has_interrupted_downloads())
            self.assertEqual(db.scheduled_downloads(), [])
        for summary, entry in zip(summaries, full):
            self.assertTrue(summary.pop("has_image_messages"))
            self.assertEqual(summary.pop("image_messages"), [])
            entry.pop("image_messages")
            self.assertEqual(summary, entry)

    def test_selected_entry_and_indexes_survive_deleted_rows(self):
        self.populate()
        expected = db.load_history()[1:]
        db.delete_history_entry(0)
        for index, entry in enumerate(expected):
            self.assertEqual(db.get_history_entry(index), entry)
            self.assertEqual(db.find_download_id_by_index(index), entry["_id"])
            self.assertEqual(db.find_history_index_by_id(entry["_id"]), index)
        for index in [-1, 2, 100]:
            self.assertIsNone(db.get_history_entry(index))
            self.assertIsNone(db.find_download_id_by_index(index))
        self.assertIsNone(db.find_history_index_by_id(9999))

    def test_restart_releases_only_active_galleries_and_preserves_saved_material(self):
        self.populate()
        original_resume = "https://example.test/0?page=4"
        db.update_history_entry(0, status="in_progress", image_count=50,
                                resume_url=original_resume, retry_count=2,
                                auto_resume_at="2099-01-01 00:00:00", auto_resume_chat_id="123")
        db.update_history_entry(1, status="in_progress", gallery_name="in_progress")
        video = db.add_history_entry("https://facebook.com/reel/123", "videos/123")
        db.update_history_entry(video, media_kind="video", owner_chat_id="123")
        before = db.load_history()
        self.assertEqual(db.recover_gallery_downloads(), 2)
        after = db.load_history()
        self.assertEqual(db.recover_gallery_downloads(), 0)
        self.assertEqual(after[2:], before[2:])
        for index in (0, 1):
            self.assertEqual(after[index]["status"], "interrupted")
            self.assertEqual(after[index]["auto_resume_at"], "")
            self.assertEqual(after[index]["auto_resume_chat_id"], "")
            for key in ("_id", "download_dir", "image_messages", "zip_parts", "authors", "image_count", "retry_count"):
                self.assertEqual(after[index][key], before[index][key])
        self.assertEqual(after[0]["resume_url"], original_resume)
        self.assertEqual(after[1]["resume_url"], before[1]["url"])
        self.assertNotEqual(after[1]["gallery_name"], "in_progress")

    def test_background_query_excludes_unscheduled_and_completed_downloads(self):
        self.populate()
        db.update_history_entry(0, status="interrupted", resume_url="https://example.test/resume",
                                auto_resume_at="2020-01-01 00:00:00", auto_resume_chat_id="123")
        db.update_history_entry(1, status="interrupted", resume_url="https://example.test/1")
        self.assertTrue(db.has_interrupted_downloads())
        jobs = db.scheduled_downloads()
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["_id"], db.find_download_id_by_index(0))
        self.assertEqual(jobs[0]["auto_resume_chat_id"], "123")
