import asyncio
import importlib.util
import json
import os
import tempfile
import time
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiohttp.test_utils import TestClient, TestServer

import db
from download_links import DownloadLinkError, DownloadLinks, token_hash
from video_support import save_video


ROOT = Path(__file__).resolve().parents[1]


class DownloadLinkTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        for name, filename in [("HISTORY_DB_FILE", "history.sqlite3"), ("HISTORY_FILE", "history.json")]:
            patcher = patch.object(db, name, self.root / filename)
            patcher.start()
            self.addCleanup(patcher.stop)
        db.init_db()
        self.folder = self.root / "videos"
        self.folder.mkdir()
        self.archive = self.root / "arhive"
        self.archive.mkdir()
        self.path = self.folder / 'відео "test".mp4'
        self.data = bytes(range(256)) * 8
        self.path.write_bytes(self.data)
        save_video(self.folder, {"file": self.path.name, "title": "Example"})
        self.index = db.add_history_entry("https://example.test/video", str(self.folder))
        db.update_history_entry(self.index, status="done", media_kind="video", owner_chat_id="123", image_count=1)
        self.did = db.find_download_id_by_index(self.index)
        self.config = {"download_base_url": "https://example.test/pixgrabber"}
        self.links = DownloadLinks(self.config, [self.folder, self.archive], archive_root=self.archive)
        self.client = TestClient(TestServer(self.links.application()))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)

    def issue(self):
        self.link = self.links.issue(self.did, 123, self.path)
        return "/d/" + self.link["url"].rsplit("/", 1)[1]

    async def test_get_head_range_and_resume_return_exact_original_bytes(self):
        url = self.issue()
        response = await self.client.get(url)
        self.assertEqual(response.status, 200)
        self.assertEqual(await response.read(), self.data)
        self.assertIn("attachment;", response.headers["Content-Disposition"])
        self.assertIn("filename*=UTF-8''", response.headers["Content-Disposition"])
        self.assertEqual(response.headers["Cache-Control"], "private, no-store")
        head = await self.client.head(url)
        self.assertEqual(head.status, 200)
        self.assertEqual(head.headers["Content-Length"], str(len(self.data)))
        self.assertEqual(await head.read(), b"")
        for value, expected in [("bytes=10-99", self.data[10:100]), ("bytes=100-", self.data[100:]),
                                ("bytes=-50", self.data[-50:])]:
            response = await self.client.get(url, headers={"Range": value})
            self.assertEqual(response.status, 206)
            self.assertEqual(await response.read(), expected)
        response = await self.client.get(url, headers={"Range": "bytes=99999-"})
        self.assertEqual(response.status, 416)
        self.assertEqual(response.headers["Content-Range"], f"bytes */{len(self.data)}")

    async def test_link_never_serves_neighboring_compressed_file(self):
        self.path.with_suffix(self.path.suffix + ".gz").write_bytes(b"different private content")
        response = await self.client.get(self.issue(), headers={"Accept-Encoding": "gzip, br"})
        self.assertEqual(response.status, 200)
        self.assertEqual(await response.read(), self.data)
        self.assertNotIn("Content-Encoding", response.headers)

    async def test_large_sparse_file_supports_ranges_without_reading_entire_file(self):
        with self.path.open("wb") as f:
            f.seek(100 * 1024 * 1024)
            f.write(b"ending")
        response = await self.client.get(self.issue(), headers={"Range": "bytes=-6"})
        self.assertEqual(response.status, 206)
        self.assertEqual(await response.read(), b"ending")
        self.assertEqual(response.headers["Content-Length"], "6")

    async def test_expired_revoked_changed_and_deleted_files_are_unavailable(self):
        url = self.issue()
        with patch("download_links.time.time", return_value=self.link["expires_at"]):
            self.assertEqual((await self.client.get(url)).status, 404)
        db.revoke_download_link(self.link["token_hash"])
        self.assertEqual((await self.client.get(url)).status, 404)
        url = self.issue()
        self.path.write_bytes(b"replacement")
        self.assertEqual((await self.client.get(url)).status, 404)
        url = self.issue()
        self.path.unlink()
        self.assertEqual((await self.client.get(url)).status, 404)

    async def test_tokens_survive_restart_but_not_history_deletion(self):
        url = self.issue()
        token = url.rsplit("/", 1)[1]
        with db.get_db() as conn:
            row = dict(conn.execute("SELECT * FROM download_links").fetchone())
        self.assertEqual(row["token_hash"], token_hash(token))
        self.assertNotIn(token, json.dumps(row))
        restarted = DownloadLinks(self.config, [self.folder, self.archive])
        self.assertEqual(restarted._resolve(token), self.path.resolve())
        db.delete_history_entry(self.index)
        self.assertEqual((await self.client.get(url)).status, 404)
        with db.get_db() as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM download_links").fetchone()[0], 0)

    async def test_ownership_is_checked_when_issuing_and_serving(self):
        with self.assertRaises(DownloadLinkError):
            self.links.issue(self.did, 456, self.path)
        url = self.issue()
        db.update_history_entry(self.index, owner_chat_id="456")
        self.assertEqual((await self.client.get(url)).status, 404)

    async def test_only_completed_files_under_storage_roots_can_be_shared(self):
        outside = self.root / "private.mp4"
        outside.write_bytes(b"secret")
        partial = self.folder / "unfinished.mp4"
        partial.write_bytes(b"unfinished")
        for path in (outside, partial, self.folder / "videos.json", self.folder):
            with self.assertRaises(DownloadLinkError):
                self.links.issue(self.did, 123, path)
        self.path.unlink()
        self.path.symlink_to(outside)
        with self.assertRaises(DownloadLinkError):
            self.links.issue(self.did, 123, self.path)
        for url in ("/", "/d/invalid", "/d/" + "a" * 43, "/d/../config.json"):
            self.assertEqual((await self.client.get(url)).status, 404)

    async def test_legacy_archive_ownership_and_moved_archive_are_supported(self):
        archive = self.archive / "gallery.zip"
        archive.write_bytes(b"archive")
        index = db.add_history_entry("https://example.test/gallery", "images/old")
        did = db.find_download_id_by_index(index)
        db.append_zip_part(did, str(self.root / "old" / archive.name))
        db.append_archive_message(did, "123", 17)
        self.assertTrue(self.links.issue(did, 123, archive)["url"])
        with self.assertRaises(DownloadLinkError):
            self.links.issue(did, 456, archive)

    async def test_ssd_directory_symlink_is_supported(self):
        storage = self.root / "ssd-videos"
        storage.symlink_to(self.folder, target_is_directory=True)
        links = DownloadLinks(self.config, [storage])
        self.assertTrue(links.issue(self.did, 123, storage / self.path.name)["url"])

    async def test_configuration_requires_https_and_bounds_expiration(self):
        for base in ("http://example.test", "https://user:password@example.test", "https://example.test/?secret=1"):
            with self.assertRaises(DownloadLinkError):
                DownloadLinks({"download_base_url": base}, [self.folder])
        for hours in (0, 169):
            with self.assertRaises(DownloadLinkError):
                DownloadLinks({**self.config, "download_link_ttl_hours": hours}, [self.folder])


class BotDownloadLinkTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        previous = Path.cwd()
        os.chdir(self.root)
        self.addCleanup(os.chdir, previous)
        (self.root / "config.json").write_text(json.dumps({
            "telegram_token": "123456789:ABCDEFGHIJKLMNOPQRSTUVWXYZ123456789",
            "download_base_url": "https://example.test/pixgrabber",
            "max_document_upload_size_mb": 1,
        }))
        for name, filename in [("HISTORY_DB_FILE", "history.sqlite3"), ("HISTORY_FILE", "history.json")]:
            patcher = patch.object(db, name, self.root / filename)
            patcher.start()
            self.addCleanup(patcher.stop)
        db.init_db()
        spec = importlib.util.spec_from_file_location("download_link_test_bot", ROOT / "bot.py")
        self.bot = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.bot)
        self.addAsyncCleanup(self.bot.bot.session.close)
        self.folder = self.root / "images/videos/test"
        self.folder.mkdir(parents=True)
        self.path = self.folder / "original.mp4"
        with self.path.open("wb") as f:
            f.truncate(2 * 1024 * 1024)
        save_video(self.folder, {"file": self.path.name, "title": "Large video"})
        self.index = db.add_history_entry("https://example.test/video", str(self.folder))
        db.update_history_entry(self.index, media_kind="video", owner_chat_id="123", status="done", image_count=1)
        self.did = db.find_download_id_by_index(self.index)
        self.message = SimpleNamespace(chat=SimpleNamespace(id=123, type="private"),
            answer=AsyncMock(), answer_video=AsyncMock(), answer_document=AsyncMock())

    async def test_large_video_gets_full_file_link_without_creating_zip_parts(self):
        with patch.object(self.bot, "prepare_video_parts", AsyncMock(side_effect=AssertionError("No archive needed"))):
            count = await self.bot.deliver_saved_videos(self.message, db.get_history_entry(self.index), as_document=False)
        self.assertEqual(count, 1)
        self.message.answer_document.assert_not_awaited()
        keyboard = self.message.answer.await_args.kwargs["reply_markup"]
        self.assertTrue(keyboard.inline_keyboard[0][0].url.startswith("https://example.test/pixgrabber/d/"))
        self.assertEqual(keyboard.inline_keyboard[1][0].callback_data, f"file_parts:{self.did}")

    async def test_foreign_chat_cannot_request_links_or_parts(self):
        self.message.chat.id = 456
        for name in ("file_links_callback", "file_parts_callback", "gallery_zip_callback"):
            callback = SimpleNamespace(data=f"file_links:{self.did}", message=self.message, answer=AsyncMock())
            await getattr(self.bot, name)(callback)
            self.assertTrue(callback.answer.await_args.kwargs["show_alert"])
        self.message.answer.assert_not_awaited()

    async def test_failed_telegram_delivery_revokes_new_link(self):
        self.message.answer.side_effect = RuntimeError("Telegram unavailable")
        with self.assertRaises(RuntimeError):
            await self.bot.send_file_link(self.message, self.did, self.path, "Example")
        with db.get_db() as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM download_links").fetchone()[0], 0)

    async def test_parts_button_preserves_telegram_archive_fallback(self):
        callback = SimpleNamespace(data=f"file_parts:{self.did}", message=self.message, answer=AsyncMock())
        with patch.object(self.bot, "send_video_parts", AsyncMock(return_value=True)) as send:
            await self.bot.file_parts_callback(callback)
        self.assertEqual(send.await_args.args[2], self.path)

    async def test_gallery_full_zip_callback_and_existing_parts_remain_separate(self):
        db.update_history_entry(self.index, media_kind="gallery", gallery_name="Gallery", image_count=2)
        for n in (1, 2):
            part = self.root / f"arhive/part-{n}.zip"
            with zipfile.ZipFile(part, "w") as archive:
                archive.writestr(f"{n}.jpg", bytes([n]) * 100)
            db.append_zip_part(self.did, str(part))
        before = db.get_history_entry(self.index)["zip_parts"]
        keyboard = self.bot.build_history_actions_keyboard(self.index, "https://example.test")
        callbacks = [button.callback_data for row in keyboard.inline_keyboard for button in row]
        for expected in (f"gallery_zip:{self.did}", f"file_links:{self.did}", f"resend:{self.index}"):
            self.assertIn(expected, callbacks)
        callback = SimpleNamespace(data=f"gallery_zip:{self.did}", message=self.message, answer=AsyncMock())
        await self.bot.gallery_zip_callback(callback)
        keyboard = self.message.answer.await_args.kwargs["reply_markup"]
        self.assertEqual(keyboard.inline_keyboard[0][0].text, "📦 Завантажити цільний ZIP")
        self.assertTrue(keyboard.inline_keyboard[0][0].url)
        self.assertEqual(keyboard.inline_keyboard[1][0].callback_data, f"file_parts:{self.did}")
        self.assertEqual(db.get_history_entry(self.index)["zip_parts"], before)
        self.message.answer_document.assert_not_awaited()
        callback.data = f"file_parts:{self.did}"
        with patch.object(self.bot, "send_existing_archive_from_history", AsyncMock()) as forward:
            await self.bot.file_parts_callback(callback)
        forward.assert_awaited_once_with(self.message, self.index)
        self.message.answer.reset_mock()
        callback.data = f"file_links:{self.did}"
        await self.bot.file_links_callback(callback)
        self.assertEqual(self.message.answer.await_count, 2)

    async def test_unavailable_full_gallery_reports_error_without_issuing_link(self):
        db.update_history_entry(self.index, media_kind="gallery")
        callback = SimpleNamespace(data=f"gallery_zip:{self.did}", message=self.message, answer=AsyncMock())
        await self.bot.gallery_zip_callback(callback)
        self.assertIn("немає частин", self.message.answer.await_args.args[0])
        with db.get_db() as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM download_links").fetchone()[0], 0)

    async def test_oversize_gallery_file_can_be_archived_and_shared_by_link(self):
        image = self.root / "images/large.jpg"
        image.write_bytes(os.urandom(2 * 1024 * 1024))
        db.update_history_entry(self.index, media_kind="gallery")
        parts = list(self.bot.create_sized_zip_parts(image.parent, [image], "large", 1, 1024 * 1024))
        self.assertEqual(len(parts), 1)
        archive = parts[0][0]
        db.append_zip_part(self.did, str(archive))
        await self.bot.send_single_archive_part(self.message, archive, "Large gallery", 1, 1, self.index)
        self.message.answer_document.assert_not_awaited()
        self.assertIn("Завантажити", self.message.answer.await_args.kwargs["reply_markup"].inline_keyboard[0][0].text)
