import asyncio
import io
import os
import tempfile
import time
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from aiohttp.test_utils import TestClient, TestServer

import db
from download_links import DownloadLinks, DownloadLinkError


class GalleryArchiveTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        for name, filename in [("HISTORY_DB_FILE", "history.sqlite3"), ("HISTORY_FILE", "history.json")]:
            patcher = patch.object(db, name, self.root / filename)
            patcher.start()
            self.addCleanup(patcher.stop)
        db.init_db()
        self.archive = self.root / "arhive"
        self.archive.mkdir()
        self.config = {"download_base_url": "https://example.test"}
        self.links = DownloadLinks(self.config, [self.archive], archive_root=self.archive)
        self.index = db.add_history_entry("https://example.test/gallery", str(self.root / "images"))
        db.update_history_entry(self.index, status="done", owner_chat_id="123", gallery_name="Галерея / example")
        self.did = db.find_download_id_by_index(self.index)
        self.parts = []
        self.client = TestClient(TestServer(self.links.application()))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)

    def part(self, files):
        path = self.archive / f"part-{len(self.parts)+1}.zip"
        with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
            for name, data in files:
                archive.writestr(name, data)
        self.parts.append(path)
        db.append_zip_part(self.did, str(path))
        return path

    async def prepare(self):
        return await asyncio.to_thread(self.links.prepare_gallery_archive, self.did, 123)

    async def test_full_zip_contains_all_original_media_and_preserves_parts_and_history(self):
        self.part([("nested/one.jpg", b"original image"), ("meta.json", b"private metadata")])
        self.part([("two.png", b"second image"), ("animation.mp4", b"original animation")])
        db.update_history_entry(self.index, image_count=3)
        db.append_archive_message(self.did, "123", 42)
        before = db.get_history_entry(self.index)
        originals = [p.read_bytes() for p in self.parts]
        path = await self.prepare()
        with zipfile.ZipFile(path) as archive:
            self.assertIsNone(archive.testzip())
            self.assertEqual(archive.namelist(), ["one.jpg", "two.png", "animation.mp4"])
            self.assertEqual([archive.read(n) for n in archive.namelist()],
                             [b"original image", b"second image", b"original animation"])
        self.assertEqual([p.read_bytes() for p in self.parts], originals)
        self.assertEqual(db.get_history_entry(self.index), before)

    async def test_full_zip_http_download_ranges_and_ownership(self):
        self.part([("one.jpg", b"first")])
        self.part([("two.jpg", b"second")])
        path = await self.prepare()
        link = self.links.issue(self.did, 123, path)
        url = "/d/" + link["url"].rsplit("/", 1)[1]
        response = await self.client.get(url)
        self.assertEqual(response.status, 200)
        body = await response.read()
        with zipfile.ZipFile(io.BytesIO(body)) as archive:
            self.assertEqual(len(archive.namelist()), 2)
        response = await self.client.get(url, headers={"Range": "bytes=-32"})
        self.assertEqual(response.status, 206)
        self.assertEqual(await response.read(), body[-32:])
        for operation in (lambda: self.links.issue(self.did, 456, path),
                          lambda: self.links.prepare_gallery_archive(self.did, 456)):
            with self.assertRaises(DownloadLinkError):
                operation()
        db.delete_history_entry(self.index)
        self.assertEqual((await self.client.get(url)).status, 404)

    async def test_duplicate_and_unsafe_member_names_preserve_every_image_without_paths(self):
        self.part([("../same.jpg", b"first"), ("/same.jpg", b"second")])
        self.part([("nested\\SAME.jpg", b"third"), ("same_2.jpg", b"fourth")])
        with zipfile.ZipFile(await self.prepare()) as archive:
            names = archive.namelist()
            self.assertEqual(len({n.casefold() for n in names}), 4)
            self.assertTrue(all("/" not in n and "\\" not in n and ".." not in n for n in names))
            self.assertEqual([archive.read(n) for n in names], [b"first", b"second", b"third", b"fourth"])

    async def test_cached_archive_survives_restart_and_concurrent_requests_reuse_it(self):
        self.part([("one.jpg", b"first")])
        paths = await asyncio.gather(self.prepare(), self.prepare(), self.prepare())
        self.assertEqual(len(set(paths)), 1)
        modified = paths[0].stat().st_mtime_ns
        restarted = DownloadLinks(self.config, [self.archive], archive_root=self.archive)
        self.assertEqual(restarted.prepare_gallery_archive(self.did, 123), paths[0])
        self.assertEqual(paths[0].stat().st_mtime_ns, modified)
        self.assertEqual(len(list(self.links.gallery_archives.cache.glob("*.zip"))), 1)

    async def test_changed_parts_rebuild_cache_and_invalidate_old_link(self):
        source = self.part([("one.jpg", b"first")])
        old = await self.prepare()
        link = self.links.issue(self.did, 123, old)
        with zipfile.ZipFile(source, "w") as archive:
            archive.writestr("two.jpg", b"replacement content")
        new = await self.prepare()
        self.assertNotEqual(new, old)
        response = await self.client.get("/d/" + link["url"].rsplit("/", 1)[1])
        self.assertEqual(response.status, 404)
        with zipfile.ZipFile(new) as archive:
            self.assertEqual(archive.read("two.jpg"), b"replacement content")

    async def test_missing_corrupt_incomplete_and_outside_parts_never_publish_partial_archive(self):
        first = self.part([("one.jpg", b"first")])
        second = self.part([("two.jpg", b"second")])
        good = second.read_bytes()
        for case in ("missing", "corrupt", "outside", "in_progress", "missing_images"):
            with self.subTest(case=case):
                second.unlink(missing_ok=True)
                second.write_bytes(good)
                db.update_history_entry(self.index, status="done", image_count=2)
                if case == "missing": second.unlink()
                if case == "corrupt": second.write_bytes(b"not a ZIP")
                if case == "outside":
                    external = self.root / "private.zip"
                    external.write_bytes(good)
                    second.unlink()
                    second.symlink_to(external)
                if case == "in_progress": db.update_history_entry(self.index, status="in_progress")
                if case == "missing_images": db.update_history_entry(self.index, image_count=3)
                with self.assertRaises(DownloadLinkError):
                    await self.prepare()
                cache = self.links.gallery_archives.cache
                self.assertFalse(list(cache.glob("*.zip")))
                self.assertFalse(list(cache.glob("*.tmp")))
                self.assertTrue(first.exists())

    async def test_streaming_read_failure_removes_temporary_file_and_keeps_parts(self):
        source = self.part([("one.jpg", b"original")])
        with patch("gallery_archives.shutil.copyfileobj", side_effect=zipfile.BadZipFile("CRC failed")):
            with self.assertRaises(DownloadLinkError):
                await self.prepare()
        self.assertTrue(source.exists())
        self.assertEqual(list(self.links.gallery_archives.cache.iterdir()), [])

    async def test_source_change_during_copy_never_publishes_stale_archive(self):
        source = self.part([("one.jpg", b"original")])
        from shutil import copyfileobj
        def changed_copy(reader, writer, length):
            copyfileobj(reader, writer, length)
            info = source.stat()
            os.utime(source, ns=(info.st_atime_ns, info.st_mtime_ns + 1000000))
        with patch("gallery_archives.shutil.copyfileobj", side_effect=changed_copy):
            with self.assertRaisesRegex(DownloadLinkError, "змінилися"):
                await self.prepare()
        self.assertEqual(list(self.links.gallery_archives.cache.iterdir()), [])

    async def test_cache_directory_cannot_escape_archive_storage(self):
        self.part([("one.jpg", b"original")])
        outside = self.root / "private"
        outside.mkdir()
        self.links.gallery_archives.cache.symlink_to(outside, target_is_directory=True)
        with self.assertRaises(DownloadLinkError):
            await self.prepare()
        self.assertEqual(list(outside.iterdir()), [])

    async def test_changed_expected_image_count_invalidates_cached_archive(self):
        self.part([("one.jpg", b"original")])
        await self.prepare()
        db.update_history_entry(self.index, image_count=2)
        with self.assertRaisesRegex(DownloadLinkError, "не всі зображення"):
            await self.prepare()

    async def test_free_space_is_checked_before_building(self):
        self.part([("one.jpg", b"first")])
        with patch("gallery_archives.shutil.disk_usage", return_value=SimpleNamespace(free=0)):
            with self.assertRaisesRegex(DownloadLinkError, "недостатньо"):
                await self.prepare()
        self.assertEqual(list(self.links.gallery_archives.cache.iterdir()), [])

    async def test_cleanup_keeps_archives_with_active_links_and_never_removes_parts(self):
        source = self.part([("one.jpg", b"first")])
        archive = await self.prepare()
        old = time.time() - 2 * self.links.ttl
        os.utime(archive, (old, old))
        os.utime(source, (old, old))
        # Updating the source timestamp changes its cache identity; keep a valid
        # lease on the first archive while another gallery is being prepared.
        entry = db.download_link_entry(self.did, 123)
        replacement = self.links.gallery_archives.target(entry)
        archive.rename(replacement)
        link = self.links.issue(self.did, 123, replacement)
        second_index = db.add_history_entry("https://example.test/second", "images/second")
        db.update_history_entry(second_index, status="done", owner_chat_id="123")
        second_id = db.find_download_id_by_index(second_index)
        db.append_zip_part(second_id, str(source))
        self.links.prepare_gallery_archive(second_id, 123)
        self.assertTrue(replacement.exists())
        db.revoke_download_link(link["token_hash"])
        self.links.prepare_gallery_archive(second_id, 123)
        self.assertFalse(replacement.exists())
        self.assertTrue(source.exists())

    async def test_moved_legacy_parts_can_be_combined_for_original_chat(self):
        source = self.part([("one.jpg", b"first")])
        db.update_history_entry(self.index, owner_chat_id="", zip_parts=[str(self.root / "old" / source.name)])
        db.append_archive_message(self.did, "123", 42)
        path = await self.prepare()
        self.assertTrue(self.links.issue(self.did, 123, path)["url"])

    async def test_copy_uses_bounded_reads_and_zip64(self):
        data = os.urandom(2 * 1024 * 1024 + 123)
        self.part([("large.jpg", data)])
        real_read = zipfile.ZipExtFile.read
        sizes = []
        def read(stream, size=-1):
            sizes.append(size)
            self.assertGreater(size, 0)
            self.assertLessEqual(size, 1024 * 1024)
            return real_read(stream, size)
        with patch.object(zipfile.ZipExtFile, "read", read):
            path = await self.prepare()
        self.assertGreaterEqual(len(sizes), 3)
        with zipfile.ZipFile(path) as archive:
            self.assertEqual(archive.read("large.jpg"), data)
            self.assertGreaterEqual(archive.getinfo("large.jpg").extract_version, 45)
