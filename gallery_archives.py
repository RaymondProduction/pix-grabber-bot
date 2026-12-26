"""Build one downloadable gallery ZIP without changing its Telegram parts."""

import hashlib
import json
import os
import re
import shutil
import stat
import tempfile
import threading
import time
import zipfile
import zlib
from pathlib import Path, PurePosixPath

from media_support import ANIMATION_EXTENSIONS


MEDIA_EXTENSIONS = {'.jpg', '.jpeg', '.png', '.gif', '.webp', '.bmp'} | ANIMATION_EXTENSIONS


class GalleryArchiveError(ValueError):
    pass


class GalleryArchives:
    def __init__(self, archive_root, validate_file):
        self.archive_root = Path(archive_root)
        self.cache = self.archive_root / "full-galleries"
        self.validate_file = validate_file
        # Serialize disk work, including callers running in separate worker threads.
        self.lock = threading.Lock()

    def sources(self, entry):
        if entry["media_kind"] != "gallery" or entry["status"] != "done":
            raise GalleryArchiveError("Цільний ZIP доступний після завершення скачування галереї.")
        if not entry["zip_parts"]:
            raise GalleryArchiveError("На SSD немає частин цієї галереї. Можна переслати збережені частини з Telegram або скачати галерею наново.")
        sources = []
        for value in entry["zip_parts"]:
            path = Path(value)
            if not path.exists() and not path.is_symlink():
                path = self.archive_root / path.name
            if path.suffix.lower() != ".zip":
                raise GalleryArchiveError("Не всі частини галереї є ZIP-архівами.")
            try:
                resolved, info = self.validate_file(path)
            except ValueError as error:
                raise GalleryArchiveError("Частина галереї відсутня на SSD або недоступна. Цільний ZIP не створено. Частини в Telegram залишаються доступними.") from error
            sources.append((resolved, info.st_size, info.st_mtime_ns))
        return sources

    def target(self, entry, sources=None):
        sources = self.sources(entry) if sources is None else sources
        signature = hashlib.sha256(json.dumps(
            {"image_count": entry.get("image_count", 0),
             "parts": [(str(path), size, modified) for path, size, modified in sources]},
            ensure_ascii=True, separators=(",", ":"),
        ).encode()).hexdigest()[:24]
        title = re.sub(r'[^\w .-]', '_', entry.get("gallery_name") or "gallery")
        title = title.encode("utf-8")[:100].decode("utf-8", errors="ignore").strip(" .") or "gallery"
        return self.cache / f"{title}-{entry['id']}-{signature}-full.zip"

    def cleanup(self, active_paths, keep_seconds, *, keep=None):
        cutoff = time.time() - keep_seconds
        for path in self.cache.iterdir():
            if path == keep or path.suffix not in {".zip", ".tmp"} or path.is_symlink():
                continue
            try:
                if str(path.resolve()) not in active_paths and path.stat().st_mtime < cutoff:
                    path.unlink()
            except OSError:
                pass  # A failed cache eviction must not prevent downloading.

    @staticmethod
    def members(archive):
        for info in archive.infolist():
            if info.is_dir() or Path(info.filename).suffix.lower() not in MEDIA_EXTENSIONS:
                continue
            if stat.S_ISLNK(info.external_attr >> 16):
                raise GalleryArchiveError("Архів містить посилання замість файла зображення.")
            yield info

    def prepare(self, entry, active_paths, keep_seconds):
        with self.lock:
            temporary = None
            try:
                sources = self.sources(entry)
                target = self.target(entry, sources)
                self.cache.mkdir(parents=True, exist_ok=True)
                if not self.cache.resolve().is_relative_to(self.archive_root.resolve()):
                    raise GalleryArchiveError("Каталог цільних архівів недоступний у сховищі.")
                self.cleanup(active_paths(), keep_seconds, keep=target)
                if target.exists() and not target.is_symlink():
                    self.validate_file(target)
                    return target

                total_size = count = 0
                for path, _, _ in sources:
                    with zipfile.ZipFile(path) as archive:
                        for info in self.members(archive):
                            total_size += info.file_size
                            count += 1
                if not count:
                    raise GalleryArchiveError("У збережених частинах немає зображень або анімацій.")
                if count < entry.get("image_count", 0):
                    raise GalleryArchiveError("На SSD збережено не всі зображення цієї галереї. Цільний ZIP не створено; можна переслати частини з Telegram.")
                if shutil.disk_usage(self.cache).free < total_size + count * 1024 + 64 * 1024 ** 2:
                    raise GalleryArchiveError("На SSD недостатньо вільного місця для цільного ZIP. Частини залишаються доступними.")

                descriptor, name = tempfile.mkstemp(prefix=".gallery-", suffix=".tmp", dir=self.cache)
                os.close(descriptor)
                temporary = Path(name)
                used_names = set()
                # Images are already compressed. Storing them avoids expensive
                # recompression on the Pi; ZIP64 supports archives above 4 GiB.
                with zipfile.ZipFile(temporary, "w", zipfile.ZIP_STORED, allowZip64=True) as output:
                    for path, _, _ in sources:
                        with zipfile.ZipFile(path) as archive:
                            for info in self.members(archive):
                                filename = PurePosixPath(info.filename.replace("\\", "/")).name
                                filename = re.sub(r'[\x00-\x1f<>:"/\\|?*]', '_', filename)
                                candidate, number = filename, 2
                                while candidate.casefold() in used_names:
                                    candidate = f"{Path(filename).stem}_{number}{Path(filename).suffix}"
                                    number += 1
                                used_names.add(candidate.casefold())
                                with archive.open(info) as source, output.open(candidate, "w", force_zip64=True) as destination:
                                    shutil.copyfileobj(source, destination, length=1024 * 1024)
                if self.sources(entry) != sources:
                    raise GalleryArchiveError("Частини галереї змінилися під час підготовки. Спробуй ще раз.")
                os.replace(temporary, target)
                return target
            except (OSError, zipfile.BadZipFile, RuntimeError, NotImplementedError, zlib.error) as error:
                raise GalleryArchiveError("Не вдалося зібрати цільний ZIP. Перевір вільне місце та цілісність частин; пересилання з Telegram залишається доступним.") from error
            finally:
                if temporary is not None:
                    temporary.unlink(missing_ok=True)
