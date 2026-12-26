"""Expiring bearer links for completed files, served behind the existing HTTPS proxy."""

import asyncio
import hashlib
import re
import secrets
import stat
import time
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote, urlsplit

from aiohttp import web

import db
from gallery_archives import GalleryArchives, GalleryArchiveError
from video_support import saved_videos


class DownloadLinkError(ValueError):
    pass


def token_hash(token: str) -> str:
    return hashlib.sha256(token.encode("ascii")).hexdigest()


class OriginalFileResponse(web.FileResponse):
    async def prepare(self, request):
        # FileResponse otherwise negotiates neighboring .gz/.br files. A link
        # grants access to exactly one original, never to another representation.
        headers = request.headers.copy()
        headers.popall("Accept-Encoding", None)
        return await super().prepare(request.clone(headers=headers))


class DownloadLinks:
    def __init__(self, config: dict, roots, *, archive_root=None):
        self.base_url = str(config.get("download_base_url") or "").rstrip("/")
        self.enabled = bool(self.base_url)
        if self.enabled:
            url = urlsplit(self.base_url)
            if (url.scheme != "https" or not url.hostname or url.username or url.password
                    or url.query or url.fragment or any(c.isspace() for c in self.base_url)):
                raise DownloadLinkError("download_base_url must be an HTTPS URL without credentials or query parameters")
        self.ttl = int(config.get("download_link_ttl_hours", 24)) * 3600
        if not 3600 <= self.ttl <= 7 * 86400:
            raise DownloadLinkError("download_link_ttl_hours must be between 1 and 168")
        self.port = int(config.get("download_http_port", 8551))
        if not 1 <= self.port <= 65535:
            raise DownloadLinkError("Invalid download_http_port")
        self.roots = tuple(Path(root).absolute() for root in roots)
        self.archive_root = Path(archive_root) if archive_root is not None else None
        self.gallery_archives = GalleryArchives(self.archive_root, self._file) if self.archive_root is not None else None

    def _file(self, path: Path):
        try:
            if path.is_symlink():
                raise DownloadLinkError("File symlinks cannot be shared")
            resolved = path.resolve(strict=True)
            if not any(resolved.is_relative_to(root.resolve(strict=True)) for root in self.roots if root.exists()):
                raise DownloadLinkError("File is outside download storage")
            info = resolved.stat()
            if not stat.S_ISREG(info.st_mode):
                raise DownloadLinkError("Only regular files can be downloaded")
            return resolved, info
        except (OSError, RuntimeError) as error:
            raise DownloadLinkError("File is unavailable on storage") from error

    def _authorized_file(self, download_id: int, chat_id: int, path: Path):
        entry = db.download_link_entry(download_id, chat_id)
        if entry is None:
            raise DownloadLinkError("Download does not belong to this chat")
        resolved, info = self._file(path)
        if entry["media_kind"] == "video":
            folder = Path(entry["download_dir"])
            candidates = [folder / item["file"] for item in saved_videos(folder)]
        else:
            candidates = [Path(p) for p in entry["zip_parts"] if Path(p).suffix.lower() == ".zip"]
            if self.archive_root is not None:
                candidates += [self.archive_root / path.name for path in candidates if not path.exists()]
        if not any(candidate.resolve() == resolved for candidate in candidates):
            try:
                is_full_gallery = (entry["media_kind"] == "gallery" and self.gallery_archives is not None
                                   and self.gallery_archives.target(entry).resolve() == resolved)
            except GalleryArchiveError:
                is_full_gallery = False
            if not is_full_gallery:
                raise DownloadLinkError("File is not a completed download")
        return resolved, info

    def prepare_gallery_archive(self, download_id: int, chat_id: int) -> Path:
        entry = db.download_link_entry(download_id, chat_id)
        if entry is None or not self.enabled or self.gallery_archives is None:
            raise DownloadLinkError("Цільний архів недоступний у цьому чаті.")
        try:
            return self.gallery_archives.prepare(entry, lambda: db.active_download_paths(int(time.time())), self.ttl)
        except GalleryArchiveError as error:
            raise DownloadLinkError(str(error)) from error

    def issue(self, download_id: int, chat_id: int, path: Path) -> dict:
        # Cache cleanup and issuing a new lease must agree on active links.
        gallery = self.gallery_archives
        guard = gallery.lock if gallery and path.parent.resolve() == gallery.cache.resolve() else nullcontext()
        with guard:
            return self._issue(download_id, chat_id, path)

    def _issue(self, download_id: int, chat_id: int, path: Path) -> dict:
        if not self.enabled:
            raise DownloadLinkError("Direct downloads are not configured")
        resolved, info = self._authorized_file(download_id, chat_id, path)
        token = secrets.token_urlsafe(32)
        now = int(time.time())
        expires = now + self.ttl
        digest = token_hash(token)
        db.save_download_link(digest, download_id, chat_id, str(resolved),
                              info.st_size, info.st_mtime_ns, expires, now)
        return {"url": f"{self.base_url}/d/{token}", "token_hash": digest,
                "expires_at": expires, "size": info.st_size, "filename": resolved.name}

    def _resolve(self, token: str) -> Path:
        if not re.fullmatch(r"[A-Za-z0-9_-]{43}", token):
            raise DownloadLinkError("Invalid link")
        row = db.get_download_link(token_hash(token), int(time.time()))
        if row is None:
            raise DownloadLinkError("Link expired or revoked")
        resolved, info = self._authorized_file(row["download_id"], int(row["chat_id"]), Path(row["path"]))
        if info.st_size != row["size"] or info.st_mtime_ns != row["mtime_ns"]:
            raise DownloadLinkError("File changed after this link was issued")
        return resolved

    async def serve(self, request):
        try:
            path = await asyncio.to_thread(self._resolve, request.match_info["token"])
        except DownloadLinkError:
            raise web.HTTPNotFound(text="Посилання недійсне або прострочене. Отримай нове в історії бота.")
        filename = quote(path.name, safe="")
        return OriginalFileResponse(path, headers={
            "Content-Type": "application/octet-stream",
            "Content-Disposition": f"attachment; filename=download{path.suffix}; filename*=UTF-8''{filename}",
            "Cache-Control": "private, no-store",
            "Referrer-Policy": "no-referrer",
            "X-Content-Type-Options": "nosniff",
            "X-Robots-Tag": "noindex, nofollow, noarchive",
        })

    def application(self):
        app = web.Application(client_max_size=1024)
        app.router.add_get("/d/{token}", self.serve)
        return app

    async def start(self):
        if not self.enabled:
            return None
        # Bearer tokens must not appear in HTTP access logs. Only Apache can
        # reach this listener; the proxy supplies public HTTPS.
        runner = web.AppRunner(self.application(), access_log=None)
        await runner.setup()
        try:
            await web.TCPSite(runner, "127.0.0.1", self.port).start()
        except Exception:
            await runner.cleanup()
            raise
        return runner
