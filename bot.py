import asyncio
import io
import json
import logging
import re
import html
import signal
import zipfile
import shutil
import sys
import os
import time
from collections import deque
from typing import Optional
from types import SimpleNamespace
from pathlib import Path
from datetime import datetime, timedelta
from urllib.parse import urlparse

try:
    from PIL import Image
except ImportError:
    Image = None

from aiogram import Bot, Dispatcher, types
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command
from aiogram.exceptions import TelegramAPIError, TelegramEntityTooLarge
from aiogram import F
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton

import db
from download_links import DownloadLinks, DownloadLinkError
from pixiv_auth import PixivAuth, PixivAuthError, is_oauth_response, is_pixiv_url
from media_support import ANIMATION_EXTENSIONS, PIXIV_POSTPROCESSORS, DownloadActivity, probe_animation
from author_metadata import GALLERY_AUTHOR_POSTPROCESSOR, clean, parse_gallery_authors, source_platform, write_author_sidecar
from video_auth import VideoAuth, VideoAuthError, PLATFORMS, CookieUploadBuffer, check_cookie_size
from video_delivery import VideoDeliveryError, prepare_video_parts, create_video_preview
from video_support import (
    VideoDownloadError, video_platform, video_root, ensure_video_storage,
    saved_videos, download_video,
)

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

with open('config.json', 'r', encoding='utf-8') as f:
    CONFIG = json.load(f)

bot = Bot(token=CONFIG["telegram_token"], default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()
pixiv_auth = PixivAuth()
video_auth = VideoAuth()
VIDEO_PLATFORMS = {**PLATFORMS, "xvideos": "XVideos"}

BASE_DOWNLOAD_DIR = Path("images")
BASE_DOWNLOAD_DIR.mkdir(exist_ok=True)
VIDEO_DOWNLOAD_DIR = video_root(BASE_DOWNLOAD_DIR, CONFIG.get("video_download_dir", ""))
MAX_VIDEO_UPLOAD_SIZE = int(CONFIG.get("max_video_upload_size_mb", 49)) * 1024 * 1024
MAX_DOCUMENT_UPLOAD_SIZE = int(CONFIG.get("max_document_upload_size_mb", 49)) * 1024 * 1024
video_delivery_lock = asyncio.Lock()

ARCHIVE_DIR = Path("arhive")
ARCHIVE_DIR.mkdir(exist_ok=True)
download_links = DownloadLinks(CONFIG, (BASE_DOWNLOAD_DIR, VIDEO_DOWNLOAD_DIR, ARCHIVE_DIR),
                               archive_root=ARCHIVE_DIR)

HISTORY_PAGE_SIZE = db.HISTORY_PAGE_SIZE

PENDING_PARTIAL_REQUESTS = {}
PENDING_SEARCH_REQUESTS = set()
PENDING_DELETE_REQUESTS = {}  # user_id -> history_index
PENDING_HISTORY_PAGE_REQUESTS = {}  # user_id -> "plain" | "preview"
LAST_HISTORY_PAGE = {}  # user_id -> {"plain": page, "preview": page}
PENDING_WEBP_REQUESTS = {}  # user_id -> {"image_refs", "selected_indexes", "message", "history_index"}
download_queue: Optional[asyncio.Queue] = None
queue_worker_started = False
active_downloads = 0

IMAGE_EXTENSIONS = {'.jpg', '.jpeg', '.png', '.gif', '.webp', '.bmp'}
MEDIA_EXTENSIONS = IMAGE_EXTENSIONS | ANIMATION_EXTENSIONS
MAX_ARCHIVE_PART_SIZE = int(CONFIG.get("max_archive_part_size_mb", 45)) * 1024 * 1024
ARCHIVE_FLUSH_RATIO = float(CONFIG.get("archive_flush_ratio", 0.90))
ARCHIVE_FLUSH_SIZE = max(1, int(MAX_ARCHIVE_PART_SIZE * ARCHIVE_FLUSH_RATIO))
STALL_TIMEOUT = int(CONFIG.get("stall_timeout_sec", 20))
PIXIV_STALL_TIMEOUT = int(CONFIG.get("pixiv_stall_timeout_sec", 300))
AUTO_RESUME_ENABLED = bool(CONFIG.get("auto_resume_enabled", True))
AUTO_RESUME_RETRY_DELAYS = [5 * 60, 15 * 60, 40 * 60, 2 * 60 * 60, 4 * 60 * 60, 8 * 60 * 60]
AUTO_RESUME_MAX_RETRIES = int(CONFIG.get("auto_resume_max_retries", len(AUTO_RESUME_RETRY_DELAYS)))


def get_auto_resume_delay(retry_count: int) -> int:
    return AUTO_RESUME_RETRY_DELAYS[min(max(retry_count, 1) - 1, len(AUTO_RESUME_RETRY_DELAYS) - 1)]


def format_auto_resume_delay(seconds: int) -> str:
    if seconds < 3600:
        return f"{seconds // 60} хв"
    hours = seconds // 3600
    return f"{hours} год"


def has_background_resumes() -> bool:
    try:
        return db.has_interrupted_downloads()
    except Exception:
        return False


def get_download_queue() -> asyncio.Queue:
    global download_queue
    if download_queue is None:
        download_queue = asyncio.Queue()
    return download_queue


def build_pixiv_login_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔐 Підключити Pixiv", callback_data="pixiv_login")],
    ])


async def start_pixiv_login(message: types.Message, gallery_url: Optional[str] = None):
    if message.chat.type != "private":
        await message.answer("Підключення Pixiv доступне в особистому чаті з ботом. Надішли там /pixiv_login.")
        return
    video_auth.pending.pop(message.chat.id, None)
    try:
        session = pixiv_auth.begin(message.chat.id, gallery_url)
    except PixivAuthError as e:
        await message.answer(str(e))
        return
    PENDING_SEARCH_REQUESTS.discard(message.chat.id)
    for pending in (PENDING_PARTIAL_REQUESTS, PENDING_DELETE_REQUESTS,
                    PENDING_HISTORY_PAGE_REQUESTS, PENDING_WEBP_REQUESTS):
        pending.pop(message.chat.id, None)
    await message.answer(
        "🔐 <b>Підключення Pixiv</b>\n\n"
        "1. Відкрий посилання нижче у звичайному браузері на комп’ютері.\n"
        "2. До входу натисни <b>F12</b> і відкрий вкладку <b>Мережа (Network)</b>.\n"
        "3. Увійди у свій обліковий запис Pixiv.\n"
        "4. Знайди останній запит <code>callback?state=…</code>.\n"
        "5. Скопіюй параметр <code>code</code> і надішли його сюди. "
        "Можна надіслати повну адресу цього запиту.\n\n"
        "⏱ Код діє приблизно <b>30 секунд після входу</b> — надішли його одразу.\n"
        "Використовуй саме посилання з цього повідомлення.\n"
        "Для скасування: /cancel.",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🌐 Увійти в Pixiv", url=session.login_url)],
            [InlineKeyboardButton(text="✖️ Скасувати вхід", callback_data="pixiv_login_cancel")],
        ]),
    )


async def request_pixiv_login(message: types.Message, url: str):
    if message.chat.id <= 0:
        await message.answer("Для завантаження з Pixiv надішли це посилання в особистий чат із ботом.")
        return
    pixiv_auth.pending_urls[message.chat.id] = url
    await message.answer(
        "🔐 Для завантаження потрібен вхід у Pixiv. Натисни кнопку — я надішлю інструкцію українською.",
        reply_markup=build_pixiv_login_keyboard(),
    )


def get_site_config(url: str):
    url_lower = url.lower()
    for domain, cfg in CONFIG.get("sites", {}).items():
        if domain in url_lower:
            return cfg
    return CONFIG.get("default", {})


def normalize_gallery_url(url: str) -> str:
    parsed = urlparse(url.strip())
    return parsed._replace(fragment="").geturl().rstrip("/")


def resolve_zip_part_path(path: Path) -> Path:
    if path.exists():
        return path

    archive_candidate = ARCHIVE_DIR / path.name
    if archive_candidate.exists():
        return archive_candidate

    try:
        matches = sorted(ARCHIVE_DIR.glob(f"{path.stem}*{path.suffix}"))
        if matches:
            return matches[0]
    except Exception as e:
        logging.error(f"Не вдалося знайти архів {path.name} у {ARCHIVE_DIR}: {e}")

    return path


def get_zip_parts(entry: dict) -> list[Path]:
    zip_parts = entry.get("zip_parts") or []
    if zip_parts:
        return [resolve_zip_part_path(Path(p)) for p in zip_parts]
    if entry.get("zip_path"):
        return [resolve_zip_part_path(Path(entry["zip_path"]))]
    return []


def get_image_refs_from_zip_parts(zip_parts: list[Path]) -> list[dict]:
    image_refs = []
    for zip_path in zip_parts:
        with zipfile.ZipFile(zip_path, 'r') as zf:
            for name in zf.namelist():
                if Path(name).suffix.lower() in MEDIA_EXTENSIONS and not name.endswith('/'):
                    image_refs.append({"zip_path": str(zip_path), "image_name": name})
    return image_refs


def get_image_names_from_zip(zip_path: Path) -> list[str]:
    with zipfile.ZipFile(zip_path, 'r') as zf:
        return [
            name for name in zf.namelist()
            if Path(name).suffix.lower() in MEDIA_EXTENSIONS and not name.endswith('/')
        ]


def get_image_messages(entry: dict) -> list[dict]:
    return entry.get("image_messages") or []


def prepare_partial_request(entry: dict, index: int) -> Optional[dict]:
    zip_parts = get_zip_parts(entry)
    image_messages = get_image_messages(entry)
    existing_zip_parts = [p for p in zip_parts if p.exists()]

    image_refs = []
    if existing_zip_parts:
        try:
            image_refs = get_image_refs_from_zip_parts(existing_zip_parts)
        except Exception as e:
            logging.error(f"Не вдалося прочитати ZIP parts: {e}")

    if not image_refs and not image_messages:
        return None

    image_count = len(image_refs) if image_refs else len(image_messages)
    return {
        "history_index": index,
        "zip_parts": [str(p) for p in existing_zip_parts],
        "image_count": image_count,
        "prefer_telegram_history": bool(image_messages),
    }


def make_unique_path(target_path: Path) -> Path:
    if not target_path.exists():
        return target_path
    stem, suffix, parent = target_path.stem, target_path.suffix, target_path.parent
    counter = 1
    while True:
        candidate = parent / f"{stem}_{counter}{suffix}"
        if not candidate.exists():
            return candidate
        counter += 1


def split_images_by_size(images: list[Path], max_part_size: int) -> list[list[Path]]:
    parts, current_part, current_size = [], [], 0
    for img in images:
        img_size = img.stat().st_size
        if current_part and current_size + img_size > max_part_size:
            parts.append(current_part)
            current_part, current_size = [], 0
        current_part.append(img)
        current_size += img_size
    if current_part:
        parts.append(current_part)
    return parts


def create_zip_file(zip_path: Path, images: list[Path]):
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
        for img in images:
            zf.write(img, img.name)


def get_first_preview_image(images: list[Path]) -> Optional[Path]:
    existing = [img for img in images if img.exists() and img.suffix.lower() in MEDIA_EXTENSIONS]
    return sorted(existing, key=lambda x: x.name.lower())[0] if existing else None


def ensure_telegram_photo_compatible(data: bytes, filename: str) -> tuple[bytes, str]:
    """Telegram не вміє показувати превʼю для WebP (особливо анімованого),
    тож конвертуємо такі файли в PNG/JPEG перед відправкою як photo."""
    if Path(filename).suffix.lower() != '.webp':
        return data, filename

    if Image is None:
        logging.warning(f"Pillow не встановлено — не можу конвертувати {filename} з WebP")
        return data, filename

    try:
        with Image.open(io.BytesIO(data)) as img:
            img.seek(0)  # перший кадр, якщо WebP анімований
            if img.mode == 'P':
                img = img.convert('RGBA' if 'transparency' in img.info else 'RGB')
            elif img.mode not in ('RGB', 'RGBA'):
                img = img.convert('RGBA')

            out = io.BytesIO()
            if img.mode == 'RGBA':
                img.save(out, format='PNG')
                new_name = Path(filename).stem + '.png'
            else:
                img.save(out, format='JPEG', quality=95)
                new_name = Path(filename).stem + '.jpg'
            return out.getvalue(), new_name
    except Exception as e:
        logging.error(f"Не вдалося конвертувати WebP {filename} для Telegram: {e}")
        return data, filename


def get_gallery_folder_and_names(folder: Path) -> tuple[str, str]:
    gallery_folder = None
    for p in folder.rglob("*"):
        if p.is_dir():
            try:
                if any(img.is_file() and img.suffix.lower() in MEDIA_EXTENSIONS for img in p.iterdir()):
                    gallery_folder = p
                    break
            except Exception:
                continue
    gallery_name = (gallery_folder or folder).name
    safe_name = re.sub(r'[\\/*?:"<>|]', '_', gallery_name)[:120]
    return gallery_name, safe_name


def get_downloaded_images(folder: Path, include_animations: bool = True) -> list[Path]:
    extensions = MEDIA_EXTENSIONS if include_animations else IMAGE_EXTENSIONS
    return sorted(
        [f for f in folder.rglob("*.*") if f.is_file() and f.suffix.lower() in extensions],
        key=lambda x: x.stat().st_mtime
    )


def cleanup_images_after_zip(images: list[Path]):
    for img in images:
        try:
            if img.exists():
                img.unlink()
        except Exception as e:
            logging.error(f"Не вдалося видалити файл {img}: {e}")


def cleanup_all_downloaded_images(state: dict):
    cleanup_images_after_zip(state.get("pending_cleanup", []))
    state["pending_cleanup"] = []


def cleanup_download_folder(folder: Path):
    try:
        folder = folder.resolve()
        base_dir = BASE_DOWNLOAD_DIR.resolve()
        video_dir = VIDEO_DOWNLOAD_DIR.resolve()
        if folder == video_dir or video_dir in folder.parents or folder in video_dir.parents:
            return
        if folder == base_dir or base_dir not in folder.parents:
            return
        if folder.exists():
            shutil.rmtree(folder, ignore_errors=True)
            logging.info(f"[cleanup] Очищено робочу папку: {folder}")
    except Exception as e:
        logging.warning(f"[cleanup] Не вдалося очистити робочу папку {folder}: {e}")


def build_main_menu() -> InlineKeyboardMarkup:
    buttons = [
        [InlineKeyboardButton(text="📥 Грабувати всі відкладені", callback_data="grab_pending")],
        [InlineKeyboardButton(text="📋 Переглянути історію", callback_data="show_history")],
        [InlineKeyboardButton(text="🖼 Переглянути історію з превʼю", callback_data="show_history_preview")],
        [InlineKeyboardButton(text="🔎 Пошук в історії", callback_data="search_history")],
    ]
    if has_background_resumes():
        buttons.append([InlineKeyboardButton(text="⏳ Фонові докачки", callback_data="background_resumes")])
    buttons.append([InlineKeyboardButton(text="🛠 Службове меню", callback_data="service_menu")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def build_service_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔐 Підключити Pixiv", callback_data="pixiv_login")],
        [InlineKeyboardButton(text="🎬 Акаунти відеосервісів", callback_data="video_accounts")],
        [InlineKeyboardButton(text="⬇️ Скачати JSON з історією", callback_data="export_history_json")],
        [InlineKeyboardButton(text="🧹 Очистити дублікати", callback_data="dedup_history")],
        [InlineKeyboardButton(text="💾 Вільне місце на диску", callback_data="disk_usage")],
        [InlineKeyboardButton(text="⬅️ Назад", callback_data="back_to_start")]
    ])


def build_redownload_keyboard(url: str, chat_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔄 Скачати наново", callback_data=f"mode:new:{db.register_download_request(chat_id, url, pending=False)}")],
        [InlineKeyboardButton(text="⬅️ До історії", callback_data="show_history")]
    ])


def build_resume_keyboard(index: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⏩ Докачати", callback_data=f"resume:{index}")],
        [InlineKeyboardButton(text="🗑 Видалити з історії", callback_data=f"delete_history_item:{index}")],
        [InlineKeyboardButton(text="⬅️ До історії", callback_data="show_history")]
    ])


def build_history_actions_keyboard(index: int, url: str) -> InlineKeyboardMarkup:
    buttons = [
        [InlineKeyboardButton(text="📨 Переслати частинами в Telegram", callback_data=f"resend:{index}")],
        [InlineKeyboardButton(text="🖼 Фото й анімації зі скачаного", callback_data=f"all_photos:{index}")],
        [InlineKeyboardButton(text="🔗 Джерело", callback_data=f"get_url:{index}")],
        [InlineKeyboardButton(text="🗑 Видалити з історії", callback_data=f"delete_history_item:{index}")],
        [InlineKeyboardButton(text="⬅️ До історії", callback_data="show_history")]
    ]
    if download_links.enabled:
        download_id = db.find_download_id_by_index(index)
        buttons[0:0] = [
            [InlineKeyboardButton(text="📦 Завантажити цільний ZIP", callback_data=f"gallery_zip:{download_id}")],
            [InlineKeyboardButton(text="📂 Завантажити окремі ZIP-частини", callback_data=f"file_links:{download_id}")],
        ]
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def format_author_lines(entry: dict) -> str:
    """Use explicit roles: the legacy 'author' label can contain only an uploader."""
    def names(roles):
        labels = []
        for author in entry.get("authors") or []:
            if author.get("role") not in roles:
                continue
            name = clean(author.get("name") or author.get("username") or author.get("external_id"))
            username = clean(author.get("username")).lstrip("@")
            if username and name.lstrip("@").casefold() != username.casefold():
                name += f" (@{username})"
            if name and name not in labels:
                labels.append(name)
        text = ", ".join(labels) or "не вказано"
        # Keep both lines short enough for Telegram media captions as well.
        encoded = text.encode("utf-16-le", errors="replace")
        if len(encoded) > 320:
            text = encoded[:318].decode("utf-16-le", errors="ignore") + "…"
        return html.escape(text)

    return (f"✍️ Автор: {names({'artist', 'creator'})}\n"
            f"👤 Завантажив на сайт: {names({'uploader'})}\n")


def can_access_entry(entry: dict, chat_id: int) -> bool:
    return entry.get("media_kind") != "video" or entry.get("owner_chat_id") == str(chat_id)


def visible_history(chat_id: int, *, include_media: bool = False) -> list[dict]:
    history = db.load_history() if include_media else db.load_history_summary()
    return [dict(entry, _history_index=index) for index, entry in enumerate(history)
            if can_access_entry(entry, chat_id)]


@dp.callback_query.outer_middleware()
async def protect_video_history(handler, event, data):
    prefixes = {"history_item", "resend", "video_document", "all_photos", "partial", "resume", "get_url",
                "delete_history_item", "archive_item"}
    prefix, _, value = (event.data or "").partition(":")
    if prefix in prefixes:
        history = db.load_history_summary()
        if (not value.isdigit() or int(value) >= len(history) or not event.message
                or not can_access_entry(history[int(value)], event.message.chat.id)):
            await event.answer("Запис не знайдено в цьому чаті.", show_alert=True)
            return
    return await handler(event, data)


def build_video_history_keyboard(index: int, entry: dict) -> InlineKeyboardMarkup:
    buttons = [[InlineKeyboardButton(text="🎬 Надіслати відео", callback_data=f"resend:{index}")],
               [InlineKeyboardButton(text="📄 Надіслати файлом", callback_data=f"video_document:{index}")]]
    if download_links.enabled:
        buttons.insert(0, [InlineKeyboardButton(text="⬇️ Завантажити з Raspberry Pi",
                                               callback_data=f"file_links:{entry['_id']}")])
    if entry.get("status") == "interrupted":
        buttons.append([InlineKeyboardButton(text="⏩ Докачати", callback_data=f"resume:{index}")])
        platform = video_platform(entry.get("url", ""))
        if platform in PLATFORMS and int(entry.get("owner_chat_id") or 0) > 0:
            buttons.append([video_login_button(int(entry["owner_chat_id"]), platform)])
            buttons.append([video_retry_button(platform)])
    buttons.extend([
        [InlineKeyboardButton(text="🔗 Джерело", callback_data=f"get_url:{index}")],
        [InlineKeyboardButton(text="🗑 Видалити з історії", callback_data=f"delete_history_item:{index}")],
        [InlineKeyboardButton(text="⬅️ До історії", callback_data="show_history")],
    ])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def video_login_button(chat_id: int, platform: str) -> InlineKeyboardButton:
    action = "Оновити cookies" if video_auth.path(chat_id, platform).exists() else "Підключити"
    return InlineKeyboardButton(text=f"🔐 {action} {PLATFORMS[platform]}", callback_data=f"video_login:{platform}")


def video_retry_button(platform: str) -> InlineKeyboardButton:
    return InlineKeyboardButton(text=f"⏩ Докачати невдалі {PLATFORMS[platform]}",
                                callback_data=f"video_retry:{platform}")


def enqueue_video_retry(chat_id: int, entry: dict) -> bool:
    """Share the atomic claim across batch, individual and background retries."""
    global queue_worker_started
    platform = video_platform(entry["url"])
    if chat_id <= 0 or not platform:
        return False
    download_id = entry.get("id") or entry["_id"]
    folder = (Path(entry["download_dir"]) if entry["download_dir"] else
              VIDEO_DOWNLOAD_DIR / platform / str(chat_id) / f"retry_{download_id}")
    if not db.claim_video_retry(download_id, chat_id, str(folder)):
        return False
    get_download_queue().put_nowait((ChatMessageProxy(chat_id), entry["url"], download_id, folder))
    if not queue_worker_started:
        queue_worker_started = True
        asyncio.create_task(queue_worker())
    return True


def enqueue_failed_videos(chat_id: int, platform: str) -> int:
    """No awaits between claiming persistent jobs and adding them to the queue."""
    if chat_id <= 0 or platform not in PLATFORMS:
        raise VideoAuthError("Повторне завантаження з акаунтом доступне лише в особистому чаті.")
    if not video_auth.read(chat_id, platform):
        raise VideoAuthError(f"Спочатку підключи {PLATFORMS[platform]}.")
    entries = db.list_chat_video_downloads(chat_id)
    handled = {normalize_gallery_url(entry["url"]) for entry in entries
               if entry["status"] in ("done", "in_progress")}
    # For duplicate failures, prefer the job with more completed files, then the newest.
    candidates = []
    for entry in sorted(entries, key=lambda e: (e["image_count"], e["id"]), reverse=True):
        url = normalize_gallery_url(entry["url"])
        if (entry["status"] not in ("interrupted", "failed") or url in handled
                or video_platform(entry["url"]) != platform):
            continue
        handled.add(url)
        candidates.append(entry)
    return sum(enqueue_video_retry(chat_id, entry)
               for entry in sorted(candidates, key=lambda e: e["id"]))


async def suggest_video_login(message, platform: str, *, required: bool):
    if platform not in PLATFORMS:
        return
    if message.chat.id <= 0:
        await message.answer(
            f"🔐 Підключення {PLATFORMS[platform]} доступне в особистому чаті: /{platform}_login.\n"
            "Після підключення надішли посилання там. У групах завантаження працює без акаунта.")
        return
    explanation = ("Підключи акаунт або онови його cookies. " if required else
                   "Можеш спробувати підключити акаунт або оновити cookies. "
                   "Це може допомогти, якщо сайт вимагає вхід; точну причину відмови визначити не вдалося. ")
    await message.answer(
        f"🔐 {explanation}\nНатисни кнопку нижче або надішли /{platform}_login.\n"
        "Після імпорту cookies автоматично повторю невдалі завантаження цього сервісу в цьому чаті.",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[video_login_button(message.chat.id, platform)]]))


async def forward_video_reference(message, ref: dict | None) -> bool:
    if not ref:
        return False
    try:
        await bot.forward_message(chat_id=message.chat.id, from_chat_id=int(ref["chat_id"]),
                                  message_id=int(ref["message_id"]))
        return True
    except TelegramAPIError:
        return False


async def send_file_link(message, download_id: int, path: Path, title: str, *, video: bool = False,
                         full_gallery: bool = False) -> bool:
    if not download_links.enabled:
        return False
    try:
        link = await asyncio.to_thread(download_links.issue, download_id, message.chat.id, path)
    except DownloadLinkError:
        return False
    label = "📦 Завантажити цільний ZIP" if full_gallery else "⬇️ Завантажити оригінал"
    buttons = [[InlineKeyboardButton(text=label, url=link["url"])]]
    if video or full_gallery:
        buttons.append([InlineKeyboardButton(text="📦 Надіслати частинами в Telegram",
                                             callback_data=f"file_parts:{download_id}")])
    try:
        await message.answer(
            f"💾 <b>{html.escape(title[:300])}</b>\n"
            f"Розмір: {link['size'] / 1024 ** 2:.1f} МіБ. Повний файл без втрати якості.\n"
            f"Посилання діє {download_links.ttl // 3600} год. Підтримується докачка.\n"
            "Нове посилання можна отримати з історії.",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons),
            disable_web_page_preview=True)
    except Exception:
        db.revoke_download_link(link["token_hash"])
        raise
    return True


@dp.callback_query(F.data.startswith("gallery_zip:"))
async def gallery_zip_callback(callback: types.CallbackQuery):
    value = callback.data.partition(":")[2]
    entry = db.download_link_entry(int(value), callback.message.chat.id) if value.isdigit() and callback.message else None
    if entry is None or entry["media_kind"] != "gallery" or not download_links.enabled:
        await callback.answer("Цільний архів недоступний у цьому чаті.", show_alert=True)
        return
    await callback.answer()
    await callback.message.answer("📦 Готую цільний ZIP із зображеннями та анімаціями. Для великої галереї це може зайняти кілька хвилин…")
    try:
        path = await asyncio.to_thread(download_links.prepare_gallery_archive, entry["id"], callback.message.chat.id)
    except DownloadLinkError as error:
        await callback.message.answer(f"⚠️ {html.escape(str(error))}")
        return
    if not await send_file_link(callback.message, entry["id"], path, entry["gallery_name"], full_gallery=True):
        await callback.message.answer("Галерея змінилася або стала недоступною. Відкрий її в історії та спробуй ще раз.")


@dp.callback_query(F.data.startswith("file_links:"))
async def file_links_callback(callback: types.CallbackQuery):
    value = callback.data.partition(":")[2]
    entry = db.download_link_entry(int(value), callback.message.chat.id) if value.isdigit() and callback.message else None
    if entry is None or not download_links.enabled:
        await callback.answer("Посилання недоступне в цьому чаті.", show_alert=True)
        return
    await callback.answer()
    if entry["media_kind"] == "video":
        folder = Path(entry["download_dir"])
        paths = [folder / item["file"] for item in saved_videos(folder)]
    else:
        paths = [resolve_zip_part_path(Path(p)) for p in entry["zip_parts"]]
    sent = 0
    for path in paths:
        sent += await send_file_link(callback.message, entry["id"], path, path.name,
                                    video=entry["media_kind"] == "video")
    if not sent:
        await callback.message.answer("Файли недоступні на SSD. Перевір сховище або повтори завантаження.")


@dp.callback_query(F.data.startswith("file_parts:"))
async def file_parts_callback(callback: types.CallbackQuery):
    value = callback.data.partition(":")[2]
    entry = db.download_link_entry(int(value), callback.message.chat.id) if value.isdigit() and callback.message else None
    if entry is None:
        await callback.answer("Запис не знайдено в цьому чаті.", show_alert=True)
        return
    await callback.answer()
    if entry["media_kind"] == "gallery":
        index = db.find_history_index_by_id(entry["id"])
        if index is not None:
            await send_existing_archive_from_history(callback.message, index)
        return
    async with video_delivery_lock:
        current = db.get_history_entry(db.find_history_index_by_id(entry["id"]))
        if current is None:
            return
        folder = Path(current["download_dir"])
        for item in saved_videos(folder):
            path = folder / item["file"]
            if path.is_file() and not path.is_symlink():
                try:
                    await send_video_parts(callback.message, current, path, str(item.get("title") or path.stem))
                except VideoDeliveryError as error:
                    await callback.message.answer(f"⚠️ {html.escape(str(error))}")


async def send_video_parts(message, entry: dict, path: Path, title: str) -> bool:
    await message.answer(f"📦 Готую оригінал <b>{html.escape(title[:300])}</b> частинами архіву…")
    limit = min(MAX_ARCHIVE_PART_SIZE, MAX_DOCUMENT_UPLOAD_SIZE)
    parts, reused = await prepare_video_parts(path, limit)
    download_id = entry["_id"]
    if db.find_history_index_by_id(download_id) is None:
        return False
    generation = parts[0].parent.name
    db.clear_video_delivery_messages(download_id, path.name, keep_generation=generation if reused else None)
    current = db.get_history_entry(db.find_history_index_by_id(download_id))
    refs = {(ref["kind"], ref["file_name"]): ref for ref in get_image_messages(current)}
    preview_ref = refs.get(("video_preview", f"{generation}/{path.name}"))
    if not await forward_video_reference(message, preview_ref):
        try:
            preview = await create_video_preview(path, parts[0].parent)
            if db.find_history_index_by_id(download_id) is None:
                return False
            sent = await message.answer_video(
                types.FSInputFile(preview), supports_streaming=True, request_timeout=180,
                caption=f"🎬 Прев’ю: перші 15 с, зменшена якість.\n{html.escape(title[:300])}\n"
                        "Повне відео в оригінальній якості — у частинах архіву нижче.")
            if db.find_history_index_by_id(download_id) is None:
                return False
            db.append_image_message(download_id, f"{generation}/{path.name}", str(sent.chat.id), sent.message_id,
                                    kind="video_preview")
            if not current.get("preview_message") or preview_ref:
                db.set_preview_message(download_id, str(sent.chat.id), sent.message_id)
        except (VideoDeliveryError, TelegramAPIError):
            await message.answer("⚠️ Прев’ю недоступне. Надсилаю повний оригінал частинами архіву.")
    await message.answer(
        f"📦 Частин архіву: <b>{len(parts)}</b>, кожна до {limit / 1024 ** 2:g} МіБ.\n"
        "Збережи всі частини в одну папку та відкрий файл <code>.zip.001</code> у 7-Zip. "
        "Частини потрібно розпаковувати разом; усередині — повне відео без змін.")
    sent_count = 0
    for number, part in enumerate(parts, 1):
        if db.find_history_index_by_id(download_id) is None:
            return False
        reference_name = f"{generation}/{part.name}"
        ref = refs.get(("video_part", reference_name))
        if await forward_video_reference(message, ref):
            sent_count += 1
            continue
        try:
            sent = await message.answer_document(
                types.FSInputFile(part), caption=f"📦 {html.escape(title[:300])} — частина {number}/{len(parts)}",
                request_timeout=180)
            if db.find_history_index_by_id(download_id) is None:
                return False
            db.append_image_message(download_id, reference_name, str(sent.chat.id), sent.message_id, kind="video_part")
            sent_count += 1
        except TelegramAPIError:
            # Every successful part has its own stable name, so a failed middle part
            # cannot shift the correspondence between files and Telegram messages.
            continue
    if sent_count < len(parts):
        await message.answer(f"⚠️ Надіслано частин: {sent_count}/{len(parts)}. "
                             "Усі частини й оригінал залишилися на SSD. Повтори надсилання з історії.")
    return sent_count == len(parts)


async def send_saved_videos(message, index: int, entry: dict, *, as_document: bool = False):
    if not can_access_entry(entry, message.chat.id):
        await message.answer("Запис не знайдено в цьому чаті.")
        return
    async with video_delivery_lock:
        current_index = db.find_history_index_by_id(entry["_id"])
        if current_index is None:
            return 0
        entry = db.get_history_entry(current_index)
        if not can_access_entry(entry, message.chat.id):
            return 0
        return await deliver_saved_videos(message, entry, as_document=as_document)


async def deliver_saved_videos(message, entry: dict, *, as_document: bool):
    folder = Path(entry["download_dir"])
    items = saved_videos(folder)
    references = get_image_messages(entry)
    messages = {ref["file_name"]: ref for ref in references
                if ref["kind"] in (("video_document",) if as_document else ("video", "video_document"))}
    # Telegram can still hold the video when the SSD is temporarily offline.
    if not items:
        items = [{"file": name, "title": entry["gallery_name"]} for name in messages]
        part_refs = [ref for ref in references if ref["kind"] == "video_part"]
        if part_refs:
            await message.answer("💾 SSD або опис відео недоступний. Пересилаю збережені в Telegram частини; "
                                 "якщо раніше надсилання перервалося, тут можуть бути не всі частини.")
            for ref in references:
                if ref["kind"] in ("video_preview", "video_part"):
                    await forward_video_reference(message, ref)
    sent_count = 0
    for item in items:
        ref = messages.get(item["file"])
        if await forward_video_reference(message, ref):
            sent_count += 1
            continue
        path = folder / item["file"]
        if not path.is_file() or path.is_symlink():
            await message.answer(f"⚠️ Файл недоступний на диску: <code>{html.escape(path.name)}</code>.")
            continue
        title = str(item.get("title") or path.stem)
        size = path.stat().st_size
        caption = html.escape(str(item.get("title") or path.stem)[:300]) + "\n" + format_author_lines(entry)
        try:
            if size > MAX_DOCUMENT_UPLOAD_SIZE:
                if await send_file_link(message, entry["_id"], path, title, video=True):
                    sent_count += 1
                else:
                    sent_count += await send_video_parts(message, entry, path, title)
                continue
            kind = "video_document"
            if not as_document and path.suffix.lower() == ".mp4" and size <= MAX_VIDEO_UPLOAD_SIZE:
                try:
                    sent = await message.answer_video(types.FSInputFile(path), caption=caption,
                                                       supports_streaming=True, request_timeout=180)
                    kind = "video"
                except TelegramAPIError:
                    sent = await message.answer_document(types.FSInputFile(path), caption=caption,
                                                          request_timeout=180)
            else:
                sent = await message.answer_document(types.FSInputFile(path), caption=caption,
                                                      request_timeout=180)
            if db.find_history_index_by_id(entry["_id"]) is None:
                return sent_count
            db.append_image_message(entry["_id"], path.name, str(sent.chat.id), sent.message_id, kind=kind)
            if kind == "video" and not entry.get("preview_message"):
                db.set_preview_message(entry["_id"], str(sent.chat.id), sent.message_id)
            sent_count += 1
        except TelegramEntityTooLarge:
            try:
                if await send_file_link(message, entry["_id"], path, title, video=True):
                    sent_count += 1
                else:
                    sent_count += await send_video_parts(message, entry, path, title)
            except VideoDeliveryError as exc:
                await message.answer(f"⚠️ {html.escape(str(exc))}")
        except VideoDeliveryError as exc:
            await message.answer(f"⚠️ {html.escape(str(exc))}")
        except TelegramAPIError:
            await message.answer("⚠️ Telegram не прийняв відео. Оригінал збережено; повтори надсилання з історії.")
    if not items and not any(ref["kind"] == "video_part" for ref in references):
        await message.answer("Збережених відео поки немає. Можна повторити завантаження.",
                             reply_markup=build_redownload_keyboard(entry["url"], message.chat.id))
    return sent_count


def persist_authors(download_id: int, url: str, authors: list[dict], source: str):
    if not authors or not db.set_download_authors(download_id, authors, source):
        return
    try:
        write_author_sidecar(ARCHIVE_DIR / "metadata" / f"download-{download_id}.authors.json",
                             url, db.get_download_authors(download_id))
    except OSError:
        logging.warning("Could not write author sidecar for download %s; identities are saved in the database", download_id)


async def run_video_download(message, url: str, history_index: int, download_dir: Path):
    platform = video_platform(url)
    download_id = db.find_download_id_by_index(history_index)
    db.update_history_entry(history_index, media_kind="video", owner_chat_id=str(message.chat.id),
                            resume_url=url, download_dir=str(download_dir),
                            gallery_name=f"{VIDEO_PLATFORMS[platform]} — відео")
    error = None
    try:
        ensure_video_storage(BASE_DOWNLOAD_DIR, VIDEO_DOWNLOAD_DIR)
        if not shutil.which("ffmpeg"):
            raise VideoDownloadError("На сервері потрібен FFmpeg: sudo apt install ffmpeg.")
        cookies = video_auth.read(message.chat.id, platform) if platform in PLATFORMS else None
        await download_video(
            url, download_dir, cookies,
            timeout=int(CONFIG.get("video_timeout_sec", 1800)),
            stall_timeout=int(CONFIG.get("video_stall_timeout_sec", 300)),
            max_bytes=int(CONFIG.get("max_video_download_size_mb", 2048)) * 1024 ** 2,
            on_authors=lambda authors: persist_authors(download_id, url, authors, "yt-dlp"),
        )
        if platform in PLATFORMS and video_auth.read(message.chat.id, platform) != cookies:
            raise VideoAuthError("Сесію змінено під час завантаження. Повтори дію з історії.")
    except (VideoDownloadError, VideoAuthError) as exc:
        error = exc
        if platform not in PLATFORMS and getattr(exc, "needs_login", False):
            error = VideoDownloadError(
                "Сайт вимагає авторизації для цього відео. Бот поки підтримує XVideos лише без входу.")
    except asyncio.CancelledError:
        db.mark_download_interrupted(download_id)
        raise
    history_index = db.find_history_index_by_id(download_id)
    if history_index is None:
        return
    if getattr(error, "not_video", False) and not saved_videos(download_dir):
        # Instagram /p/ URLs can also be ordinary photo posts.
        photo_dir = BASE_DOWNLOAD_DIR / download_dir.name
        db.update_history_entry(history_index, media_kind="gallery", owner_chat_id="",
                                download_dir=str(photo_dir), resume_url="")
        await message.answer("У цьому дописі немає відео. Завантажую його як галерею зображень.")
        return await run_gallery_download(message, url, history_index, photo_dir)
    items = saved_videos(download_dir)
    if not error:
        db.mark_author_check(download_id)
    title = items[0]["title"] if items else f"{VIDEO_PLATFORMS[platform]} — відео"
    db.update_history_entry(history_index, status="interrupted" if error else "done",
                            gallery_name=title, image_count=len(items),
                            resume_url=url if error else "", auto_resume_at="", auto_resume_chat_id="")
    entry = db.get_history_entry(history_index)
    if error:
        await message.answer(f"⚠️ {html.escape(str(error))}")
        if isinstance(error, VideoAuthError) or getattr(error, "suggest_login", False):
            await suggest_video_login(message, platform, required=(
                isinstance(error, VideoAuthError) or getattr(error, "needs_login", False)))
    if items and not isinstance(error, VideoAuthError):
        await send_saved_videos(message, history_index, entry)
    await message.answer(
        f"{'⏸' if error else '✅'} Відео збережено: {len(items)}.\n"
        f"{format_author_lines(entry)}"
        f"📁 <code>{html.escape(str(download_dir))}</code>",
        reply_markup=build_video_history_keyboard(history_index, entry))


def search_history_entries(query: str, chat_id: Optional[int] = None) -> list[tuple[int, dict]]:
    normalized = query.strip().lower()
    if not normalized:
        return []
    history = db.load_history_summary()
    results = [
        (i, entry) for i, entry in enumerate(history)
        if can_access_entry(entry, chat_id) and (normalized in entry.get("gallery_name", "").lower()
        or normalized in entry.get("url", "").lower())
    ]
    return list(reversed(results))


async def send_search_results(message: types.Message, query: str):
    results = search_history_entries(query, message.chat.id)
    if not results:
        await message.answer(
            f"🔎 За запитом <b>{query}</b> нічого не знайдено.",
            reply_markup=build_main_menu()
        )
        return

    buttons = []
    for index, entry in results[:10]:
        buttons.append([build_history_item_button(index, entry)])

    buttons.append([InlineKeyboardButton(text="🔎 Новий пошук", callback_data="search_history")])
    buttons.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="back_to_start")])

    await message.answer(
        f"🔎 Знайдено записів: <b>{len(results)}</b>\nПоказую перші {min(10, len(results))}:",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons)
    )


def parse_photo_selection(text: str, max_count: int) -> list[int]:
    normalized = text.strip().replace(' ', '')
    if not normalized:
        raise ValueError("Порожній список.")
    indices = set()
    for part in normalized.split(','):
        if not part:
            continue
        if '-' in part:
            start_str, end_str = part.split('-', 1)
            if not start_str.isdigit() or not end_str.isdigit():
                raise ValueError("Некоректний діапазон.")
            start, end = int(start_str), int(end_str)
            if start > end:
                raise ValueError("У діапазоні початок більший за кінець.")
            for value in range(start, end + 1):
                if value < 1 or value > max_count:
                    raise ValueError(f"Номер {value} поза межами 1..{max_count}.")
                indices.add(value - 1)
        else:
            if not part.isdigit():
                raise ValueError("Некоректний номер.")
            value = int(part)
            if value < 1 or value > max_count:
                raise ValueError(f"Номер {value} поза межами 1..{max_count}.")
            indices.add(value - 1)
    result = sorted(indices)
    if not result:
        raise ValueError("Не вибрано жодного фото.")
    return result


async def forward_selected_images_from_history(
    image_messages: list[dict], selected_indexes: list[int], message: types.Message
) -> bool:
    if not image_messages:
        return False
    selected = [image_messages[i] for i in selected_indexes if i < len(image_messages)]
    if len(selected) != len(selected_indexes):
        return False

    forwarded = 0
    for im in selected:
        try:
            await bot.forward_message(
                chat_id=message.chat.id,
                from_chat_id=int(im.get("chat_id") or message.chat.id),
                message_id=int(im["message_id"])
            )
            forwarded += 1
        except Exception as e:
            logging.error(f"Не вдалося переслати фото з Telegram history: {e}")
            return False

    await message.answer(f"✅ Відправлено {forwarded} файлів з історії Telegram.", reply_markup=build_main_menu())
    return True


def find_image_messages_for_refs(
    image_refs: list[dict], selected_indexes: list[int], image_messages: list[dict],
    kind: Optional[str] = None
) -> list[dict]:
    by_name = {
        im.get("file_name", ""): im for im in image_messages
        if im.get("file_name") and (kind is None or im.get("kind", "photo") == kind)
    }
    selected_messages = []

    for index in selected_indexes:
        if index >= len(image_refs):
            return []

        file_name = Path(image_refs[index]["image_name"]).name
        image_message = by_name.get(file_name)
        if not image_message:
            return []

        selected_messages.append(image_message)

    return selected_messages


def refs_have_webp(image_refs: list[dict], selected_indexes: list[int]) -> bool:
    return any(
        Path(image_refs[i]["image_name"]).suffix.lower() == '.webp'
        for i in selected_indexes if i < len(image_refs)
    )


async def send_selected_images_from_refs(
    image_refs: list[dict], selected_indexes: list[int], message: types.Message,
    history_index: Optional[int] = None, webp_as_documents: bool = False
):
    selected_refs = [image_refs[i] for i in selected_indexes]
    batch, batch_refs, sent_count, doc_count, animation_count, opened_zips = [], [], 0, 0, 0, {}

    async def flush_batch():
        nonlocal sent_count
        if not batch:
            return
        if len(batch) == 1:
            sent_messages = [await message.answer_photo(batch[0].media, caption=batch[0].caption)]
        else:
            sent_messages = await message.answer_media_group(batch)
        sent_count += len(batch)
        if history_index is not None:
            for sent_message, sent_ref in zip(sent_messages, batch_refs):
                append_image_message_to_history(history_index, Path(sent_ref["image_name"]), sent_message)
        batch.clear()
        batch_refs.clear()

    try:
        for ref in selected_refs:
            zp = ref["zip_path"]
            if zp not in opened_zips:
                opened_zips[zp] = zipfile.ZipFile(zp, 'r')
            data = opened_zips[zp].read(ref["image_name"])
            original_name = Path(ref["image_name"]).name

            if Path(original_name).suffix.lower() in ANIMATION_EXTENSIONS:
                await flush_batch()
                sent_message = await message.answer_animation(
                    types.BufferedInputFile(data, filename=original_name),
                    caption=f"🎞 {html.escape(original_name)}",
                )
                animation_count += 1
                if history_index is not None:
                    append_image_message_to_history(history_index, Path(original_name), sent_message, kind="animation")
                continue

            if webp_as_documents and original_name.lower().endswith('.webp'):
                await flush_batch()
                sent_message = await message.answer_document(
                    types.BufferedInputFile(data, filename=original_name),
                    caption=f"📄 {original_name}"
                )
                doc_count += 1
                if history_index is not None:
                    append_image_message_to_history(history_index, Path(ref["image_name"]), sent_message, kind="document")
                continue

            data, photo_name = ensure_telegram_photo_compatible(data, original_name)
            batch.append(types.InputMediaPhoto(
                media=types.BufferedInputFile(data, filename=photo_name),
                caption=f"🖼 {original_name}" if len(batch) == 0 else None
            ))
            batch_refs.append(ref)
            if len(batch) == 10:
                await flush_batch()
        await flush_batch()
    finally:
        for zf in opened_zips.values():
            zf.close()

    parts = []
    if sent_count:
        parts.append(f"{sent_count} фото")
    if doc_count:
        parts.append(f"{doc_count} документів (WebP)")
    if animation_count:
        parts.append(f"{animation_count} анімацій")
    await message.answer(f"✅ Відправлено {' і '.join(parts) if parts else '0 фото'}.", reply_markup=build_main_menu())


async def request_photo_send(
    image_refs: list[dict], selected_indexes: list[int], message: types.Message,
    user_id: int, history_index: Optional[int] = None, image_messages: Optional[list[dict]] = None
):
    """Якщо серед обраних фото є WebP — питаємо користувача, конвертувати їх у фото
    (без анімації) чи надіслати як документи, перш ніж відправляти вибірку."""
    if not refs_have_webp(image_refs, selected_indexes):
        await send_selected_images_from_refs(image_refs, selected_indexes, message, history_index)
        return

    webp_count = sum(
        1 for i in selected_indexes
        if i < len(image_refs) and Path(image_refs[i]["image_name"]).suffix.lower() == '.webp'
    )
    PENDING_WEBP_REQUESTS[user_id] = {
        "image_refs": image_refs,
        "selected_indexes": selected_indexes,
        "message": message,
        "history_index": history_index,
        "image_messages": image_messages or [],
    }
    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🖼 Конвертувати у фото", callback_data="webp_choice:photo")],
        [InlineKeyboardButton(text="📄 Надіслати як документи", callback_data="webp_choice:document")],
    ])
    await message.answer(
        f"⚠️ Серед обраних фото є <b>{webp_count}</b> WebP.\n"
        f"Telegram не показує анімацію WebP у фото-режимі.\n\n"
        f"Конвертувати їх у звичайне фото (без анімації) чи надіслати такі файли як документи "
        f"(оригінал, з анімацією, якщо вона є)?",
        reply_markup=keyboard
    )


@dp.callback_query(F.data.startswith("webp_choice:"))
async def webp_choice_callback(callback: types.CallbackQuery):
    choice = callback.data.split(":", 1)[1]
    pending = PENDING_WEBP_REQUESTS.pop(callback.from_user.id, None)
    await callback.answer()
    if not pending:
        await callback.message.answer("⚠️ Запит застарів. Спробуй ще раз.", reply_markup=build_main_menu())
        return

    image_refs = pending["image_refs"]
    selected_indexes = pending["selected_indexes"]
    message = pending["message"]
    history_index = pending["history_index"]

    # Якщо ці самі фото вже надсилались у чат раніше саме в такому вигляді (фото чи
    # документ — залежно від вибору) — пересилаємо готове повідомлення замість
    # повторного завантаження й конвертації.
    reuse_kind = "photo" if choice == "photo" else "document"
    selected_messages = find_image_messages_for_refs(image_refs, selected_indexes, pending["image_messages"], kind=reuse_kind)
    if selected_messages and await forward_selected_images_from_history(
        selected_messages, list(range(len(selected_messages))), message
    ):
        return

    await send_selected_images_from_refs(
        image_refs, selected_indexes, message, history_index, webp_as_documents=(choice == "document")
    )


async def send_media_preview(message, data: bytes, filename: str, caption: str):
    if Path(filename).suffix.lower() in ANIMATION_EXTENSIONS:
        return await message.answer_animation(types.BufferedInputFile(data, filename=filename), caption=caption)
    data, filename = ensure_telegram_photo_compatible(data, filename)
    return await message.answer_photo(types.BufferedInputFile(data, filename=filename), caption=caption)


async def send_archive_preview(
    message: types.Message, preview_image: Optional[Path],
    gallery_name: str, image_count: int, history_index: int
):
    # Якщо превʼю вже збережено в БД — не відправляємо повторно
    history = db.load_history_summary()
    entry = history[history_index] if 0 <= history_index < len(history) else {}
    if 0 <= history_index < len(history):
        existing_preview = history[history_index].get("preview_message") or {}
        if existing_preview.get("message_id"):
            return

    # Якщо передана картинка не існує — шукаємо першу з уже збережених zip_parts
    if (not preview_image or not preview_image.exists()) and 0 <= history_index < len(history):
        existing_zip_parts = [p for p in get_zip_parts(history[history_index]) if p.exists()]
        if existing_zip_parts:
            try:
                refs = get_image_refs_from_zip_parts(existing_zip_parts)
                if refs:
                    preview_image = Path(refs[0]["zip_path"]) if False else None
                    # Читаємо безпосередньо з ZIP
                    with zipfile.ZipFile(refs[0]["zip_path"], 'r') as zf:
                        data = zf.read(refs[0]["image_name"])
                    sent = await send_media_preview(
                        message, data, Path(refs[0]["image_name"]).name,
                        caption=(
                            f"🖼 Превʼю архіву\n"
                            f"Назва: {html.escape(gallery_name[:300])}\n"
                            f"{format_author_lines(entry)}"
                            f"Файлів: {image_count if image_count else 'рахується...'}"
                        )
                    )
                    download_id = _get_download_id(history_index)
                    if download_id:
                        db.set_preview_message(download_id, str(sent.chat.id), sent.message_id)
                    db.update_history_entry(
                        history_index,
                        preview_chat_id=str(sent.chat.id),
                        preview_message_id=sent.message_id,
                        preview_message={"chat_id": str(sent.chat.id), "message_id": sent.message_id}
                    )
                    return
            except Exception as e:
                logging.error(f"Не вдалося відправити превʼю з ZIP: {e}")

    if not preview_image or not preview_image.exists():
        return

    try:
        data = preview_image.read_bytes()
        sent = await send_media_preview(
            message, data, preview_image.name,
            caption=(
                f"🖼 Превʼю архіву\n"
                f"Назва: {html.escape(gallery_name[:300])}\n"
                f"{format_author_lines(entry)}"
                f"Файлів: {image_count if image_count else 'рахується...'}"
            )
        )
        download_id = _get_download_id(history_index)
        if download_id:
            db.set_preview_message(download_id, str(sent.chat.id), sent.message_id)
        # Зворотна сумісність
        db.update_history_entry(
            history_index,
            preview_chat_id=str(sent.chat.id),
            preview_message_id=sent.message_id,
            preview_message={"chat_id": str(sent.chat.id), "message_id": sent.message_id}
        )
    except Exception as e:
        logging.error(f"Не вдалося відправити превʼю: {e}")


async def send_history_item_preview(message: types.Message, index: int, entry: dict):
    preview_message = entry.get("preview_message") or {}
    if not preview_message and entry.get("preview_message_id"):
        preview_message = {
            "chat_id": entry.get("preview_chat_id") or message.chat.id,
            "message_id": entry.get("preview_message_id")
        }

    if preview_message:
        try:
            await bot.forward_message(
                chat_id=message.chat.id,
                from_chat_id=int(preview_message.get("chat_id") or message.chat.id),
                message_id=int(preview_message["message_id"])
            )
            return
        except Exception as e:
            logging.error(f"Не вдалося переслати превʼю з Telegram history: {e}")

    existing_zip_parts = [p for p in get_zip_parts(entry) if p.exists()]
    if not existing_zip_parts:
        return

    try:
        image_refs = get_image_refs_from_zip_parts(existing_zip_parts)
        if not image_refs:
            return

        first_ref = image_refs[0]
        with zipfile.ZipFile(first_ref["zip_path"], 'r') as zf:
            preview_data = zf.read(first_ref["image_name"])
        sent_preview = await send_media_preview(
            message, preview_data, Path(first_ref["image_name"]).name,
            caption=(
                f"🖼 Превʼю архіву\n"
                f"Назва: {html.escape(entry['gallery_name'][:300])}\n"
                f"{format_author_lines(entry)}"
                f"Файлів: {entry['image_count']}"
            )
        )
        download_id = entry.get("_id")
        if download_id:
            db.set_preview_message(download_id, str(sent_preview.chat.id), sent_preview.message_id)
        db.update_history_entry(
            index,
            preview_chat_id=str(sent_preview.chat.id),
            preview_message_id=sent_preview.message_id,
            preview_message={"chat_id": str(sent_preview.chat.id), "message_id": sent_preview.message_id}
        )
    except Exception as e:
        logging.error(f"Не вдалося відправити превʼю з ZIP: {e}")


def _get_download_id(history_index: int) -> Optional[int]:
    return db.find_download_id_by_index(history_index)


def build_archive_part_name(base_name: str, part_number: int, total_parts: int) -> str:
    if total_parts == 1:
        return f"{base_name}.zip"
    return f"{base_name}.part{part_number:03d}.zip"


def build_streaming_archive_part_name(base_name: str, part_number: int) -> str:
    return f"{base_name}.part{part_number:03d}.zip"


def create_streaming_zip_part(folder: Path, images: list[Path], safe_name: str, part_number: int) -> Path:
    zip_path = make_unique_path(ARCHIVE_DIR / build_streaming_archive_part_name(safe_name, part_number))
    create_zip_file(zip_path, images)
    return zip_path


def create_sized_zip_parts(folder, images, safe_name, first_part_number, max_size):
    """Перевіряє розмір готового ZIP, включно зі службовими даними."""
    pending = deque(split_images_by_size(images, max_size))
    part_number = first_part_number
    while pending:
        group = pending.popleft()
        path = create_streaming_zip_part(folder, group, safe_name, part_number)
        if path.stat().st_size > max_size:
            if len(group) == 1 and download_links.enabled:
                yield path, group
                part_number += 1
                continue
            path.unlink()
            if len(group) == 1:
                raise ValueError(f"Зображення {group[0].name} завелике для однієї частини ZIP")
            middle = len(group) // 2
            pending.appendleft(group[middle:])
            pending.appendleft(group[:middle])
            continue
        yield path, group
        part_number += 1


def append_zip_part_to_history(history_index: int, zip_path: Path):
    # Використовуємо тільки append_zip_part — він додає до існуючих частин,
    # не перезаписує весь список. update_history_entry тут не потрібен.
    download_id = _get_download_id(history_index)
    if download_id:
        db.append_zip_part(download_id, str(zip_path))


def append_archive_message_to_history(history_index: int, sent_message: types.Message):
    download_id = _get_download_id(history_index)
    if download_id:
        db.append_archive_message(download_id, str(sent_message.chat.id), sent_message.message_id)


def append_image_message_to_history(history_index: int, image_path: Path, sent_message: types.Message, kind: str = "photo"):
    download_id = _get_download_id(history_index)
    if download_id:
        db.append_image_message(
            download_id, image_path.name,
            str(sent_message.chat.id), sent_message.message_id, kind
        )


async def send_single_archive_part(
    message: types.Message, zip_path: Path,
    gallery_name: str, part_number: int, image_count: int,
    history_index: int, is_final_part: bool = False
):
    if zip_path.stat().st_size > MAX_DOCUMENT_UPLOAD_SIZE:
        if await send_file_link(message, _get_download_id(history_index), zip_path, gallery_name):
            return
    gallery_name = html.escape(gallery_name)
    if part_number == 1 and is_final_part:
        caption = f"📦 Готово!\nФайлів: {image_count}\nНазва: {gallery_name}"
    elif is_final_part:
        caption = f"📦 Фінальна частина {part_number}\nФайлів у частині: {image_count}\nНазва: {gallery_name}"
    else:
        caption = f"📦 Частина {part_number}\nФайлів у частині: {image_count}\nНазва: {gallery_name}"

    data = zip_path.read_bytes()
    sent = await message.answer_document(
        types.BufferedInputFile(data, filename=zip_path.name),
        caption=caption,
    )
    append_archive_message_to_history(history_index, sent)


def _get_existing_zip_parts_from_db(history_index: int) -> list[str]:
    """Повертає список zip_parts що вже збережені в БД для цього запису."""
    history = db.load_history_summary()
    if 0 <= history_index < len(history):
        return history[history_index].get("zip_parts") or []
    return []


async def flush_archive_part(
    folder: Path, message: types.Message, history_index: int,
    state: dict, images: list[Path], is_final_part: bool = False
):
    if not images:
        return

    gallery_name = state.get("gallery_name")
    safe_name = state.get("safe_name")
    if not gallery_name or not safe_name:
        gallery_name, safe_name = get_gallery_folder_and_names(folder)
        state["gallery_name"] = gallery_name
        state["safe_name"] = safe_name

    # Зберігаємо всі частини й лічильники до першого мережевого await:
    # монітор може бути скасований, щойно gallery-dl завершить роботу.
    prepared = []
    for zip_path, group in create_sized_zip_parts(
        folder, images, safe_name, state["part_number"] + 1, MAX_ARCHIVE_PART_SIZE
    ):
        state["part_number"] += 1
        append_zip_part_to_history(history_index, zip_path)
        state["zip_paths"].append(str(zip_path))
        state["image_count"] += len(group)
        state.setdefault("pending_cleanup", []).extend(group)
        archived = set(group)
        state["pending_files"] = [p for p in state.get("pending_files", []) if p not in archived]
        db.update_history_entry(
            history_index, gallery_name=gallery_name,
            image_count=state["image_count"] + state.get("prev_image_count", 0),
            status="in_progress"
        )
        prepared.append((zip_path, state["part_number"], len(group)))

    if not state.get("preview_sent"):
        await send_archive_preview(message, get_first_preview_image(images), gallery_name, 0, history_index)
        state["preview_sent"] = True

    for zip_path, part_number, image_count in prepared:
        try:
            await send_single_archive_part(
                message=message, zip_path=zip_path, gallery_name=gallery_name,
                part_number=part_number, image_count=image_count,
                history_index=history_index,
                is_final_part=is_final_part and part_number == state["part_number"]
            )
        except TelegramAPIError as e:
            logging.warning("Архів %s збережено, але не надіслано: %s", zip_path.name, e)


async def send_live_downloaded_image(
    message: types.Message, file_path: Path, state: dict, history_index: Optional[int] = None
):
    key = str(file_path)
    if key in state["live_sent_files"]:
        return
    if not file_path.exists() or file_path.suffix.lower() not in MEDIA_EXTENSIONS:
        return
    try:
        data = file_path.read_bytes()
        if file_path.suffix.lower() in ANIMATION_EXTENSIONS:
            sent = await message.answer_animation(
                types.BufferedInputFile(data, filename=file_path.name), caption=f"🎞 {html.escape(file_path.name)}"
            )
            state["live_sent_files"].add(key)
            if history_index is not None:
                append_image_message_to_history(history_index, file_path, sent, kind="animation")
                if not state.get("preview_sent"):
                    download_id = _get_download_id(history_index)
                    if download_id:
                        db.set_preview_message(download_id, str(sent.chat.id), sent.message_id)
                    state["preview_sent"] = True
            return
        data, photo_name = ensure_telegram_photo_compatible(data, file_path.name)
        sent = await message.answer_photo(
            types.BufferedInputFile(data, filename=photo_name),
            caption=f"📸 {file_path.name}"
        )
        state["live_sent_files"].add(key)
        if history_index is not None:
            append_image_message_to_history(history_index, file_path, sent)
    except Exception as e:
        logging.error(f"Помилка живої відправки {file_path.name}: {e}")


async def monitor_folder_and_send_archives(
    folder: Path, message: types.Message, history_index: int, state: dict
):
    while True:
        await asyncio.sleep(2)
        try:
            # FFmpeg writes the final MP4 name before encoding is complete.
            # Publish animations only after the subprocess exits and validation succeeds.
            files = get_downloaded_images(folder, include_animations=False)
            new_images = []

            for file_path in files:
                key = str(file_path)
                if key in state["processed_files"]:
                    continue
                await send_live_downloaded_image(message, file_path, state, history_index)
                state["pending_files"].append(file_path)
                state["processed_files"].add(key)
                state["last_image_at"] = asyncio.get_running_loop().time()
                new_images.append(file_path)

            if new_images and not state.get("preview_sent"):
                gallery_name, safe_name = get_gallery_folder_and_names(folder)
                state["gallery_name"] = gallery_name
                state["safe_name"] = safe_name
                await send_archive_preview(
                    message, get_first_preview_image(new_images), gallery_name, 0, history_index
                )
                state["preview_sent"] = True

            pending_size = sum(img.stat().st_size for img in state["pending_files"] if img.exists())
            if pending_size >= ARCHIVE_FLUSH_SIZE:
                images_to_flush = [img for img in state["pending_files"] if img.exists()]
                await flush_archive_part(folder, message, history_index, state, images_to_flush)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logging.error(f"Помилка в monitor_folder_and_send_archives: {e}")


async def flush_remaining_downloaded_images(
    folder: Path, message: types.Message, history_index: int, state: dict
):
    for file_path in get_downloaded_images(folder):
        key = str(file_path)
        if key not in state["processed_files"]:
            await send_live_downloaded_image(message, file_path, state, history_index)
            state["pending_files"].append(file_path)
            state["processed_files"].add(key)
            state["last_image_at"] = asyncio.get_running_loop().time()

    remaining = [img for img in state["pending_files"] if img.exists()]
    if remaining:
        await flush_archive_part(folder, message, history_index, state, remaining, is_final_part=True)


async def finalize_streaming_archives(
    folder: Path, message: types.Message, history_index: int, state: dict
):
    await flush_remaining_downloaded_images(folder, message, history_index, state)

    total_image_count = state["image_count"] + state.get("prev_image_count", 0)
    if total_image_count == 0:
        db.update_history_entry(
            history_index, gallery_name="Файлів не знайдено", status="failed",
            image_count=0, resume_url="", auto_resume_at="", auto_resume_chat_id=""
        )
        await message.answer("Не знайдено зображень або анімацій для архіву.", reply_markup=build_main_menu())
        return

    gallery_name = state.get("gallery_name") or folder.name
    # Рахуємо загальну кількість зображень: поточний сеанс + попередні сеанси
    db.update_history_entry(
        history_index,
        gallery_name=gallery_name,
        image_count=total_image_count,
        status="done",
        resume_url="",
        auto_resume_at="",
        auto_resume_chat_id="",
        retry_count=0
    )
    cleanup_all_downloaded_images(state)
    cleanup_download_folder(folder)

    entry = db.get_history_entry(history_index)
    delivery_note = ""
    linked = db.linked_download_paths(entry["_id"], int(time.time()))
    linked_parts = sum(str(Path(p).resolve()) in linked for p in entry.get("zip_parts", []))
    if len(entry.get("archive_messages") or []) + linked_parts < len(entry.get("zip_parts") or []):
        delivery_note = "\n⚠️ Частину архівів не надіслано. Вони збережені — відкрий запис в історії та надішли архів повторно."
    await message.answer(
        f"✅ Скачування завершено.\n"
        f"{format_author_lines(entry)}"
        f"📦 Архівних частин (цей сеанс): {len(state['zip_paths'])}\n"
        f"🖼 Файлів загалом: {total_image_count}{delivery_note}",
        reply_markup=build_history_actions_keyboard(history_index, entry["url"]) if download_links.enabled else build_main_menu()
    )


def move_entry_archives_to_archive_dir(index: int) -> tuple[int, list[str]]:
    history = db.load_history_summary()
    if index < 0 or index >= len(history):
        return 0, []

    entry = db.get_history_entry(index)
    zip_parts = get_zip_parts(entry)
    moved_paths = []

    for zip_path in zip_parts:
        if not zip_path.exists() or not zip_path.is_file():
            continue
        try:
            target = make_unique_path(ARCHIVE_DIR / zip_path.name)
            shutil.move(str(zip_path), str(target))
            moved_paths.append(str(target))
        except Exception as e:
            logging.error(f"Не вдалося перенести архів {zip_path}: {e}")

    if moved_paths:
        db.update_history_entry(
            index,
            zip_parts=moved_paths,
            zip_path=moved_paths[0],
            archived_at=datetime.now().strftime("%Y-%m-%d %H:%M")
        )

    return len(moved_paths), moved_paths


def archive_all_entries() -> tuple[int, int]:
    history = db.load_history_summary()
    processed, total_moved = 0, 0
    for idx, entry in enumerate(history):
        if entry.get("status") != "done":
            continue
        moved_count, _ = move_entry_archives_to_archive_dir(idx)
        if moved_count:
            processed  += 1
            total_moved += moved_count
    return processed, total_moved


def find_done_history_entry_by_url(url: str, chat_id: Optional[int] = None) -> Optional[int]:
    if video_platform(url):
        for index, entry in reversed(list(enumerate(db.load_history_summary()))):
            if (entry.get("media_kind") == "video" and entry.get("status") == "done"
                    and can_access_entry(entry, chat_id)
                    and normalize_gallery_url(entry["url"]) == normalize_gallery_url(url)
                    and (entry.get("has_image_messages") or entry.get("image_messages") or any(
                        (Path(entry["download_dir"]) / item["file"]).is_file()
                        for item in saved_videos(Path(entry["download_dir"]))))):
                return index
        return db.find_done_entry_by_url(normalize_gallery_url(url))
    return db.find_done_entry_by_url(normalize_gallery_url(url))


def extract_resume_url(text: str) -> Optional[str]:
    match = re.search(r"Use ['\"]([^'\"]+)['\"] as input URL to continue", text)
    if match:
        return match.group(1)
    urls = re.findall(r'https?://[^\s<>"\']+', text)
    return urls[-1] if urls else None


async def send_start_menu(message: types.Message):
    await message.answer(
        "👏🏽 <b>PixGrabber Bot</b>\n\nНадішли посилання — для завантаження.",
        reply_markup=build_main_menu()
    )


def get_history_page_items(history: list, page: int) -> list[tuple[int, dict]]:
    start = page * HISTORY_PAGE_SIZE
    end = start + HISTORY_PAGE_SIZE
    reversed_items = list(enumerate(reversed(history)))
    return reversed_items[start:end]


def get_last_history_page(user_id: int, preview: bool) -> int:
    return LAST_HISTORY_PAGE.get(user_id, {}).get("preview" if preview else "plain", 0)


def set_last_history_page(user_id: int, page: int, preview: bool):
    LAST_HISTORY_PAGE.setdefault(user_id, {})["preview" if preview else "plain"] = page


def get_history_item_marker(entry: dict) -> str:
    status = entry.get("status", "done")
    if status == "interrupted":
        return "⏸"
    if status == "failed":
        return "🚫"
    if entry.get("media_kind") == "video":
        return "🟡" if status == "in_progress" else "🎬"
    if Path(entry.get("zip_path", "")).exists() \
       or entry.get("archive_message_id") \
       or entry.get("archive_messages"):
        return "✅"
    if status == "in_progress":
        return "🟡"
    return "❌"


def build_history_item_button(real_index: int, entry: dict) -> InlineKeyboardButton:
    marker = get_history_item_marker(entry)
    label = f"{marker} {entry['gallery_name'][:40]} ({entry['image_count']} шт.) — {entry['date']}"
    return InlineKeyboardButton(text=label, callback_data=f"history_item:{real_index}")


def format_selected_pages(pages: list[int]) -> str:
    numbers = sorted(p + 1 for p in pages)
    ranges = []
    start = prev = numbers[0]
    for n in numbers[1:]:
        if n == prev + 1:
            prev = n
            continue
        ranges.append(str(start) if start == prev else f"{start}-{prev}")
        start = prev = n
    ranges.append(str(start) if start == prev else f"{start}-{prev}")
    return ",".join(ranges)


async def send_history(message: types.Message, page: int = 0):
    history = visible_history(message.chat.id)
    if not history:
        await message.answer("Історія порожня.", reply_markup=build_main_menu())
        return

    page = db.normalize_history_page(page, len(history))
    page_count = db.get_history_page_count(len(history))
    page_items = get_history_page_items(history, page)

    buttons = []
    for i, entry in page_items:
        real_index = entry.get("_history_index", len(history) - 1 - i)
        buttons.append([build_history_item_button(real_index, entry)])

    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton(text="⬅️ Назад", callback_data=f"history_page:{page - 1}"))
    if page < page_count - 1:
        nav.append(InlineKeyboardButton(text="➡️ Далі", callback_data=f"history_page:{page + 1}"))
    if nav:
        buttons.append(nav)

    jump = []
    if page > 1:
        jump.append(InlineKeyboardButton(text="⏮ На початок", callback_data="history_page:0"))
    if page < page_count - 2:
        jump.append(InlineKeyboardButton(text="⏭ В кінець", callback_data=f"history_page:{page_count - 1}"))
    if jump:
        buttons.append(jump)

    if page_count > 1:
        buttons.append([InlineKeyboardButton(text="🔢 Обрати сторінки", callback_data="select_history_pages:plain")])
    buttons.append([InlineKeyboardButton(text="🛠 Службове меню", callback_data="service_menu")])
    buttons.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="back_to_start")])

    await message.answer(
        f"📋 Історія завантажень ({len(history)} шт.)\n"
        f"Сторінка {page + 1}/{page_count}. Показано до {HISTORY_PAGE_SIZE} записів:",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons)
    )


async def send_history_preview_images(message: types.Message, page_items: list[tuple[int, dict]], history_len: int):
    media = []
    previews_to_forward = []

    for i, entry in page_items:
        real_index = entry.get("_history_index", history_len - 1 - i)
        existing_zip_parts = [p for p in get_zip_parts(entry) if p.exists()]
        preview_added = False

        if existing_zip_parts:
            try:
                refs = get_image_refs_from_zip_parts(existing_zip_parts)
                if refs:
                    first_ref = refs[0]
                    with zipfile.ZipFile(first_ref["zip_path"], 'r') as zf:
                        preview_data = zf.read(first_ref["image_name"])
                    preview_name = Path(first_ref["image_name"]).name
                    if Path(preview_name).suffix.lower() in ANIMATION_EXTENSIONS:
                        media_type = types.InputMediaVideo
                    else:
                        media_type = types.InputMediaPhoto
                        preview_data, preview_name = ensure_telegram_photo_compatible(preview_data, preview_name)
                    media.append(media_type(
                        media=types.BufferedInputFile(preview_data, filename=preview_name),
                        caption=f"{real_index + 1}. {html.escape(entry['gallery_name'][:80])}\n{format_author_lines(entry)}"
                    ))
                    preview_added = True
            except Exception as e:
                logging.error(f"Не вдалося підготувати превʼю для історії: {e}")

        if not preview_added:
            preview_message = entry.get("preview_message") or {}
            if not preview_message and entry.get("preview_message_id"):
                preview_message = {
                    "chat_id": entry.get("preview_chat_id") or message.chat.id,
                    "message_id": entry.get("preview_message_id")
                }
            if preview_message:
                previews_to_forward.append(preview_message)

    for chunk_start in range(0, len(media), 10):
        try:
            chunk = media[chunk_start:chunk_start + 10]
            if len(chunk) == 1:
                item = chunk[0]
                await send_media_preview(message, item.media.data, item.media.filename, item.caption)
            else:
                await message.answer_media_group(chunk)
        except Exception as e:
            logging.error(f"Не вдалося відправити превʼю історії media group: {e}")

    for preview_message in previews_to_forward:
        try:
            await bot.forward_message(
                chat_id=message.chat.id,
                from_chat_id=int(preview_message.get("chat_id") or message.chat.id),
                message_id=int(preview_message["message_id"])
            )
        except Exception as e:
            logging.error(f"Не вдалося переслати превʼю історії: {e}")


async def send_history_with_preview(message: types.Message, page: int = 0):
    history = visible_history(message.chat.id)
    if not history:
        await message.answer("Історія порожня.", reply_markup=build_main_menu())
        return

    page = db.normalize_history_page(page, len(history))
    page_count = db.get_history_page_count(len(history))
    page_items = get_history_page_items(history, page)

    await send_history_preview_images(message, page_items, len(history))

    buttons = []
    for i, entry in page_items:
        real_index = entry.get("_history_index", len(history) - 1 - i)
        buttons.append([build_history_item_button(real_index, entry)])

    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton(text="⬅️ Назад", callback_data=f"history_preview_page:{page - 1}"))
    if page < page_count - 1:
        nav.append(InlineKeyboardButton(text="➡️ Далі", callback_data=f"history_preview_page:{page + 1}"))
    if nav:
        buttons.append(nav)

    jump = []
    if page > 1:
        jump.append(InlineKeyboardButton(text="⏮ На початок", callback_data="history_preview_page:0"))
    if page < page_count - 2:
        jump.append(InlineKeyboardButton(text="⏭ В кінець", callback_data=f"history_preview_page:{page_count - 1}"))
    if jump:
        buttons.append(jump)

    if page_count > 1:
        buttons.append([InlineKeyboardButton(text="🔢 Обрати сторінки", callback_data="select_history_pages:preview")])
    buttons.append([InlineKeyboardButton(text="📋 Історія без превʼю", callback_data="show_history")])
    buttons.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="back_to_start")])

    await message.answer(
        f"🖼 Історія завантажень з превʼю ({len(history)} шт.)\n"
        f"Сторінка {page + 1}/{page_count}. Показано до {HISTORY_PAGE_SIZE} записів:",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons)
    )


async def send_history_selected_pages(message: types.Message, pages: list[int], preview: bool):
    history = visible_history(message.chat.id)
    if not history:
        await message.answer("Історія порожня.", reply_markup=build_main_menu())
        return

    combined_items = []
    for page in pages:
        combined_items.extend(get_history_page_items(history, page))

    if not combined_items:
        await message.answer("На обраних сторінках немає записів.", reply_markup=build_main_menu())
        return

    if preview:
        await send_history_preview_images(message, combined_items, len(history))

    buttons = []
    for i, entry in combined_items:
        real_index = entry.get("_history_index", len(history) - 1 - i)
        buttons.append([build_history_item_button(real_index, entry)])

    buttons.append([InlineKeyboardButton(
        text="📋 Уся історія", callback_data="show_history_preview" if preview else "show_history"
    )])
    buttons.append([InlineKeyboardButton(text="🛠 Службове меню", callback_data="service_menu")])
    buttons.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="back_to_start")])

    title = "🖼 Історія завантажень з превʼю" if preview else "📋 Історія завантажень"
    await message.answer(
        f"{title}\n"
        f"Сторінки: {format_selected_pages(pages)} ({len(combined_items)} шт.):",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons)
    )


def get_background_resume_items(chat_id: Optional[int] = None) -> tuple[list[tuple[int, dict]], list[tuple[int, dict]], list[tuple[int, dict]]]:
    scheduled = []
    unscheduled = []
    without_resume_url = []

    for index, entry in enumerate(db.load_history_summary()):
        if chat_id is not None and not can_access_entry(entry, chat_id):
            continue
        if entry.get("status") != "interrupted":
            continue
        if not entry.get("resume_url"):
            without_resume_url.append((index, entry))
            continue
        if entry.get("auto_resume_at"):
            scheduled.append((index, entry))
        else:
            unscheduled.append((index, entry))

    return scheduled, unscheduled, without_resume_url


def format_background_resume_retry_line(entry: dict, scheduled: bool) -> str:
    retry_count = int(entry.get("retry_count") or 0)
    next_retry = retry_count if scheduled else retry_count + 1

    if scheduled:
        return f"🔁 Спроба автодокачки: <b>{next_retry}</b> • запуск <code>{entry.get('auto_resume_at')}</code>"

    delay = get_auto_resume_delay(next_retry)
    return f"🔁 Наступна спроба: <b>{next_retry}</b> через {format_auto_resume_delay(delay)}"


async def send_background_resume_item(message: types.Message, index: int, entry: dict, retry_line: str = ""):
    await send_history_item_preview(message, index, entry)

    marker = get_history_item_marker(entry)
    title = entry.get("gallery_name") or "Без назви"
    lines = [f"{marker} <b>{html.escape(title[:80])}</b> (#{index + 1})"]
    if retry_line:
        lines.append(retry_line)
    lines.append(f"🖼 Файлів: {entry.get('image_count', 0)}")
    lines.append(f"📅 {entry.get('date', '')}")
    lines.append(f"🔗 {entry.get('url', '')}")

    keyboard = (
        build_resume_keyboard(index) if entry.get("resume_url")
        else build_redownload_keyboard(entry.get("url", ""), message.chat.id)
    )
    await message.answer("\n".join(lines), reply_markup=keyboard)


async def send_background_resumes(message: types.Message):
    scheduled, unscheduled, without_resume_url = get_background_resume_items(message.chat.id)

    if not scheduled and not unscheduled and not without_resume_url:
        await message.answer("⏳ Фонових докачок немає.", reply_markup=build_main_menu())
        return

    await message.answer("⏳ <b>Фонові докачки</b>")

    if scheduled:
        await message.answer("✅ <b>Заплановані:</b>")
        for index, entry in scheduled[:10]:
            await send_background_resume_item(message, index, entry, format_background_resume_retry_line(entry, True))

    if unscheduled:
        await message.answer("⚠️ <b>Не заплановані:</b>")
        for index, entry in unscheduled[:10]:
            await send_background_resume_item(message, index, entry, format_background_resume_retry_line(entry, False))

    if without_resume_url:
        await message.answer("🚫 <b>Без resume URL:</b>")
        for index, entry in without_resume_url[:10]:
            await send_background_resume_item(message, index, entry)

    buttons = []
    if unscheduled:
        buttons.append([InlineKeyboardButton(text="⏳ Запланувати незаплановані", callback_data="schedule_background_resumes")])
    if scheduled or unscheduled:
        buttons.append([InlineKeyboardButton(text="▶️ Запустити наступну докачку зараз", callback_data="start_next_background_resume")])
    buttons.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="back_to_start")])

    await message.answer("Дії з чергою фонових докачок:", reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))


def schedule_entry_for_background_resume(index: int, entry: dict, chat_id: int) -> bool:
    if not can_access_entry(entry, chat_id):
        return False
    if entry.get("status") != "interrupted" or not entry.get("resume_url"):
        return False

    retry_count = int(entry.get("retry_count") or 0) + 1
    delay = get_auto_resume_delay(retry_count)
    auto_resume_at = (datetime.now() + timedelta(seconds=delay)).strftime("%Y-%m-%d %H:%M:%S")
    db.update_history_entry(
        index,
        auto_resume_at=auto_resume_at,
        auto_resume_chat_id=str(chat_id),
        retry_count=retry_count
    )
    return True


async def run_download(message: types.Message, url: str, history_index: int, download_dir: Path):
    platform = video_platform(url)
    if platform:
        entry = db.get_history_entry(history_index)
        if entry.get("media_kind") != "video":
            # Older versions sent unsupported videos to gallery-dl's images directory.
            download_dir = VIDEO_DOWNLOAD_DIR / platform / str(message.chat.id) / f"retry_{entry['_id']}"
        return await run_video_download(message, url, history_index, download_dir)
    return await run_gallery_download(message, url, history_index, download_dir)


async def run_gallery_download(message: types.Message, url: str, history_index: int, download_dir: Path):
    download_id = db.find_download_id_by_index(history_index)
    current = db.get_history_entry(history_index)
    if current is not None and not current.get("owner_chat_id"):
        db.update_history_entry(history_index, owner_chat_id=str(message.chat.id))
    cfg = get_site_config(url)
    username = cfg.get("username")
    password = cfg.get("password")
    pixiv_download = is_pixiv_url(url)
    if pixiv_download and not pixiv_auth.has_token(message.chat.id):
        db.update_history_entry(history_index, status="interrupted", auto_resume_at="", auto_resume_chat_id="")
        await request_pixiv_login(message, url)
        return

    download_dir.mkdir(parents=True, exist_ok=True)

    cmd = [
        sys.executable, "-m", "gallery_dl",
        "--dest", str(download_dir),
        "--filename", "{num:0>4}.{extension}",
        "--windows-filenames",  # Keep gallery directories compatible with exFAT SSDs.
        "--no-mtime",
        "--retries",      str(CONFIG.get("gallery_dl_retries", 5)),
        "--sleep",        str(CONFIG.get("gallery_dl_sleep", 1)),
        "--sleep-request", str(CONFIG.get("gallery_dl_sleep_request", 1)),
    ]
    if pixiv_download:
        cmd.extend(["--config", str(pixiv_auth.token_path(message.chat.id).resolve())])
        cmd.extend(["-o", "extractor.pixiv.ugoira=true"])
    elif username and password:
        cmd.extend(["--username", username, "--password", password])
    cookies_browser = CONFIG.get("gallery_dl_cookies_browser", "")
    if cookies_browser:
        cmd.extend(["--cookies-from-browser", cookies_browser])
    if any(d in url.lower() for d in ["e-hentai.org", "exhentai.org"]):
        cookies_path = Path("cookies.txt")
        if cookies_path.exists():
            cmd.extend(["--cookies", str(cookies_path.resolve())])
    postprocessors = (list(PIXIV_POSTPROCESSORS) if pixiv_download else []) + [GALLERY_AUTHOR_POSTPROCESSOR]
    if source_platform(url) == "rule34":
        cmd.extend(["-o", "extractor.rule34.tags=true"])
    cmd.extend(["-o", "postprocessors=" + json.dumps(postprocessors), url])

    process = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=(os.name == "posix"),
        env={**os.environ, "PYTHONUNBUFFERED": "1"}, limit=256 * 1024,
    )

    loop = asyncio.get_running_loop()
    activity = DownloadActivity(loop.time())
    stall_timeout = PIXIV_STALL_TIMEOUT if pixiv_download else STALL_TIMEOUT

    # Підтягуємо кількість зображень з попередніх сеансів докачки
    prev_entry = db.load_history_summary()
    prev_image_count = prev_entry[history_index].get("image_count", 0) if history_index < len(prev_entry) else 0

    archive_state = {
        "processed_files": set(),
        "live_sent_files": set(),
        "pending_files": [],
        "pending_cleanup": [],
        "zip_paths": [],
        "archive_messages":[],
        "image_count": 0,
        "prev_image_count": prev_image_count,  # зображення з попередніх сеансів
        "part_number": 0,
        "preview_sent": False,
        "gallery_name": "",
        "safe_name": "",
        "last_image_at": loop.time()
    }

    output_lines: list[str] = []
    sent_error_lines: set[str] = set()
    stall_triggered = False
    seen_authors = set()

    def _is_gallery_error_line(line: str) -> bool:
        ll = line.lower()
        return any(kw in ll for kw in (
            "error", "warning", "exception", "failed", "forbidden",
            "unauthorized", "timeout", "timed out", "403", "404", "429", "ssl"
        ))

    async def _send_gallery_log(lines: list[str], title: str = "⚠️ <b>Лог gallery-dl:</b>"):
        if not lines:
            return
        text = "\n".join(lines[-20:])
        try:
            await message.answer(f"{title}\n<pre>{html.escape(text[:3000])}</pre>")
        except Exception as e:
            logging.error(f"Не вдалося відправити лог: {e}")

    async def _pipe_reader(stream: asyncio.StreamReader, stream_name: str):
        pending_errors: list[str] = []
        last_error_sent_at = 0.0
        while True:
            try:
                line = await stream.readline()
            except Exception:
                break
            if not line:
                break
            decoded = line.decode("utf-8", errors="ignore").rstrip("\n")
            if not decoded:
                continue
            authors = parse_gallery_authors(decoded, url) if stream_name == "stdout" else None
            if authors is not None:
                fresh = [a for a in authors if tuple(sorted(a.items())) not in seen_authors]
                if fresh:
                    persist_authors(download_id, url, fresh, "gallery-dl")
                    seen_authors.update(tuple(sorted(a.items())) for a in fresh)
                activity.touch(loop.time())
                continue
            tagged = f"[{stream_name}] {decoded}"
            activity.touch(loop.time())
            output_lines.append(tagged)
            logging.info(f"[gallery-dl] {tagged}")
            if _is_gallery_error_line(decoded) and tagged not in sent_error_lines:
                sent_error_lines.add(tagged)
                pending_errors.append(tagged)
            now = loop.time()
            if pending_errors and now - last_error_sent_at >= 5:
                await _send_gallery_log(pending_errors)
                pending_errors = []
                last_error_sent_at = now
        if pending_errors:
            await _send_gallery_log(pending_errors)

    async def _stop_process_by_interrupt():
        if process.returncode is not None:
            return
        try:
            if os.name == "posix":
                os.killpg(process.pid, signal.SIGINT)
            else:
                process.send_signal(signal.SIGINT)
        except ProcessLookupError:
            return
        except Exception as e:
            logging.error(f"[watchdog] Не вдалося надіслати SIGINT: {e}")
            return
        try:
            await asyncio.wait_for(process.wait(), timeout=10)
        except asyncio.TimeoutError:
            logging.warning("[watchdog] kill після таймауту SIGINT")
            try:
                if os.name == "posix":
                    os.killpg(process.pid, signal.SIGKILL)
                else:
                    process.kill()
                await process.wait()
            except Exception:
                pass

    async def _watchdog():
        nonlocal stall_triggered
        while process.returncode is None:
            await asyncio.sleep(1)
            if not activity.stalled(download_dir, loop.time(), stall_timeout):
                continue
            logging.warning(f"[watchdog] Немає активності завантаження {stall_timeout}с — SIGINT")
            stall_triggered = True
            await _stop_process_by_interrupt()
            await message.answer(f"⏱ Завантаження або конвертація не просувається понад {stall_timeout} сек — зупинив спробу.")
            return

    monitor_task = asyncio.create_task(monitor_folder_and_send_archives(download_dir, message, history_index, archive_state))
    stdout_task = asyncio.create_task(_pipe_reader(process.stdout, "stdout"))
    stderr_task = asyncio.create_task(_pipe_reader(process.stderr, "stderr"))
    watchdog_task = asyncio.create_task(_watchdog())

    try:
        await asyncio.wait_for(process.wait(), timeout=1800)
    except asyncio.TimeoutError:
        logging.warning("gallery-dl: загальний таймаут 30 хв")
        stall_triggered = True
        await _stop_process_by_interrupt()
    finally:
        watchdog_task.cancel()
        monitor_task.cancel()
        for t in (watchdog_task, monitor_task):
            try:
                await t
            except asyncio.CancelledError:
                pass
        try:
            await asyncio.wait_for(asyncio.gather(stdout_task, stderr_task, return_exceptions=True), timeout=5)
        except asyncio.TimeoutError:
            stdout_task.cancel()
            stderr_task.cancel()

    if process.returncode == 0:
        db.mark_author_check(download_id)
    animation_failed = False
    for path in get_downloaded_images(download_dir):
        if path.suffix.lower() not in ANIMATION_EXTENSIONS:
            continue
        try:
            await probe_animation(path)
        except (OSError, ValueError, asyncio.TimeoutError):
            animation_failed = True
            path.rename(make_unique_path(path.with_suffix(".mp4.failed")))
            logging.warning("Незавершену анімацію %s збережено для повторної обробки", path.name)
    if any("ugoira][error]" in line.lower() for line in output_lines):
        animation_failed = True
    if animation_failed:
        await message.answer("⚠️ Не вдалося завершити конвертацію анімації. Вихідні файли збережені на сервері.")

    full_output = "\n".join(output_lines)
    resume_url = extract_resume_url(full_output)
    pixiv_auth_failed = pixiv_download and any(
        "authenticationerror" in line.lower() for line in output_lines
    )
    if pixiv_auth_failed:
        resume_url = None  # Authentication needs user input, not background retries.
    error_lines = [ln for ln in output_lines if _is_gallery_error_line(ln)]
    unsent_errors = [ln for ln in error_lines if ln not in sent_error_lines]
    if unsent_errors:
        await _send_gallery_log(unsent_errors)
    if stall_triggered:
        await _send_gallery_log(output_lines, title="📋 <b>Останній лог gallery-dl перед зупинкою:</b>")

    interrupted = (process.returncode != 0) or resume_url or stall_triggered or animation_failed

    if interrupted:
        await flush_remaining_downloaded_images(download_dir, message, history_index, archive_state)
        total_image_count = archive_state["image_count"] + archive_state.get("prev_image_count", 0)

        retry_count = 0
        if resume_url:
            history = db.load_history_summary()
            retry_count = (history[history_index].get("retry_count") or 0) + 1 if history_index < len(history) else 1

        gave_up = bool(resume_url) and retry_count >= AUTO_RESUME_MAX_RETRIES

        auto_resume_at = ""
        if resume_url and AUTO_RESUME_ENABLED and not gave_up:
            delay = get_auto_resume_delay(retry_count)
            auto_resume_at = (datetime.now() + timedelta(seconds=delay)).strftime("%Y-%m-%d %H:%M:%S")

        db.update_history_entry(
            history_index,
            gallery_name=archive_state.get("gallery_name") or "in_progress",
            image_count=total_image_count,
            status="failed" if gave_up else "interrupted",
            resume_url="" if gave_up else (resume_url or ""),
            download_dir=str(download_dir),
            auto_resume_at=auto_resume_at,
            auto_resume_chat_id="" if gave_up else (str(message.chat.id) if resume_url and AUTO_RESUME_ENABLED else ""),
            retry_count=retry_count
        )
        cleanup_all_downloaded_images(archive_state)

        if pixiv_auth_failed:
            await request_pixiv_login(message, url)
            return

        if gave_up:
            await message.answer(
                f"🚫 Зупинив спроби докачки після {retry_count}.\n"
                f"📁 <b>{archive_state.get('gallery_name') or 'Без назви'}</b>\n"
                f"🖼 Збережено: {total_image_count} файлів\n\n"
                f"Схоже, сторінка більше недоступна (можливо, контент видалили).\n"
                f"Позначив запис як \"не вдалося завантажити\" — більше не намагатимусь автоматично.\n"
                f"За потреби можна скачати наново з історії.",
                reply_markup=build_main_menu()
            )
            return

        resume_text = f"\n🔁 Resume URL: {resume_url}" if resume_url else "\n🔁 Resume URL не знайдено."
        await message.answer(
            f"⚠️ Скачування перервано або неповне.\n"
            f"📦 Архівних частин (цей сеанс): {len(archive_state['zip_paths'])}\n"
            f"🖼 Файлів загалом: {total_image_count}"
            f"{resume_text}"
        )
        if resume_url:
            await message.answer("🔄 Можна продовжити з цього місця.", reply_markup=build_resume_keyboard(history_index))
            if AUTO_RESUME_ENABLED:
                delay_min = get_auto_resume_delay(retry_count) // 60
                await message.answer(
                    f"⏳ Автоматична докачка почнеться через {delay_min} хв, якщо інших задач не буде.\n"
                    f"Щоб скасувати — видали запис з історії."
                )
        await send_start_menu(message)
        return

    await finalize_streaming_archives(download_dir, message, history_index, archive_state)


class ChatMessageProxy:
    def __init__(self, chat_id: int):
        self.chat = SimpleNamespace(id=chat_id)

    async def answer(self, *args, **kwargs):
        return await bot.send_message(self.chat.id, *args, **kwargs)

    async def answer_photo(self, photo, **kwargs):
        return await bot.send_photo(self.chat.id, photo=photo, **kwargs)

    async def answer_animation(self, animation, **kwargs):
        return await bot.send_animation(self.chat.id, animation=animation, **kwargs)

    async def answer_video(self, video, **kwargs):
        return await bot.send_video(self.chat.id, video=video, **kwargs)

    async def answer_document(self, document, **kwargs):
        return await bot.send_document(self.chat.id, document=document, **kwargs)

    async def answer_media_group(self, media, **kwargs):
        return await bot.send_media_group(self.chat.id, media=media, **kwargs)


async def auto_resume_worker():
    global queue_worker_started
    while True:
        await asyncio.sleep(30)
        if not AUTO_RESUME_ENABLED:
            continue
        if active_downloads > 0 or not get_download_queue().empty():
            continue

        now = datetime.now()

        for entry in db.scheduled_downloads():
            index = db.find_history_index_by_id(entry["_id"])
            if index is None:
                continue
            auto_resume_at = entry.get("auto_resume_at", "")
            if entry.get("status") != "interrupted" or not entry.get("resume_url") or not auto_resume_at:
                continue

            try:
                resume_time = datetime.strptime(auto_resume_at, "%Y-%m-%d %H:%M:%S")
            except ValueError:
                logging.error(f"[auto_resume] Некоректний auto_resume_at для history_index={index}: {auto_resume_at}")
                db.update_history_entry(index, auto_resume_at="")
                continue

            if resume_time > now:
                continue

            chat_id = entry.get("auto_resume_chat_id", "")
            if not chat_id:
                logging.warning(f"[auto_resume] Немає chat_id для history_index={index}")
                db.update_history_entry(index, auto_resume_at="")
                continue

            download_dir_value = entry.get("download_dir")
            if not download_dir_value:
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                download_dir_value = str(BASE_DOWNLOAD_DIR / f"{timestamp}_{urlparse(entry['resume_url']).netloc}")

            logging.info(f"[auto_resume] Автодокачка history_index={index}")
            message = ChatMessageProxy(int(chat_id))
            try:
                await message.answer("⏩ Починаю автоматичну докачку...")
            except TelegramAPIError as error:
                logging.warning("Could not announce automatic resume: %s", error)
                continue

            if entry.get("media_kind") == "video" and int(chat_id) > 0:
                if enqueue_video_retry(int(chat_id), entry):
                    break
                continue
            db.update_history_entry(index, status="in_progress", auto_resume_at="", download_dir=download_dir_value)
            await get_download_queue().put((message, entry["resume_url"], entry["_id"], Path(download_dir_value)))

            if not queue_worker_started:
                queue_worker_started = True
                asyncio.create_task(queue_worker())
            break

async def queue_worker():
    global active_downloads
    queue = get_download_queue()
    while True:
        message, url, download_id, download_dir = await queue.get()
        active_downloads += 1
        try:
            history_index = db.find_history_index_by_id(download_id)
            if history_index is None:
                continue  # Запис могли видалити, доки він чекав у черзі.
            await run_download(message, url, history_index, download_dir)
        except Exception as e:
            logging.exception(f"Помилка в черзі для {url}: {e}")
            db.mark_download_interrupted(download_id)
            try:
                await message.answer(
                    "⚠️ Не вдалося завершити обробку. Збережені файли залишилися на сервері; перевір запис в історії.",
                    reply_markup=build_main_menu()
                )
            except Exception:
                logging.exception("Не вдалося повідомити про помилку завантаження")
        finally:
            active_downloads -= 1
            queue.task_done()


def _find_active_history_entry_by_url(url: str, chat_id: Optional[int] = None) -> Optional[int]:
    """Повертає індекс interrupted/in_progress запису для URL, якщо є."""
    normalized = normalize_gallery_url(url)
    history = db.load_history_summary()
    for i, entry in enumerate(history):
        if not can_access_entry(entry, chat_id):
            continue
        if normalize_gallery_url(entry.get("url", "")) != normalized:
            continue
        if entry.get("status") in ("interrupted", "in_progress"):
            return i
    return None


async def handle_url(message: types.Message, url: str):
    token = db.register_download_request(message.chat.id, url)
    if is_pixiv_url(url) and not pixiv_auth.has_token(message.chat.id):
        if message.chat.id in pixiv_auth.sessions or message.chat.id in pixiv_auth.exchanging:
            await message.answer(
                "📥 Посилання збережено. Заверши вхід у Pixiv, потім надішли /grab_pending, "
                "щоб завантажити всі відкладені посилання."
            )
        elif message.chat.type == "private":
            await start_pixiv_login(message, gallery_url=url)
        else:
            await request_pixiv_login(message, url)
        return
    # Спочатку перевіряємо чи є незавершене завантаження
    active_index = _find_active_history_entry_by_url(url, message.chat.id)
    if active_index is not None:
        db.discard_download_request(token, message.chat.id)
        entry = db.get_history_entry(active_index)
        status = entry.get("status")
        if status == "interrupted" and entry.get("resume_url"):
            await message.answer(
                f"⏸ Це посилання вже є в історії — скачування було перерване.\n\n"
                f"📁 <b>{entry['gallery_name']}</b>\n"
                f"{format_author_lines(entry)}"
                f"🖼 Збережено: {entry['image_count']} файлів\n"
                f"📅 {entry['date']}\n\n"
                f"Докачати з того самого місця?",
                reply_markup=build_resume_keyboard(active_index)
            )
        elif status == "interrupted":
            await message.answer(
                "Попередня спроба перервалася без даних для докачки. Можна почати завантаження наново:",
                reply_markup=build_redownload_keyboard(url, message.chat.id),
            )
        else:
            await message.answer(
                f"🟡 Це посилання вже завантажується.\n\n"
                f"📁 <b>{entry['gallery_name']}</b>\n"
                f"{format_author_lines(entry)}"
                f"📅 {entry['date']}",
                reply_markup=build_main_menu()
            )
        return

    existing_index = find_done_history_entry_by_url(url, message.chat.id)
    if existing_index is not None:
        db.discard_download_request(token, message.chat.id)
        entry = db.get_history_entry(existing_index)
        if entry.get("media_kind") == "video":
            await message.answer(f"🎬 <b>{html.escape(entry['gallery_name'])}</b>\n{format_author_lines(entry)}")
            await send_saved_videos(message, existing_index, entry)
            return
        await message.answer(
            f"♻️ Це посилання вже є в історії і архів уже скачано.\n\n"
            f"📁 <b>{entry['gallery_name']}</b>\n"
            f"{format_author_lines(entry)}"
            f"🖼 Файлів: {entry['image_count']}\n"
            f"📅 {entry['date']}\n\n"
            f"Відправляю готовий архів з історії."
        )
        await send_existing_archive_from_history(message, existing_index)
        return

    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📸 Грабуємо 👏🏽", callback_data=f"mode:new:{token}")],
        [InlineKeyboardButton(text="📥 Грабувати всі відкладені", callback_data="grab_pending")],
        [InlineKeyboardButton(text="📋 Історія", callback_data="show_history")]
    ])
    await message.answer(
        f"📥 Посилання збережено: <b>{html.escape(urlparse(url).netloc)}</b>\n\n"
        "Натисни «Грабуємо» зараз або пізніше надішли /grab_pending, "
        "щоб завантажити всі відкладені посилання.",
        reply_markup=keyboard,
    )


def enqueue_download_request(
    message: types.Message, token: str, handled_urls: Optional[set[str]] = None,
) -> tuple[str, int]:
    """Не чекає Telegram між перевіркою запиту, його споживанням та додаванням у чергу."""
    global queue_worker_started
    request = db.get_download_request(token, message.chat.id)
    if request is None:
        return "missing", 0
    url = request["url"]
    normalized_url = normalize_gallery_url(url)
    if request["pending"]:
        if handled_urls is not None:
            existing = normalized_url in handled_urls
        else:
            existing = (
                _find_active_history_entry_by_url(url, message.chat.id) is not None
                or find_done_history_entry_by_url(url, message.chat.id) is not None
            )
        if existing:
            db.discard_download_request(token, message.chat.id)
            return "existing", 0
    if is_pixiv_url(url) and not pixiv_auth.has_token(message.chat.id):
        return "auth", 0

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    platform = video_platform(url)
    root = VIDEO_DOWNLOAD_DIR / platform / str(message.chat.id) if platform else BASE_DOWNLOAD_DIR
    download_dir = root / f"{timestamp}_{urlparse(url).netloc}_{token}"
    download_id = db.claim_download_request(token, message.chat.id, str(download_dir),
                                            media_kind="video" if platform else "gallery")
    if download_id is None:
        return "missing", 0
    queue = get_download_queue()
    position = queue.qsize() + active_downloads + 1
    queue.put_nowait((message, url, download_id, download_dir))
    if handled_urls is not None:
        handled_urls.add(normalized_url)
    if not queue_worker_started:
        queue_worker_started = True
        asyncio.create_task(queue_worker())
    return "queued", position


async def grab_pending_downloads(message: types.Message):
    requests = db.list_pending_download_requests(message.chat.id)
    if not requests:
        await message.answer("📭 Немає відкладених посилань у цьому чаті.", reply_markup=build_main_menu())
        return

    queued = skipped = 0
    needs_login = []
    # Історію з усіма повідомленнями читаємо один раз на пакет, а не для кожного URL.
    handled_urls = {
        normalize_gallery_url(entry["url"]) for entry in visible_history(message.chat.id)
        if entry["status"] in ("in_progress", "interrupted")
        or (entry["status"] == "done" and (
            entry.get("archive_messages") or any(Path(p).exists() for p in entry.get("zip_parts", []))
            or (entry.get("media_kind") == "video" and (entry.get("has_image_messages") or entry.get("image_messages") or any(
                (Path(entry["download_dir"]) / item["file"]).is_file()
                for item in saved_videos(Path(entry["download_dir"])))))
        ))
    }
    for request in requests:
        status, _ = enqueue_download_request(message, request["token"], handled_urls)
        if status == "queued":
            queued += 1
        elif status == "auth":
            needs_login.append(request["url"])
        else:
            skipped += 1

    lines = [f"📥 Додано в чергу: <b>{queued}</b>. Завантажуватиму по черзі."]
    if skipped:
        lines.append(f"Вже оброблені посилання пропущено: {skipped}.")
    if needs_login:
        lines.append(
            f"🔐 Ще {len(needs_login)} посилань залишено у відкладених: потрібен вхід у Pixiv. "
            "Після входу надішли /grab_pending ще раз."
        )
    await message.answer("\n".join(lines), reply_markup=build_main_menu())
    if needs_login:
        await request_pixiv_login(message, needs_login[0])


async def send_existing_archive_from_history(message: types.Message, index: int):
    history = db.load_history_summary()
    if index < 0 or index >= len(history):
        await message.answer("Запис не знайдено.", reply_markup=build_main_menu())
        return

    entry = db.get_history_entry(index)
    if entry.get("media_kind") == "video":
        await send_saved_videos(message, index, entry)
        return
    zip_parts = get_zip_parts(entry)
    existing = [p for p in zip_parts if p.exists()]

    if entry.get("status") == "interrupted" and entry.get("resume_url"):
        await message.answer("⚠️ Це скачування ще не завершене. Можна докачати:", reply_markup=build_resume_keyboard(index))
        return

    preview_message = entry.get("preview_message") or {}
    if not preview_message and entry.get("preview_message_id"):
        preview_message = {
            "chat_id": entry.get("preview_chat_id") or message.chat.id,
            "message_id": entry.get("preview_message_id")
        }

    archive_messages = entry.get("archive_messages") or []
    if not archive_messages and entry.get("archive_message_id"):
        archive_messages = [{"chat_id": entry.get("archive_chat_id") or message.chat.id, "message_id": entry.get("archive_message_id")}]

    preview_ok = False
    if preview_message:
        try:
            await bot.forward_message(
                chat_id=message.chat.id,
                from_chat_id=int(preview_message.get("chat_id") or message.chat.id),
                message_id=int(preview_message["message_id"])
            )
            preview_ok = True
        except Exception as e:
            logging.error(f"Не вдалося переслати превʼю: {e}")

    if not preview_ok and existing:
        try:
            refs = get_image_refs_from_zip_parts(existing)
            if refs:
                with zipfile.ZipFile(refs[0]["zip_path"], 'r') as zf:
                    prev_data = zf.read(refs[0]["image_name"])
                sent_prev = await send_media_preview(
                    message, prev_data, Path(refs[0]["image_name"]).name,
                    caption=f"🖼 Превʼю архіву\nНазва: {entry['gallery_name']}\nФайлів: {entry['image_count']}"
                )
                download_id = entry.get("_id")
                if download_id:
                    db.set_preview_message(download_id, str(sent_prev.chat.id), sent_prev.message_id)
                preview_ok = True
        except Exception as e:
            logging.error(f"Не вдалося відправити превʼю з ZIP: {e}")

    if archive_messages and (not zip_parts or len(archive_messages) == len(zip_parts)):
        try:
            forwarded = 0
            for am in archive_messages:
                await bot.forward_message(
                    chat_id=message.chat.id,
                    from_chat_id=int(am.get("chat_id") or message.chat.id),
                    message_id=int(am["message_id"])
                )
                forwarded += 1
            suffix = " + превʼю" if preview_ok else ""
            await message.answer(f"✅ Архів переслано з історії Telegram{suffix}. Частин: {forwarded}", reply_markup=build_main_menu())
            return
        except Exception as e:
            logging.error(f"Не вдалося переслати архів з Telegram history: {e}")

    if not existing:
        await message.answer(
            "⚠️ Архів недоступний або був видалений.\n\nМожна скачати його наново:",
            reply_markup=build_redownload_keyboard(entry["url"], message.chat.id)
        )
        return

    sent_messages = []
    total_parts = len(existing)
    for part_number, zip_path in enumerate(existing, start=1):
        if zip_path.stat().st_size > MAX_DOCUMENT_UPLOAD_SIZE:
            if await send_file_link(message, entry["_id"], zip_path, zip_path.name):
                continue
        caption = (
            f"📦 {entry['gallery_name']}\n🖼 {entry['image_count']} файлів\n📅 {entry['date']}\n🔗 {entry['url']}"
            if total_parts == 1 else
            f"📦 {entry['gallery_name']} — частина {part_number}/{total_parts}\n🖼 {entry['image_count']} файлів загалом\n📅 {entry['date']}\n🔗 {entry['url']}"
        )
        data = zip_path.read_bytes()
        sent = await message.answer_document(
            types.BufferedInputFile(data, filename=zip_path.name),
            caption=caption,
            reply_markup=build_main_menu() if part_number == total_parts else None
        )
        sent_messages.append({"chat_id": str(sent.chat.id), "message_id": sent.message_id})

    download_id = entry.get("_id")
    if download_id and sent_messages:
        db.update_history_entry(
            index,
            archive_chat_id=sent_messages[0]["chat_id"],
            archive_message_id=sent_messages[0]["message_id"],
            archive_messages=sent_messages
        )

@dp.callback_query(F.data == "disk_usage")
async def disk_usage_callback(callback: types.CallbackQuery):
    import shutil

    def fmt(size):
        for unit in ["B", "KB", "MB", "GB", "TB"]:
            if size < 1024:
                return f"{size:.2f} {unit}"
            size /= 1024

    sections = ["💾 <b>Стан дисків</b>"]
    for label, path in (("Зображення", BASE_DOWNLOAD_DIR), ("Відео", VIDEO_DOWNLOAD_DIR),
                        ("Архіви", ARCHIVE_DIR)):
        resolved = path.resolve()
        probe = path
        # The videos subdirectory may not exist before the first download.
        while not probe.exists() and not probe.is_symlink() and probe != probe.parent:
            probe = probe.parent
        try:
            total, used, free = shutil.disk_usage(probe)
            sections.append(f"<b>{label}</b>: <code>{html.escape(str(resolved))}</code>\n"
                            f"Загалом: {fmt(total)} • Вільно: {fmt(free)}")
        except OSError:
            sections.append(f"<b>{label}</b>: сховище недоступне.")
    text = "\n\n".join(sections)

    await callback.answer()
    await callback.message.answer(text, reply_markup=build_service_menu())

@dp.callback_query(F.data == "show_history")
async def show_history_callback(callback: types.CallbackQuery):
    await callback.answer()
    await send_history(callback.message, page=get_last_history_page(callback.from_user.id, preview=False))


@dp.callback_query(F.data == "show_history_preview")
async def show_history_preview_callback(callback: types.CallbackQuery):
    await callback.answer()
    await send_history_with_preview(callback.message, page=get_last_history_page(callback.from_user.id, preview=True))

@dp.callback_query(F.data == "search_history")
async def search_history_callback(callback: types.CallbackQuery):
    await callback.answer()
    PENDING_SEARCH_REQUESTS.add(callback.from_user.id)
    PENDING_PARTIAL_REQUESTS.pop(callback.from_user.id, None)
    await callback.message.answer(
        "🔎 Введи частину назви або частину посилання для пошуку в історії.",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="⬅️ Скасувати", callback_data="back_to_start")]
        ])
    )


@dp.callback_query(F.data.startswith("history_page:"))
async def history_page_callback(callback: types.CallbackQuery):
    page = int(callback.data.split(":", 1)[1])
    set_last_history_page(callback.from_user.id, page, preview=False)
    await callback.answer()
    await send_history(callback.message, page=page)


@dp.callback_query(F.data.startswith("history_preview_page:"))
async def history_preview_page_callback(callback: types.CallbackQuery):
    page = int(callback.data.split(":", 1)[1])
    set_last_history_page(callback.from_user.id, page, preview=True)
    await callback.answer()
    await send_history_with_preview(callback.message, page=page)


@dp.callback_query(F.data.startswith("select_history_pages:"))
async def select_history_pages_callback(callback: types.CallbackQuery):
    mode = callback.data.split(":", 1)[1]
    history = visible_history(callback.message.chat.id)
    page_count = db.get_history_page_count(len(history))
    await callback.answer()
    PENDING_HISTORY_PAGE_REQUESTS[callback.from_user.id] = mode
    await callback.message.answer(
        f"🔢 Надішли номери сторінок або діапазон (усього сторінок: {page_count}).\n"
        f"Приклади: <code>1-3</code>, <code>1,3,5</code>, <code>2-4,8</code>",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="⬅️ Скасувати", callback_data="back_to_start")]
        ])
    )


@dp.callback_query(F.data == "export_history_json")
async def export_history_json_callback(callback: types.CallbackQuery):
    await callback.answer()
    history = await asyncio.to_thread(visible_history, callback.message.chat.id, include_media=True)
    if not history:
        await callback.message.answer("Історія порожня.", reply_markup=build_service_menu())
        return
    text = await asyncio.to_thread(json.dumps, history, ensure_ascii=False, indent=2)
    data = text.encode('utf-8')
    filename = f"history_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    await callback.message.answer_document(
        types.BufferedInputFile(data, filename=filename),
        caption=f"📄 Історія завантажень ({len(history)} записів)",
        reply_markup=build_service_menu()
    )


@dp.callback_query(F.data == "service_menu")
async def service_menu_callback(callback: types.CallbackQuery):
    await callback.answer()
    await callback.message.answer("🛠 <b>Службове меню</b>", reply_markup=build_service_menu())


@dp.callback_query(F.data == "background_resumes")
async def background_resumes_callback(callback: types.CallbackQuery):
    await callback.answer()
    await send_background_resumes(callback.message)


@dp.callback_query(F.data == "schedule_background_resumes")
async def schedule_background_resumes_callback(callback: types.CallbackQuery):
    scheduled, unscheduled, _ = get_background_resume_items(callback.message.chat.id)
    planned = 0

    for index, entry in unscheduled:
        if schedule_entry_for_background_resume(index, entry, callback.message.chat.id):
            planned += 1

    await callback.answer()
    await callback.message.answer(f"⏳ Заплановано фонових докачок: <b>{planned}</b>.")
    await send_background_resumes(callback.message)


@dp.callback_query(F.data == "start_next_background_resume")
async def start_next_background_resume_callback(callback: types.CallbackQuery):
    global queue_worker_started
    history = db.load_history_summary()
    candidates = [
        (index, entry) for index, entry in enumerate(history)
        if entry.get("status") == "interrupted" and entry.get("resume_url")
        and can_access_entry(entry, callback.message.chat.id)
    ]

    if not candidates:
        await callback.answer("Немає записів для докачки.", show_alert=True)
        return

    index, entry = candidates[0]
    resume_url = entry.get("resume_url")
    download_dir_value = entry.get("download_dir")
    if not download_dir_value:
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        download_dir_value = str(BASE_DOWNLOAD_DIR / f"{timestamp}_{urlparse(resume_url).netloc}")

    await callback.answer()
    queue = get_download_queue()
    position = queue.qsize() + active_downloads
    if position == 0:
        await callback.message.answer("▶️ Запускаю фонову докачку зараз...")
    else:
        await callback.message.answer(f"▶️ Фонову докачку додано в чергу. Позиція: {position + 1}")

    db.update_history_entry(
        index,
        status="in_progress",
        auto_resume_at="",
        auto_resume_chat_id=str(callback.message.chat.id),
        download_dir=download_dir_value
    )
    await queue.put((callback.message, resume_url, entry["_id"], Path(download_dir_value)))

    if not queue_worker_started:
        queue_worker_started = True
        asyncio.create_task(queue_worker())


@dp.callback_query(F.data == "dedup_history")
async def dedup_history_callback(callback: types.CallbackQuery):
    await callback.answer()
    removed, files = db.dedup_history()
    if removed == 0:
        await callback.message.answer("✅ Дублікатів не знайдено.", reply_markup=build_service_menu())
    else:
        await callback.message.answer(
            f"🧹 Видалено дублікатів: <b>{removed}</b>\nФайлів видалено з диску: <b>{files}</b>",
            reply_markup=build_service_menu()
        )


@dp.callback_query(F.data == "archive_all")
async def archive_all_callback(callback: types.CallbackQuery):
    await callback.answer()
    processed, moved = archive_all_entries()
    if moved == 0:
        await callback.message.answer(
            f"📦 Нічого переносити — або архіви вже в <code>{ARCHIVE_DIR}</code>, або файлів немає.",
            reply_markup=build_service_menu()
        )
    else:
        await callback.message.answer(
            f"📦 Готово!\nЗаписів оброблено: <b>{processed}</b>\nФайлів перенесено: <b>{moved}</b>",
            reply_markup=build_service_menu()
        )


@dp.callback_query(F.data == "back_to_start")
async def back_to_start_callback(callback: types.CallbackQuery):
    PENDING_SEARCH_REQUESTS.discard(callback.from_user.id)
    PENDING_PARTIAL_REQUESTS.pop(callback.from_user.id, None)
    PENDING_HISTORY_PAGE_REQUESTS.pop(callback.from_user.id, None)
    await callback.answer()
    await callback.message.answer(
        "👋 <b>PixGrabber Bot</b>\n\nНадішли посилання — для завантаження.",
        reply_markup=build_main_menu()
    )


@dp.callback_query(F.data.startswith("history_item:"))
async def history_item_callback(callback: types.CallbackQuery):
    index = int(callback.data.split(":", 1)[1])
    history = db.load_history_summary()

    if index >= len(history):
        await callback.answer("Запис не знайдено.", show_alert=True)
        return

    entry = db.get_history_entry(index)
    if entry.get("media_kind") == "video":
        if not can_access_entry(entry, callback.message.chat.id):
            await callback.answer("Запис не знайдено.", show_alert=True)
            return
        await callback.answer()
        status_label = {"done": "завершено", "interrupted": "перервано",
                        "in_progress": "завантажується", "failed": "помилка"}.get(entry["status"], entry["status"])
        await callback.message.answer(
            f"🎬 <b>{html.escape(entry['gallery_name'])}</b>\n"
            f"{format_author_lines(entry)}"
            f"Відео: {entry['image_count']} • {status_label}\n"
            f"📁 <code>{html.escape(entry['download_dir'])}</code>\n"
            f"🔗 {html.escape(entry['url'])}",
            reply_markup=build_video_history_keyboard(index, entry))
        return
    zip_parts = get_zip_parts(entry)
    status = entry.get("status", "done")

    await callback.answer()

    if status == "interrupted" and entry.get("resume_url"):
        partial_request = prepare_partial_request(entry, index)
        await send_history_item_preview(callback.message, index, entry)
        partial_text = ""
        if partial_request:
            PENDING_PARTIAL_REQUESTS[callback.from_user.id] = partial_request
            partial_text = (
                "\n\n🖼 Можеш одразу написати номери файлів або діапазон.\n"
                "Приклади: <code>1-5</code>, <code>1,3,7</code>, <code>2-4,8</code>"
            )
        await callback.message.answer(
            f"⏸ <b>{entry['gallery_name']}</b>\n"
            f"{format_author_lines(entry)}"
            f"🖼 Збережено: {entry['image_count']} файлів\n"
            f"📅 {entry['date']}\n"
            f"🔗 {entry['url']}"
            f"{partial_text}",
            reply_markup=build_resume_keyboard(index)
        )
        return

    if status == "in_progress":
        partial_request = prepare_partial_request(entry, index)
        await send_history_item_preview(callback.message, index, entry)
        partial_text = ""
        if partial_request:
            PENDING_PARTIAL_REQUESTS[callback.from_user.id] = partial_request
            partial_text = (
                "\n\n🖼 Можеш одразу написати номери файлів або діапазон.\n"
                "Приклади: <code>1-5</code>, <code>1,3,7</code>, <code>2-4,8</code>"
            )
        await callback.message.answer(
            f"🟡 <b>{entry['gallery_name']}</b>\n"
            f"{format_author_lines(entry)}"
            f"🖼 Завантажено: {entry['image_count']} файлів\n"
            f"📅 {entry['date']}\n"
            f"🔗 {entry['url']}"
            f"{partial_text}",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🖼 Переслати вибрані файли", callback_data=f"partial:{index}")],
                [InlineKeyboardButton(text="🗑 Видалити з історії", callback_data=f"delete_history_item:{index}")],
                [InlineKeyboardButton(text="⬅️ До історії", callback_data="show_history")]
            ])
        )
        return

    partial_request = prepare_partial_request(entry, index)

    if not any(p.exists() for p in zip_parts) \
       and not entry.get("archive_message_id") \
       and not entry.get("archive_messages") \
       and not partial_request:
        await callback.message.answer(
            f"⚠️ Архів для <b>{entry['gallery_name']}</b> недоступний або видалений.\n\n"
            f"{format_author_lines(entry)}\n"
            f"Можна спробувати скачати наново:\n{entry['url']}",
            reply_markup=build_redownload_keyboard(entry["url"], callback.message.chat.id)
        )
        return

    await send_history_item_preview(callback.message, index, entry)

    partial_text = ""
    if partial_request:
        PENDING_PARTIAL_REQUESTS[callback.from_user.id] = partial_request
        partial_text = (
            "\n\n🖼 Можеш одразу написати номери файлів або діапазон.\n"
            "Приклади: <code>1-5</code>, <code>1,3,7</code>, <code>2-4,8</code>"
        )

    await callback.message.answer(
        f"📁 <b>{entry['gallery_name']}</b>\n"
        f"{format_author_lines(entry)}"
        f"🖼 Файлів: {entry['image_count']}\n"
        f"📅 {entry['date']}\n"
        f"🔗 {entry['url']}"
        f"{partial_text}",
        reply_markup=build_history_actions_keyboard(index, entry["url"])
    )


@dp.callback_query(F.data.startswith("get_url:"))
async def get_url_callback(callback: types.CallbackQuery):
    index = int(callback.data.split(":", 1)[1])
    history = db.load_history_summary()
    if index >= len(history):
        await callback.answer("Запис не знайдено.", show_alert=True)
        return
    entry = db.get_history_entry(index)
    await callback.answer()
    await callback.message.answer(
        f"🔗 Посилання для <b>{entry['gallery_name']}</b>:\n<a href=\"{entry['url']}\">{entry['url']}</a>",
        reply_markup=build_main_menu()
    )


@dp.callback_query(F.data.startswith("delete_history_item:"))
async def delete_history_item_callback(callback: types.CallbackQuery):
    index = int(callback.data.split(":", 1)[1])
    history = db.load_history_summary()
    if index >= len(history):
        await callback.answer("Запис не знайдено.", show_alert=True)
        return

    entry = db.get_history_entry(index)
    PENDING_DELETE_REQUESTS[callback.from_user.id] = index
    await callback.answer()
    await callback.message.answer(
        f"🗑 Видалити <b>{entry.get('gallery_name', 'Без назви')}</b> з історії?\n\n"
        f"Напиши <code>DELETE</code> великими літерами для підтвердження, або /cancel для скасування.",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="⬅️ Скасувати", callback_data="cancel_delete")]
        ])
    )


@dp.callback_query(F.data == "cancel_delete")
async def cancel_delete_callback(callback: types.CallbackQuery):
    PENDING_DELETE_REQUESTS.pop(callback.from_user.id, None)
    await callback.answer("Скасовано.")
    await callback.message.answer("Видалення скасовано.", reply_markup=build_main_menu())


@dp.callback_query(F.data.startswith("archive_item:"))
async def archive_item_callback(callback: types.CallbackQuery):
    index = int(callback.data.split(":", 1)[1])
    history = db.load_history_summary()
    if index >= len(history):
        await callback.answer("Запис не знайдено.", show_alert=True)
        return
    entry = db.get_history_entry(index)
    moved_count, moved_paths = move_entry_archives_to_archive_dir(index)
    await callback.answer()
    if moved_count == 0:
        await callback.message.answer(
            f"⚠️ Не знайшов ZIP-файлів для перенесення у папку <code>{ARCHIVE_DIR}</code>.",
            reply_markup=build_history_actions_keyboard(index, entry.get("url", ""))
        )
        return
    await callback.message.answer(
        f"📁 Переніс архів у папку <code>{ARCHIVE_DIR}</code>.\n"
        f"Файлів перенесено: {moved_count}\n"
        f"Перший файл: <code>{Path(moved_paths[0]).name}</code>",
        reply_markup=build_history_actions_keyboard(index, entry.get("url", ""))
    )


@dp.callback_query(F.data.startswith("all_photos:"))
async def all_photos_callback(callback: types.CallbackQuery):
    index = int(callback.data.split(":", 1)[1])
    history = db.load_history_summary()
    if index >= len(history):
        await callback.answer("Запис не знайдено.", show_alert=True)
        return

    entry = db.get_history_entry(index)

    if entry.get("status") == "interrupted" and entry.get("resume_url"):
        await callback.answer()
        await callback.message.answer(
            "⚠️ Це завантаження ще не завершене. Спочатку докачай його.",
            reply_markup=build_resume_keyboard(index)
        )
        return

    partial_request = prepare_partial_request(entry, index)
    if not partial_request:
        await callback.answer()
        await callback.message.answer(
            "⚠️ Фото недоступні. Можна скачати наново:",
            reply_markup=build_redownload_keyboard(entry["url"], callback.message.chat.id)
        )
        return

    image_count = partial_request["image_count"]
    selected_indexes = list(range(image_count))
    existing_zips = [Path(p) for p in partial_request.get("zip_parts", []) if Path(p).exists()]
    image_messages = get_image_messages(entry)

    await callback.answer()

    if existing_zips:
        image_refs = get_image_refs_from_zip_parts(existing_zips)
        if not refs_have_webp(image_refs, selected_indexes):
            selected_messages = find_image_messages_for_refs(image_refs, selected_indexes, image_messages, kind=None)
            if selected_messages and await forward_selected_images_from_history(selected_messages, list(range(len(selected_messages))), callback.message):
                return

        await request_photo_send(image_refs, selected_indexes, callback.message, callback.from_user.id, index, image_messages)
        return

    if image_messages:
        expected_count = int(entry.get("image_count") or 0)
        if expected_count and len(image_messages) < expected_count:
            await callback.message.answer(
                f"⚠️ У Telegram history є тільки <b>{len(image_messages)}</b> з <b>{expected_count}</b> фото.\n"
                f"ZIP-файли для повного набору не знайдені локально.\n"
                f"Можу переслати тільки кешовані фото або архів.",
                reply_markup=build_history_actions_keyboard(index, entry.get("url", ""))
            )
            return
        if await forward_selected_images_from_history(image_messages, selected_indexes, callback.message):
            return

    await callback.message.answer("Фото більше не знайдено.", reply_markup=build_main_menu())


@dp.callback_query(F.data.startswith("partial:"))
async def partial_resend_request(callback: types.CallbackQuery):
    index = int(callback.data.split(":", 1)[1])
    history = db.load_history_summary()
    if index >= len(history):
        await callback.answer("Запис не знайдено.", show_alert=True)
        return

    entry = db.get_history_entry(index)

    if entry.get("status") == "interrupted" and entry.get("resume_url"):
        await callback.answer()
        await callback.message.answer(
            "⚠️ Це завантаження ще не завершене. Спочатку докачай його.",
            reply_markup=build_resume_keyboard(index)
        )
        return

    partial_request = prepare_partial_request(entry, index)
    if not partial_request:
        await callback.answer()
        await callback.message.answer(
            "⚠️ Архів недоступний або був видалений.\nМожна скачати його наново:",
            reply_markup=build_redownload_keyboard(entry["url"], callback.message.chat.id)
        )
        return

    PENDING_PARTIAL_REQUESTS[callback.from_user.id] = partial_request

    image_count = partial_request["image_count"]
    preview_count = min(10, image_count)
    existing_zip_parts = [Path(p) for p in partial_request.get("zip_parts", []) if Path(p).exists()]
    image_messages = get_image_messages(entry)
    image_refs = []

    if existing_zip_parts:
        try:
            image_refs = get_image_refs_from_zip_parts(existing_zip_parts)
        except Exception as e:
            logging.error(f"Не вдалося прочитати ZIP parts: {e}")

    preview_lines = (
        [f"{i + 1}. {Path(image_refs[i]['image_name']).name}" for i in range(preview_count)]
        if image_refs else
        [f"{i + 1}. {image_messages[i].get('file_name', 'photo')}" for i in range(preview_count)]
    )

    await callback.answer()
    await callback.message.answer(
        f"🖼 <b>{entry['gallery_name']}</b>\n"
        f"В архіві <b>{image_count}</b> файлів.\n\n"
        f"Надішли номери файлів або діапазон.\n"
        f"Приклади: <code>1-5</code>, <code>1,3,7</code>, <code>2-4,8</code>\n\n"
        f"Перші {preview_count} файлів:\n" + "\n".join(preview_lines)
    )


@dp.callback_query(F.data.startswith("resume:"))
async def resume_download(callback: types.CallbackQuery):
    global queue_worker_started
    index = int(callback.data.split(":", 1)[1])
    history = db.load_history_summary()
    if index >= len(history):
        await callback.answer("Запис не знайдено.", show_alert=True)
        return

    entry = db.get_history_entry(index)
    if entry.get("media_kind") == "video" and callback.message.chat.id > 0:
        if not enqueue_video_retry(callback.message.chat.id, entry):
            await callback.answer("Відео вже завантажене або додане в чергу.", show_alert=True)
            return
        await callback.answer()
        await callback.message.answer("⏩ Докачку відео додано в чергу.")
        return
    resume_url = entry.get("resume_url")
    download_dir_value = entry.get("download_dir")

    if not resume_url:
        await callback.answer("Немає даних для докачки.", show_alert=True)
        return

    if not download_dir_value:
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        download_dir_value = str(BASE_DOWNLOAD_DIR / f"{timestamp}_{urlparse(resume_url).netloc}")
        db.update_history_entry(index, download_dir=download_dir_value)

    await callback.answer()
    queue = get_download_queue()
    position = queue.qsize() + active_downloads
    if position == 0:
        await callback.message.answer("⏩ Продовжую скачування з того самого місця...")
    else:
        await callback.message.answer(f"⏩ Докачку додано в чергу. Позиція: {position + 1}")

    db.update_history_entry(index, status="in_progress", auto_resume_at="", auto_resume_chat_id="")
    await queue.put((callback.message, resume_url, entry["_id"], Path(download_dir_value)))

    if not queue_worker_started:
        queue_worker_started = True
        asyncio.create_task(queue_worker())


@dp.callback_query(F.data.startswith("mode:"))
async def process_mode(callback: types.CallbackQuery):
    _, action, token = callback.data.split(":", 2)
    status, position = enqueue_download_request(callback.message, token)
    if status == "missing":
        await callback.answer("Це посилання вже додано в чергу або кнопка застаріла.", show_alert=True)
        return
    if status == "existing":
        await callback.answer("Це посилання вже є в історії. Перевір /history.", show_alert=True)
        return
    await callback.answer()
    if status == "auth":
        request = db.get_download_request(token, callback.message.chat.id)
        if request:
            await request_pixiv_login(callback.message, request["url"])
        return

    text = "✅ Починаю скачування..." if position == 1 else f"✅ Додано в чергу. Позиція: {position}"
    try:
        await callback.message.edit_text(text)
    except TelegramAPIError:
        await callback.message.answer(text)


@dp.callback_query(F.data == "grab_pending")
async def grab_pending_callback(callback: types.CallbackQuery):
    await callback.answer()
    await grab_pending_downloads(callback.message)


@dp.message(Command("grab_pending"))
async def cmd_grab_pending(message: types.Message):
    await grab_pending_downloads(message)


@dp.callback_query(F.data.startswith("video_document:"))
async def video_document_callback(callback: types.CallbackQuery):
    index = int(callback.data.split(":", 1)[1])
    history = db.load_history_summary()
    if (index < 0 or index >= len(history) or history[index].get("media_kind") != "video"
            or not can_access_entry(history[index], callback.message.chat.id)):
        await callback.answer("Запис не знайдено в цьому чаті.", show_alert=True)
        return
    await callback.answer()
    await send_saved_videos(callback.message, index, history[index], as_document=True)


@dp.callback_query(F.data.startswith("resend:"))
async def resend_zip(callback: types.CallbackQuery):
    index = int(callback.data.split(":", 1)[1])
    await callback.answer()
    await send_existing_archive_from_history(callback.message, index)


@dp.message(Command("search"))
async def cmd_search(message: types.Message):
    PENDING_SEARCH_REQUESTS.add(message.from_user.id)
    PENDING_PARTIAL_REQUESTS.pop(message.from_user.id, None)
    await message.answer("🔎 Введи частину назви або частину посилання.", reply_markup=build_main_menu())


async def start_video_login(message, platform: str):
    if message.chat.type != "private":
        await message.answer("Підключення акаунта доступне лише в особистому чаті з ботом.")
        return
    pixiv_auth.sessions.pop(message.chat.id, None)
    video_auth.pending[message.chat.id] = platform
    await message.answer(
        f"🔐 <b>Підключення {PLATFORMS[platform]}</b>\n\n"
        f"1. Увійди на <b>{platform}.com</b> у своєму браузері.\n"
        "2. Експортуй cookies цього сайту у текстовому форматі <b>Netscape</b>. "
        "Для цього зручно скористатися, наприклад, розширенням "
        '<a href="https://chromewebstore.google.com/detail/get-cookiestxt-locally/cclelndahbckbenkjhflpdbgdldlbecc">'
        "Get cookies.txt LOCALLY</a> для Chrome.\n"
        "3. Надішли файл <code>cookies.txt</code> сюди як документ (до 256 КіБ).\n\n"
        "Cookies дають доступ до твого акаунта — це приватний файл. "
        "Бот збереже лише cookies обраного сайту для цього особистого чату "
        "і спробує видалити повідомлення з файлом. Пароль не потрібен.\n"
        "Після збереження cookies невдалі відео цього сервісу з історії автоматично повернуться в чергу.\n"
        "Скасувати: /cancel.", link_preview_options=types.LinkPreviewOptions(is_disabled=True))


@dp.message(Command("facebook_login", "instagram_login", "tiktok_login", "youtube_login"))
async def cmd_video_login(message: types.Message):
    platform = message.text.split()[0].split("@")[0][1:].removesuffix("_login")
    await start_video_login(message, platform)


@dp.callback_query(F.data == "video_accounts")
async def video_accounts_callback(callback: types.CallbackQuery):
    await callback.answer()
    if callback.message.chat.type != "private":
        await callback.message.answer("Керування акаунтами доступне в особистому чаті.")
        return
    buttons = []
    lines = ["🎬 <b>Акаунти для завантаження відео</b>"]
    for platform, label in PLATFORMS.items():
        lines.append(f"{label}: {video_auth.status(callback.message.chat.id, platform)}")
        buttons.append([
            InlineKeyboardButton(text=f"🔐 {label}", callback_data=f"video_login:{platform}"),
            InlineKeyboardButton(text="Відключити", callback_data=f"video_logout:{platform}"),
        ])
        buttons.append([video_retry_button(platform)])
    await callback.message.answer("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))


@dp.callback_query(F.data.startswith("video_retry:"))
async def video_retry_callback(callback: types.CallbackQuery):
    platform = callback.data.split(":", 1)[1]
    if platform not in PLATFORMS:
        await callback.answer("Невідомий сервіс.", show_alert=True)
        return
    # Queue first so a failed Telegram acknowledgement cannot lose the retry request.
    try:
        queued = enqueue_failed_videos(callback.message.chat.id, platform)
    except VideoAuthError as exc:
        await callback.answer()
        await callback.message.answer(f"🔐 {html.escape(str(exc))}")
        await suggest_video_login(callback.message, platform, required=True)
        return
    await callback.answer()
    text = (f"⏩ Додано в чергу невдалих відео {PLATFORMS[platform]}: <b>{queued}</b>."
            if queued else f"Немає невдалих відео {PLATFORMS[platform]} для повторної спроби.")
    await callback.message.answer(text, reply_markup=build_main_menu())


@dp.callback_query(F.data.startswith("video_login:"))
async def video_login_callback(callback: types.CallbackQuery):
    await callback.answer()
    platform = callback.data.split(":", 1)[1]
    if platform in PLATFORMS:
        await start_video_login(callback.message, platform)


@dp.callback_query(F.data.startswith("video_logout:"))
async def video_logout_callback(callback: types.CallbackQuery):
    await callback.answer()
    platform = callback.data.split(":", 1)[1]
    if callback.message.chat.type == "private" and platform in PLATFORMS:
        video_auth.disconnect(callback.message.chat.id, platform)
        video_auth.pending.pop(callback.message.chat.id, None)
        await callback.message.answer(f"{PLATFORMS[platform]} відключено. Збережені відео залишаються на диску.")


@dp.message(Command("cancel"), lambda message: message.chat.id in video_auth.pending)
async def cancel_video_login(message: types.Message):
    video_auth.pending.pop(message.chat.id, None)
    await message.answer("Підключення скасовано.", reply_markup=build_main_menu())


@dp.message(F.document, lambda message: message.chat.type == "private"
            and message.chat.id in video_auth.pending)
async def receive_video_cookies(message: types.Message):
    platform = video_auth.pending[message.chat.id]
    try:
        declared_size = message.document.file_size
        logging.info("Video cookie upload for %s: declared_bytes=%s", platform, declared_size)
        if declared_size is not None:
            check_cookie_size(declared_size)
        with CookieUploadBuffer() as buffer:
            await bot.download(message.document, destination=buffer)
            raw = buffer.getvalue()
            logging.info("Video cookie upload for %s: downloaded_bytes=%s", platform, len(raw))
            video_auth.save(message.chat.id, platform, raw)
    except VideoAuthError as exc:
        await message.answer(f"⚠️ {html.escape(str(exc))}")
    except TelegramAPIError:
        await message.answer("Не вдалося отримати файл. Надішли його ще раз.")
    else:
        video_auth.pending.pop(message.chat.id, None)
        queued = enqueue_failed_videos(message.chat.id, platform)
        note = (f"⏩ Автоматично додано в чергу невдалих відео: <b>{queued}</b>."
                if queued else "Невдалих відео для повторної спроби зараз немає.")
        await message.answer(f"✅ Сесію {PLATFORMS[platform]} збережено.\n{note}\n"
                             "Для ще не запущених посилань: /grab_pending.",
                             reply_markup=InlineKeyboardMarkup(inline_keyboard=[[video_retry_button(platform)]]))
    finally:
        try:
            await message.delete()
        except TelegramAPIError:
            pass


@dp.message(Command("pixiv_login"))
async def cmd_pixiv_login(message: types.Message):
    await start_pixiv_login(message)


@dp.callback_query(F.data == "pixiv_login")
async def pixiv_login_callback(callback: types.CallbackQuery):
    await callback.answer()
    await start_pixiv_login(callback.message)


@dp.callback_query(F.data == "pixiv_login_cancel")
async def pixiv_login_cancel_callback(callback: types.CallbackQuery):
    await callback.answer()
    try:
        pixiv_auth.cancel(callback.message.chat.id)
    except PixivAuthError as e:
        await callback.message.answer(str(e))
        return
    await callback.message.answer("Вхід у Pixiv скасовано.", reply_markup=build_main_menu())


@dp.message(Command("cancel"), lambda message: message.chat.id in pixiv_auth.sessions
            or message.chat.id in pixiv_auth.exchanging)
async def cancel_pixiv_login(message: types.Message):
    try:
        pixiv_auth.cancel(message.chat.id)
    except PixivAuthError as e:
        await message.answer(str(e))
        return
    await message.answer("Вхід у Pixiv скасовано.", reply_markup=build_main_menu())


# Register before URL/photo-selection handlers: a full callback URL is a code,
# not a gallery URL. Authentication input never goes into download history.
@dp.message(F.text, lambda message: message.chat.type == "private"
            and (message.chat.id in pixiv_auth.sessions or message.chat.id in pixiv_auth.exchanging)
            and not message.text.startswith("/")
            and (not re.match(r"https?://", message.text) or is_oauth_response(message.text)))
async def receive_pixiv_code(message: types.Message):
    try:
        gallery_url = await pixiv_auth.finish(message.chat.id, message.text)
    except PixivAuthError as e:
        await message.answer(str(e), reply_markup=build_pixiv_login_keyboard())
        return
    finally:
        try:
            await message.delete()
        except Exception:
            pass  # Telegram may deny deletion; never log the authorization code.
    await message.answer("✅ Pixiv підключено. Вхід збережено для цього особистого чату.")
    if gallery_url:
        await handle_url(message, gallery_url)
    else:
        await message.answer("Надішли посилання Pixiv для завантаження.", reply_markup=build_main_menu())


@dp.message(F.text, lambda message: is_oauth_response(message.text))
async def stale_pixiv_code(message: types.Message):
    try:
        await message.delete()
    except Exception:
        pass
    await message.answer(
        "Для цього коду немає активного входу. Натисни «Підключити Pixiv» та отримай новий код.",
        reply_markup=build_pixiv_login_keyboard(),
    )


@dp.message(Command("history"))
async def cmd_history(message: types.Message):
    await send_history(message, page=get_last_history_page(message.from_user.id, preview=False))


@dp.message(Command("start"))
async def cmd_start(message: types.Message):
    await message.answer(
        "👋 <b>PixGrabber Bot</b>\n\nНадішли посилання — для завантаження.",
        reply_markup=build_main_menu()
    )


@dp.message(F.text.regexp(r'^https?://\S+'))
async def on_link(message: types.Message):
    urls = list(dict.fromkeys(
        url for url in re.findall(r'https?://[^\s<>"\']+', message.text)
        if not is_oauth_response(url)
    ))
    # Усі URL з повідомлення зберігаємо до першого await, навіть якщо Telegram відповідає повільно.
    for url in urls:
        db.register_download_request(message.chat.id, url)
    for url in urls:
        await handle_url(message, url)


@dp.message(F.text)
async def handle_partial_selection(message: types.Message):
    if message.from_user.id in PENDING_SEARCH_REQUESTS:
        PENDING_SEARCH_REQUESTS.discard(message.from_user.id)
        await send_search_results(message, message.text.strip())
        return

    if message.from_user.id in PENDING_HISTORY_PAGE_REQUESTS:
        mode = PENDING_HISTORY_PAGE_REQUESTS.pop(message.from_user.id)
        history = visible_history(message.chat.id)
        page_count = db.get_history_page_count(len(history))
        try:
            pages = parse_photo_selection(message.text, page_count)
        except ValueError as e:
            await message.answer(f"⚠️ {e}\n\nСпробуй ще раз. Приклади: <code>1-3</code>, <code>1,3,5</code>")
            PENDING_HISTORY_PAGE_REQUESTS[message.from_user.id] = mode
            return

        normalized = message.text.strip().replace(' ', '')
        first_part = next((p for p in normalized.split(',') if p), '')
        if first_part:
            first_page = int(first_part.split('-')[0]) - 1
            set_last_history_page(message.from_user.id, first_page, preview=(mode == "preview"))

        await send_history_selected_pages(message, pages, preview=(mode == "preview"))
        return

    if message.from_user.id in PENDING_DELETE_REQUESTS:
        index = PENDING_DELETE_REQUESTS.pop(message.from_user.id)
        if message.text.strip() == "DELETE":
            history = db.load_history_summary()
            if index >= len(history) or not can_access_entry(history[index], message.chat.id):
                await message.answer("Запис не знайдено в цьому чаті.")
                return
            deleted_entry = db.delete_history_entry(index)
            if not deleted_entry:
                await message.answer("Запис не знайдено.", reply_markup=build_main_menu())
                return
            pending = PENDING_PARTIAL_REQUESTS.get(message.from_user.id)
            if pending and pending.get("history_index") == index:
                PENDING_PARTIAL_REQUESTS.pop(message.from_user.id, None)
            await message.answer(
                f"🗑 Видалено з історії: <b>{deleted_entry.get('gallery_name', 'Без назви')}</b>\n"
                "Збережені файли залишилися на диску.",
                reply_markup=build_main_menu()
            )
        else:
            await message.answer("❌ Невірне слово. Видалення скасовано.", reply_markup=build_main_menu())
        return

    pending = PENDING_PARTIAL_REQUESTS.get(message.from_user.id)
    if not pending:
        await send_start_menu(message)
        return

    zip_parts = [Path(p) for p in pending.get("zip_parts", [])]
    existing_zips = [p for p in zip_parts if p.exists()]
    history_index = pending.get("history_index")
    entry = (db.get_history_entry(history_index) or {}) if history_index is not None else {}
    image_messages = get_image_messages(entry)

    if not existing_zips and not image_messages:
        PENDING_PARTIAL_REQUESTS.pop(message.from_user.id, None)
        if entry:
            await message.answer("Архів більше не знайдено. Можна скачати наново:", reply_markup=build_redownload_keyboard(entry["url"], message.chat.id))
        else:
            await message.answer("Архів більше не знайдено.", reply_markup=build_main_menu())
        return

    try:
        image_count = pending.get("image_count", 0)
        selected_indexes = parse_photo_selection(message.text, image_count)

        if existing_zips:
            image_refs = get_image_refs_from_zip_parts(existing_zips)
            if not refs_have_webp(image_refs, selected_indexes):
                selected_messages = find_image_messages_for_refs(image_refs, selected_indexes, image_messages, kind=None)
                if selected_messages and await forward_selected_images_from_history(selected_messages, list(range(len(selected_messages))), message):
                    return

            await request_photo_send(image_refs, selected_indexes, message, message.from_user.id, history_index, image_messages)
            return

        if image_messages and await forward_selected_images_from_history(image_messages, selected_indexes, message):
            return

        await message.answer("Архів більше не знайдено.", reply_markup=build_main_menu())
    except ValueError as e:
        await message.answer(f"⚠️ {e}\n\nСпробуй ще раз. Приклади: <code>1-5</code>, <code>1,3,7</code>, <code>2-4,8</code>")
        return
    except Exception as e:
        logging.error(f"Помилка вибору частини фото: {e}")
        await message.answer("Не вдалося прочитати архів.", reply_markup=build_main_menu())
    finally:
        PENDING_PARTIAL_REQUESTS.pop(message.from_user.id, None)


def recover_legacy_video_downloads():
    """Recover empty gallery failures only when their original chat is known."""
    for entry in db.load_history_summary():
        platform = video_platform(entry["url"])
        if (entry.get("media_kind") == "video" or entry.get("status") not in ("interrupted", "failed")
                or entry.get("image_count") or platform not in ("youtube", "xvideos")):
            continue
        chat_id = entry.get("owner_chat_id") or entry.get("auto_resume_chat_id") or ""
        if not chat_id.lstrip("-").isdigit() or int(chat_id) == 0:
            continue
        folder = VIDEO_DOWNLOAD_DIR / platform / chat_id / f"retry_{entry['_id']}"
        db.promote_empty_video_download(entry["_id"], chat_id, str(folder),
                                        gallery_name=f"{VIDEO_PLATFORMS[platform]} — відео")


async def main():
    db.init_db()
    db.recover_video_downloads()
    recovered = db.recover_gallery_downloads()
    if recovered:
        logging.info("Recovered %s interrupted gallery downloads", recovered)
    recover_legacy_video_downloads()
    get_download_queue()
    asyncio.create_task(auto_resume_worker())
    download_runner = await download_links.start()
    logging.info("🚀 Бот запущено...")
    try:
        await dp.start_polling(bot, skip_updates=True)
    finally:
        if download_runner is not None:
            await download_runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
