import json
import logging
import os
import re
import time
from pathlib import Path

from shop_bot.data_manager.database import DB_FILE, get_setting

logger = logging.getLogger(__name__)

MEDIA_PATH_PATTERN = re.compile(r"^\d+/[0-9a-f]{32}\.[A-Za-z0-9]{1,8}$")
RETENTION_SETTING_KEY = "support_media_retention_days"
DEFAULT_RETENTION_DAYS = 20
MIN_RETENTION_DAYS = 1
MAX_RETENTION_DAYS = 365
IMAGE_SUFFIXES = {".jpg", ".jpeg", ".png", ".webp", ".gif"}
VIDEO_TYPES = {"video", "video_note", "animation"}
AUDIO_TYPES = {"voice", "audio"}


def get_media_root() -> Path:
    return Path(os.environ.get("SHOPBOT_SUPPORT_MEDIA_DIR", DB_FILE.parent / "support_media"))


def get_retention_days() -> int:
    try:
        value = int(str(get_setting(RETENTION_SETTING_KEY) or "").strip())
    except (TypeError, ValueError):
        return DEFAULT_RETENTION_DAYS
    if value < MIN_RETENTION_DAYS:
        return DEFAULT_RETENTION_DAYS
    return min(value, MAX_RETENTION_DAYS)


def normalize_relative_path(raw_path) -> str:
    return str(raw_path or "").strip().replace("\\", "/").lstrip("/")


def parse_media_metadata(raw_media) -> dict | None:
    if not raw_media:
        return None
    if isinstance(raw_media, dict):
        return raw_media
    try:
        data = json.loads(raw_media)
    except (TypeError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def resolve_media_file(relative_path) -> Path | None:
    relative = normalize_relative_path(relative_path)
    if not MEDIA_PATH_PATTERN.match(relative):
        return None
    root = get_media_root()
    try:
        target = (root / relative).resolve()
        target.relative_to(root.resolve())
    except (OSError, ValueError):
        return None
    try:
        return target if target.is_file() else None
    except OSError:
        return None


def _detect_attachment_kind(media_type: str, suffix: str) -> str:
    if media_type == "photo":
        return "image"
    if media_type in VIDEO_TYPES:
        return "video"
    if media_type in AUDIO_TYPES:
        return "audio"
    if media_type == "sticker":
        return "image" if suffix.lower() in IMAGE_SUFFIXES else "file"
    if suffix.lower() in IMAGE_SUFFIXES:
        return "image"
    return "file"


def build_media_attachment(raw_media) -> dict | None:
    metadata = parse_media_metadata(raw_media)
    if not metadata:
        return None
    relative = normalize_relative_path(metadata.get("path"))
    if not relative:
        return None
    media_type = str(metadata.get("type") or "").lower()
    suffix = Path(relative).suffix
    exists = resolve_media_file(relative) is not None
    return {
        "kind": _detect_attachment_kind(media_type, suffix),
        "type": media_type or "file",
        "file_name": metadata.get("file_name") or Path(relative).name,
        "size": metadata.get("file_size"),
        "url": f"/support/media/{relative}" if exists else "",
        "exists": exists,
    }


def cleanup_expired_media(days: int | None = None) -> int:
    try:
        retention_days = max(MIN_RETENTION_DAYS, int(days if days is not None else get_retention_days()))
    except (TypeError, ValueError):
        retention_days = DEFAULT_RETENTION_DAYS
    root = get_media_root()
    if not root.is_dir():
        return 0
    deadline = time.time() - retention_days * 86400
    removed = 0
    try:
        ticket_dirs = list(root.iterdir())
    except OSError:
        logger.debug("Не удалось прочитать каталог вложений поддержки", exc_info=True)
        return 0
    for ticket_dir in ticket_dirs:
        if not ticket_dir.is_dir():
            continue
        try:
            files = list(ticket_dir.iterdir())
        except OSError:
            continue
        for file_path in files:
            if not file_path.is_file():
                continue
            try:
                if file_path.stat().st_mtime < deadline:
                    file_path.unlink()
                    removed += 1
            except OSError:
                logger.debug("Не удалось удалить вложение %s", file_path, exc_info=True)
        try:
            if not any(ticket_dir.iterdir()):
                ticket_dir.rmdir()
        except OSError:
            pass
    return removed
