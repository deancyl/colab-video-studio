"""Atomic file persistence, Win32 filename safety, and FFmpeg discovery helpers."""

from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import time
import uuid
from pathlib import Path
from typing import Any, Dict, Optional

_WIN_RESERVED_NAMES = {
    "CON", "PRN", "AUX", "NUL",
    *(f"COM{i}" for i in range(1, 10)),
    *(f"LPT{i}" for i in range(1, 10)),
}


def safe_decode(raw: bytes) -> str:
    """Decode subprocess byte stream safely across Windows/UTF-8 locales."""
    if not raw:
        return ""
    for enc in ("utf-8-sig", "utf-8", "gbk", "cp936"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")


def sanitize_filename(name: str, fallback: str = "file.bin") -> str:
    """Strip unsafe path chars and guard Windows reserved device names."""
    cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", (name or "").strip()).strip(". ")
    if not cleaned:
        cleaned = fallback
    if Path(cleaned).stem.upper() in _WIN_RESERVED_NAMES:
        cleaned = f"_{cleaned}"
    return cleaned


def atomic_replace_with_retry(src: Path, dst: Path, retries: int = 8, base_delay: float = 0.04) -> None:
    """Replace dst with src atomically, retrying transient WinError 5/32 locks."""
    delay = max(0.01, float(base_delay))
    for attempt in range(max(1, int(retries))):
        try:
            os.replace(src, dst)
            return
        except PermissionError:
            if attempt >= retries - 1:
                raise
            time.sleep(delay)
            delay = min(0.5, delay * 1.5)


def atomic_write_json(path: Path, payload: Dict[str, Any]) -> None:
    """Persist JSON atomically via temp file + fsync + os.replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)
            fh.write("\n")
            fh.flush()
            with contextlib.suppress(OSError):
                os.fsync(fh.fileno())
        atomic_replace_with_retry(tmp, path)
    finally:
        with contextlib.suppress(OSError):
            if tmp.exists():
                tmp.unlink()


def safe_read_json(path: Path) -> Optional[Dict[str, Any]]:
    """Read UTF-8 (BOM-safe) JSON dict; preserve corrupted files as .corrupted backups."""
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
        return data if isinstance(data, dict) else None
    except Exception:
        backup = path.with_name(f"{path.name}.corrupted.{int(time.time())}")
        with contextlib.suppress(OSError):
            if not backup.exists():
                shutil.copy2(path, backup)
        return None


def append_bounded_log(path: Path, line: str, *, max_bytes: int = 2_000_000, keep_bytes: int = 1_000_000) -> None:
    """Append a UTF-8 log line while capping file size to prevent unbounded growth."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(line)
    with contextlib.suppress(OSError):
        if path.is_file() and path.stat().st_size > max_bytes:
            raw = path.read_bytes()
            tail = raw[-max(1, keep_bytes):]
            nl = tail.find(b"\n")
            if nl >= 0 and nl + 1 < len(tail):
                tail = tail[nl + 1:]
            tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex[:6]}.tmp")
            try:
                tmp.write_bytes(tail)
                atomic_replace_with_retry(tmp, path)
            finally:
                with contextlib.suppress(OSError):
                    if tmp.exists():
                        tmp.unlink()


def find_ffmpeg_binaries() -> Dict[str, Any]:
    """Locate ffmpeg and ffprobe across env vars, PATH, and standard Windows install dirs."""
    env_ff = (os.environ.get("FFMPEG_BIN") or "").strip()
    env_fp = (os.environ.get("FFPROBE_BIN") or "").strip()

    ff_path = str(Path(env_ff).resolve()) if env_ff and Path(env_ff).is_file() else shutil.which("ffmpeg")
    fp_path = str(Path(env_fp).resolve()) if env_fp and Path(env_fp).is_file() else shutil.which("ffprobe")

    if not ff_path or not fp_path:
        roots = [
            Path(os.environ.get("LOCALAPPDATA", "")) / "Microsoft" / "WinGet" / "Packages",
            Path(os.environ.get("LOCALAPPDATA", "")) / "Microsoft" / "WinGet" / "Links",
            Path(r"C:\Program Files"),
            Path(r"C:\ffmpeg\bin"),
            Path(r"C:\tools\ffmpeg\bin"),
        ]
        for root in roots:
            if not str(root) or not root.exists():
                continue
            if not ff_path:
                direct = root / "ffmpeg.exe"
                if direct.is_file():
                    ff_path = str(direct.resolve())
                else:
                    found = next(root.glob("**/ffmpeg.exe"), None)
                    if found and found.is_file():
                        ff_path = str(found.resolve())
            if not fp_path:
                direct_p = root / "ffprobe.exe"
                if direct_p.is_file():
                    fp_path = str(direct_p.resolve())
                else:
                    found_p = next(root.glob("**/ffprobe.exe"), None)
                    if found_p and found_p.is_file():
                        fp_path = str(found_p.resolve())
            if ff_path and fp_path:
                break

    ok = bool(ff_path and Path(ff_path).is_file() and fp_path and Path(fp_path).is_file())
    return {
        "ok": ok,
        "ffmpeg": ff_path or "",
        "ffprobe": fp_path or "",
    }
