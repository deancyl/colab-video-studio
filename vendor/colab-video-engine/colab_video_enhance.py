"""Composable Colab GPU video enhancement engine (Denoise / Super-Resolution / RIFE VFI).

Supports any 1, 2, or all 3 of {denoise, sr, vfi} in canonical order: denoise -> sr -> vfi.
Zero basicsr dependency: loads RealESRGAN / SCUNet via `spandrel` and Practical-RIFE v4.25
directly with multi-source weight mirrors and streaming FFmpeg rawvideo pipes (no disk frame bloat).

Environment variables:
    VIDEO_MODE            'setup' | 'run' (default) | 'start' | 'worker' | 'status' | 'stop'
    VIDEO_TASKS           Comma-separated subset of {denoise, sr, vfi} or 'all' (default: 'denoise,sr,vfi')
    VIDEO_SCENE           'general' | 'anime' | 'real' | 'lowlight_old' | 'screen' (default: 'general')
    VIDEO_QUALITY         'fast' | 'balanced' (default) | 'hq'
    VIDEO_SCALE           Target SR scale factor: 2 (default) or 4
    VIDEO_SR_MODEL        Optional explicit SR model key override
    VIDEO_DENOISE_BACKEND 'auto' (default) | 'scunet' | 'ffmpeg'
    VIDEO_VFI_MULT        Integer frame multiplier when VIDEO_TARGET_FPS is unset (default: 2)
    VIDEO_TARGET_FPS      Optional explicit target FPS (e.g. 60)
    VIDEO_SCENE_THRESH    Scene-cut L1 threshold in [0, 1] (default: 0.22)
    VIDEO_INPUT           Input video path (required for run/start)
    VIDEO_OUTPUT          Final output MP4 path (default: <out_dir>/enhanced.mp4)
    VIDEO_OUT_DIR         Directory for outputs, status.json, and worker.log (default: /content/video_out)
    VIDEO_MODELS_DIR      Model weights cache dir (default: /content/video_models)
    VIDEO_MANAGED_IN_DIR  Managed input root safe for auto-cleanup (default: /content/video_in)
    VIDEO_KEEP_AUDIO      '1' (default) preserves original audio in output; '0' outputs video-only
    VIDEO_CLEANUP_INPUT   '1' (default) deletes managed input after success; '0' keeps input
    VIDEO_CODEC           'h264' (default) or 'hevc'
    VIDEO_CRF             Quality target for NVENC CQ / x264 CRF (default: 18)
    VIDEO_TILE_SIZE       Optional explicit tile size (0 = VRAM auto-tune)
    VIDEO_TILE_PAD        Tile overlap padding in pixels (default: 32)
    VIDEO_SCRIPT_PATH     Path to this script on Colab disk (default: /content/video_bin/colab_video_enhance.py)
    VIDEO_JOB_CONFIG      Internal path to JSON config for detached worker mode
    VIDEO_MAX_RUNTIME_SEC Optional watchdog max runtime seconds; invokes runtime.unassign() if hung
"""

from __future__ import annotations

import contextlib
import importlib
import importlib.util
import json
import logging
import math
import os
import queue
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import urllib.request
import uuid
import warnings
import zipfile
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

SUPPORTED_VIDEO_EXTS = {".mp4", ".mkv", ".mov", ".webm", ".avi", ".m4v", ".ts"}
_WIN_RESERVED_NAMES = {
    "CON", "PRN", "AUX", "NUL",
    *(f"COM{i}" for i in range(1, 10)),
    *(f"LPT{i}" for i in range(1, 10)),
}
_NOISY_LOG_PATTERNS = (
    "HTTP Request:",
    "Unauthenticated requests to the HF Hub",
    "huggingface_hub.utils._http",
    "UserWarning: Error while fetching `HF_TOKEN`",
)

CANONICAL_TASKS: Tuple[str, ...] = ("denoise", "sr", "vfi")
TASK_ALIASES: Dict[str, str] = {
    "denoise": "denoise",
    "dn": "denoise",
    "de-noise": "denoise",
    "noise": "denoise",
    "sr": "sr",
    "upscale": "sr",
    "superres": "sr",
    "super-res": "sr",
    "super_resolution": "sr",
    "vfi": "vfi",
    "interp": "vfi",
    "interpolate": "vfi",
    "interpolation": "vfi",
    "fps": "vfi",
}
VALID_SCENES = ("anime", "real", "lowlight_old", "screen", "general")

SR_MODEL_URLS: Dict[str, Tuple[str, int]] = {
    "RealESRGAN_x2plus": (
        "https://github.com/xinntao/Real-ESRGAN/releases/download/v0.2.1/RealESRGAN_x2plus.pth",
        2,
    ),
    "RealESRGAN_x4plus": (
        "https://github.com/xinntao/Real-ESRGAN/releases/download/v0.1.0/RealESRGAN_x4plus.pth",
        4,
    ),
    "RealESRGAN_x4plus_anime_6B": (
        "https://github.com/xinntao/Real-ESRGAN/releases/download/v0.2.2.4/RealESRGAN_x4plus_anime_6B.pth",
        4,
    ),
    "realesr-general-x4v3": (
        "https://github.com/xinntao/Real-ESRGAN/releases/download/v0.2.5.0/realesr-general-x4v3.pth",
        4,
    ),
}
SCUNET_URL = "https://github.com/cszn/KAIR/releases/download/v1.0/scunet_color_real_psnr.pth"

RIFE_ARCH_URLS: Dict[str, str] = {
    "train_log/IFNet_HDv3.py": "https://raw.githubusercontent.com/hzwer/Practical-RIFE/main/train_log/IFNet_HDv3.py",
    "train_log/RIFE_HDv3.py": "https://raw.githubusercontent.com/hzwer/Practical-RIFE/main/train_log/RIFE_HDv3.py",
    "model/warplayer.py": "https://raw.githubusercontent.com/hzwer/Practical-RIFE/main/model/warplayer.py",
    "model/loss.py": "https://raw.githubusercontent.com/hzwer/Practical-RIFE/main/model/loss.py",
}

_CONSUMED_ENV_KEYS = (
    "VIDEO_MODE",
    "VIDEO_TASKS",
    "VIDEO_SCENE",
    "VIDEO_QUALITY",
    "VIDEO_SCALE",
    "VIDEO_SR_MODEL",
    "VIDEO_DENOISE_BACKEND",
    "VIDEO_VFI_MULT",
    "VIDEO_TARGET_FPS",
    "VIDEO_SCENE_THRESH",
    "VIDEO_INPUT",
    "VIDEO_OUTPUT",
    "VIDEO_OUT_DIR",
    "VIDEO_MODELS_DIR",
    "VIDEO_MANAGED_IN_DIR",
    "VIDEO_KEEP_AUDIO",
    "VIDEO_CLEANUP_INPUT",
    "VIDEO_CODEC",
    "VIDEO_CRF",
    "VIDEO_TILE_SIZE",
    "VIDEO_TILE_PAD",
    "VIDEO_SCRIPT_PATH",
    "VIDEO_JOB_CONFIG",
    "VIDEO_MAX_RUNTIME_SEC",
)


def _start_watchdog_timer(raw_sec: Optional[str]) -> Optional[threading.Timer]:
    """Arm an optional self-destruct Colab runtime timer to prevent hung Pro billing."""
    text = (raw_sec or "").strip()
    if not text:
        return None
    try:
        max_sec = float(text)
    except ValueError:
        return None
    if max_sec <= 0:
        return None

    def _on_timeout() -> None:
        print(f"[watchdog] VIDEO_MAX_RUNTIME_SEC={max_sec}s exceeded; invoking Colab runtime.unassign()", flush=True)
        with contextlib.suppress(Exception):
            from google.colab import runtime  # type: ignore[import-not-found]

            runtime.unassign()

    timer = threading.Timer(max_sec, _on_timeout)
    timer.daemon = True
    timer.start()
    return timer


def _configure_quiet_logging() -> None:
    """Silence verbose HTTP/HF Hub log chatter and SyntaxWarnings."""
    warnings.filterwarnings("ignore", category=SyntaxWarning)
    os.environ.setdefault("HF_HUB_DISABLE_IMPLICIT_TOKEN", "1")
    os.environ.setdefault("HF_HUB_DISABLE_PROGRESS_BARS", "1")
    for logger_name in ("httpx", "httpcore", "urllib3", "huggingface_hub", "huggingface_hub.utils._http"):
        lg = logging.getLogger(logger_name)
        lg.setLevel(logging.ERROR)


def _sanitize_zip_member(raw_name: str) -> Path:
    """Validate zip member path against Zip-Slip traversal and Windows reserved device names."""
    norm = raw_name.replace("\\", "/")
    if norm.startswith("/") or re.match(r"^[A-Za-z]:", norm):
        raise ValueError(f"Unsafe absolute path in zip archive: {raw_name!r}")
    parts: List[str] = []
    for seg in norm.split("/"):
        if not seg or seg == ".":
            continue
        if seg == "..":
            raise ValueError(f"Unsafe path traversal in zip archive: {raw_name!r}")
        cleaned = re.sub(r'[<>:"|?*\x00-\x1f]', "_", seg).strip()
        if not cleaned or cleaned in {".", ".."}:
            raise ValueError(f"Unsafe path segment in zip archive: {raw_name!r}")
        stem_upper = Path(cleaned).stem.upper()
        if stem_upper in _WIN_RESERVED_NAMES:
            cleaned = f"_{cleaned}"
        parts.append(cleaned)
    if not parts:
        raise ValueError(f"Empty zip member path: {raw_name!r}")
    return Path(*parts)


def extract_zip_safely(zip_path: Path, dest_dir: Path) -> List[Path]:
    """Extract video files from zip_path into dest_dir with Zip-Slip & reserved-name protection."""
    dest_root = dest_dir.resolve()
    dest_root.mkdir(parents=True, exist_ok=True)
    extracted: List[Path] = []
    with zipfile.ZipFile(zip_path, "r") as zf:
        for info in zf.infolist():
            if info.is_dir():
                continue
            rel_path = _sanitize_zip_member(info.filename)
            target = (dest_root / rel_path).resolve()
            if not target.is_relative_to(dest_root):
                raise ValueError(f"Zip-Slip target escape blocked: {info.filename!r}")
            if target.suffix.lower() not in SUPPORTED_VIDEO_EXTS:
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            with zf.open(info, "r") as src_fh, open(target, "wb") as dst_fh:
                shutil.copyfileobj(src_fh, dst_fh, length=1024 * 1024)
            extracted.append(target)
    extracted.sort(key=lambda p: p.name.lower())
    return extracted


def resolve_video_inputs(input_spec: str, extract_root: Optional[Path] = None) -> Tuple[List[Path], Optional[Path]]:
    """Resolve single file, comma/newline list, directory, or .zip archive into ordered video paths."""
    spec = (input_spec or "").strip()
    if not spec:
        raise ValueError("VIDEO_INPUT cannot be empty.")

    cand = Path(spec)
    if cand.is_file() and cand.suffix.lower() == ".zip":
        tmp_dir = (extract_root or cand.parent) / f".zip_extract_{uuid.uuid4().hex[:8]}"
        files = extract_zip_safely(cand, tmp_dir)
        if not files:
            with contextlib.suppress(OSError):
                shutil.rmtree(tmp_dir)
            raise FileNotFoundError(f"No supported video files found inside zip archive: {cand}")
        return files, tmp_dir

    if cand.is_dir():
        files = sorted(
            (p.resolve() for p in cand.iterdir() if p.is_file() and p.suffix.lower() in SUPPORTED_VIDEO_EXTS),
            key=lambda p: p.name.lower(),
        )
        if not files:
            raise FileNotFoundError(f"No supported video files found in directory: {cand}")
        return files, None

    if not cand.exists() and ("," in spec or "\n" in spec):
        items = [Path(part.strip()).resolve() for part in spec.replace("\n", ",").split(",") if part.strip()]
        if items:
            return items, None

    return [cand.resolve()], None


def _resolve_script_path(script_spec: str, wait_sec: float = 5.0) -> Path:
    """Resolve worker script path, polling briefly to absorb concurrent upload-vs-start races."""
    target = Path(script_spec)
    deadline = time.monotonic() + max(0.0, float(wait_sec))
    while True:
        if target.is_file() and target.stat().st_size > 0:
            return target
        if time.monotonic() >= deadline:
            raise FileNotFoundError(
                f"Colab worker script not found at {target} after waiting {wait_sec:.1f}s. "
                "Upload colab_video_enhance.py there first."
            )
        time.sleep(0.2)


def _safe_decode(raw: bytes) -> str:
    if not raw:
        return ""
    for enc in ("utf-8", "gbk", "cp936"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")


def _env_flag(name: str, default: bool = True) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() not in {"0", "false", "no", "off"}


def _atomic_write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.{uuid.uuid4().hex[:8]}.tmp")
    data = (json.dumps(payload, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    try:
        with open(tmp_path, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
    finally:
        with contextlib.suppress(OSError):
            if tmp_path.exists():
                tmp_path.unlink()


def parse_tasks(tasks_spec: str) -> List[str]:
    """Parse and canonicalize a comma/plus/space-separated subset of {denoise, sr, vfi}."""
    raw = (tasks_spec or "").strip().lower()
    if not raw:
        raise ValueError("VIDEO_TASKS cannot be empty. Choose from: denoise, sr, vfi, or all.")

    normalized = raw.replace("+", ",").replace(";", ",").replace("|", ",")
    tokens = [tok.strip() for part in normalized.split(",") for tok in part.split() if tok.strip()]
    if not tokens:
        raise ValueError("VIDEO_TASKS cannot be empty.")

    selected: set[str] = set()
    for tok in tokens:
        if tok == "all":
            selected.update(CANONICAL_TASKS)
            continue
        mapped = TASK_ALIASES.get(tok)
        if not mapped:
            raise ValueError(f"Unsupported task {tok!r}. Expected subset of denoise, sr, vfi, all.")
        selected.add(mapped)

    return [t for t in CANONICAL_TASKS if t in selected]


def resolve_model_choices(
    *,
    tasks: Sequence[str],
    scene: str = "general",
    quality: str = "balanced",
    scale: int = 2,
    sr_model_override: str = "",
    denoise_backend: str = "auto",
) -> Dict[str, Any]:
    """Select concrete denoise/SR/VFI backends from composable tasks and scene."""
    eff_scene = scene if scene in VALID_SCENES else "general"
    qual = (quality or "balanced").strip().lower()
    if qual not in {"fast", "balanced", "hq"}:
        qual = "balanced"

    denoise_choice: Optional[str] = None
    if "denoise" in tasks:
        db = (denoise_backend or "auto").strip().lower()
        if db == "ffmpeg":
            denoise_choice = "ffmpeg_hqdn3d"
        elif db == "scunet":
            denoise_choice = "scunet_color_real_psnr"
        elif eff_scene == "screen" or qual == "fast":
            denoise_choice = "ffmpeg_hqdn3d"
        else:
            denoise_choice = "scunet_color_real_psnr"

    sr_choice: Optional[str] = None
    if "sr" in tasks:
        override = (sr_model_override or "").strip()
        if override:
            if override not in SR_MODEL_URLS:
                raise ValueError(f"Unsupported VIDEO_SR_MODEL={override!r}. Valid: {sorted(SR_MODEL_URLS)}")
            sr_choice = override
        elif qual == "fast":
            sr_choice = "realesr-general-x4v3"
        elif eff_scene == "anime":
            sr_choice = "RealESRGAN_x4plus_anime_6B"
        elif int(scale) <= 2 and qual != "hq":
            sr_choice = "RealESRGAN_x2plus"
        else:
            sr_choice = "RealESRGAN_x4plus"

    vfi_choice: Optional[str] = "rife_v4_25" if "vfi" in tasks else None
    return {
        "effective_scene": eff_scene,
        "quality": qual,
        "denoise_model": denoise_choice,
        "sr_model": sr_choice,
        "vfi_model": vfi_choice,
    }


def ensure_dependencies() -> None:
    """Install spandrel, huggingface_hub, and einops if missing without upgrading Colab's torch."""
    missing: List[str] = []
    for mod_name, pkg_name in (
        ("spandrel", "spandrel"),
        ("huggingface_hub", "huggingface_hub"),
        ("einops", "einops"),
    ):
        try:
            importlib.import_module(mod_name)
        except ImportError:
            missing.append(pkg_name)

    if missing:
        print(f"[setup] Installing missing packages (preserving preinstalled torch): {missing}", flush=True)
        subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", *missing], timeout=300)


def select_tile_size(
    vram_gb: float,
    *,
    model_kind: str = "sr",
    explicit_tile: int = 0,
) -> int:
    """Choose safe GPU tile size from available VRAM (or honor explicit override)."""
    if explicit_tile and explicit_tile > 0:
        return int(explicit_tile)
    if model_kind == "denoise":
        if vram_gb >= 36.0:
            return 768
        if vram_gb >= 20.0:
            return 512
        if vram_gb >= 12.0:
            return 384
        return 256
    if vram_gb >= 36.0:
        return 1024
    if vram_gb >= 20.0:
        return 640
    if vram_gb >= 12.0:
        return 512
    return 256


def compute_vfi_schedule(
    src_frame_count: int,
    src_fps: float,
    *,
    vfi_mult: int = 2,
    target_fps: Optional[float] = None,
) -> Tuple[float, List[Tuple[int, int, float]]]:
    """Compute output FPS and exact (idx0, idx1, timestep_t) pairs for VFI timeline mapping."""
    if src_frame_count <= 0:
        return src_fps, []
    if src_frame_count == 1:
        out_fps = float(target_fps) if target_fps and target_fps > 0 else src_fps * max(1, int(vfi_mult))
        return out_fps, [(0, 0, 0.0)]

    if target_fps and target_fps > 0:
        out_fps = float(target_fps)
        out_count = max(2, int(round(src_frame_count * out_fps / max(src_fps, 1e-6))))
        schedule: List[Tuple[int, int, float]] = []
        for k in range(out_count):
            pos = k * src_fps / out_fps
            idx0 = min(src_frame_count - 1, max(0, int(math.floor(pos))))
            idx1 = min(src_frame_count - 1, idx0 + 1)
            t = max(0.0, min(1.0, pos - idx0))
            if idx0 == idx1:
                t = 0.0
            schedule.append((idx0, idx1, round(t, 6)))
        return out_fps, schedule

    mult = max(1, int(vfi_mult))
    out_fps = src_fps * mult
    if mult == 1:
        return out_fps, [(i, i, 0.0) for i in range(src_frame_count)]

    schedule = []
    for i in range(src_frame_count - 1):
        schedule.append((i, i, 0.0))
        for m in range(1, mult):
            schedule.append((i, i + 1, round(m / mult, 6)))
    schedule.append((src_frame_count - 1, src_frame_count - 1, 0.0))
    return out_fps, schedule


def _download_file(url: str, dest: Path) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.is_file() and dest.stat().st_size > 1024:
        return dest
    tmp = dest.with_name(f".{dest.name}.{uuid.uuid4().hex[:8]}.part")
    print(f"[download] {url} -> {dest}", flush=True)
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "colab-video/1.0"})
        with urllib.request.urlopen(req, timeout=120) as resp, open(tmp, "wb") as out:
            shutil.copyfileobj(resp, out, length=1024 * 1024)
        os.replace(tmp, dest)
    finally:
        with contextlib.suppress(OSError):
            if tmp.exists():
                tmp.unlink()
    return dest


def ensure_spandrel_weight(model_key: str, models_dir: Path) -> Path:
    """Download RealESRGAN or SCUNet weights into models_dir if missing."""
    if model_key == "scunet_color_real_psnr":
        return _download_file(SCUNET_URL, models_dir / "scunet_color_real_psnr.pth")
    if model_key in SR_MODEL_URLS:
        url, _ = SR_MODEL_URLS[model_key]
        return _download_file(url, models_dir / f"{model_key}.pth")
    raise ValueError(f"Unknown spandrel model key: {model_key!r}")


def ensure_rife_weights(models_dir: Path) -> Path:
    """Download Practical-RIFE v4.25 weights + architecture files with offline-first & multi-source fallback."""
    rife_dir = models_dir / "rife_v4_25"
    train_log = rife_dir / "train_log"
    flownet_path = train_log / "flownet.pkl"
    all_arch_present = all((rife_dir / rel).is_file() for rel in RIFE_ARCH_URLS)
    if flownet_path.is_file() and all_arch_present:
        return rife_dir

    rife_dir.mkdir(parents=True, exist_ok=True)
    _configure_quiet_logging()

    def _extract_rife_zip(zpath: Path) -> None:
        with zipfile.ZipFile(zpath, "r") as zf:
            zf.extractall(rife_dir)
        if not flownet_path.is_file():
            found_pkl = next(rife_dir.rglob("flownet.pkl"), None)
            if found_pkl is not None:
                found_root = found_pkl.parent
                train_log.mkdir(parents=True, exist_ok=True)
                for py_or_pkl in found_root.iterdir():
                    if py_or_pkl.is_file():
                        shutil.copy2(py_or_pkl, train_log / py_or_pkl.name)

    primary_err: Optional[Exception] = None
    cached_zip = rife_dir / "_hf_cache" / "RIFE_v4.25.zip"
    if not flownet_path.is_file() and cached_zip.is_file() and cached_zip.stat().st_size > 1024:
        with contextlib.suppress(Exception):
            _extract_rife_zip(cached_zip)

    if not flownet_path.is_file():
        try:
            from huggingface_hub import hf_hub_download

            try:
                zip_path = hf_hub_download(
                    repo_id="anon0077/RIFE-Models",
                    filename="RIFE_v4.25.zip",
                    local_dir=str(rife_dir / "_hf_cache"),
                    local_files_only=True,
                )
            except Exception:
                zip_path = hf_hub_download(
                    repo_id="anon0077/RIFE-Models",
                    filename="RIFE_v4.25.zip",
                    local_dir=str(rife_dir / "_hf_cache"),
                )
            _extract_rife_zip(Path(zip_path))
        except Exception as exc:
            primary_err = exc

    if not flownet_path.is_file():
        try:
            from huggingface_hub import hf_hub_download

            dl_pkl = hf_hub_download(
                repo_id="daydreamlive/RIFE",
                filename="train_log/flownet.pkl",
                local_dir=str(rife_dir),
            )
            if not flownet_path.is_file() and Path(dl_pkl).is_file():
                train_log.mkdir(parents=True, exist_ok=True)
                shutil.copy2(dl_pkl, flownet_path)
        except Exception as exc2:
            raise RuntimeError(
                f"Failed to download RIFE v4.25 weights from both anon0077/RIFE-Models ({primary_err}) "
                f"and daydreamlive/RIFE ({exc2})."
            ) from exc2

    # Ensure required RIFE v4 architecture python modules exist
    for rel_path, raw_url in RIFE_ARCH_URLS.items():
        dst = rife_dir / rel_path
        if not dst.is_file():
            _download_file(raw_url, dst)

    # Patch relative `from model.warplayer import warp` or `from train_log.IFNet_HDv3` imports if needed
    init_tl = train_log / "__init__.py"
    if not init_tl.exists():
        init_tl.write_text("", encoding="utf-8")
    init_mdl = rife_dir / "model" / "__init__.py"
    if (rife_dir / "model").is_dir() and not init_mdl.exists():
        init_mdl.write_text("", encoding="utf-8")

    return rife_dir


def _get_model_cache() -> Dict[str, Any]:
    main_mod = sys.modules.get("__main__")
    if main_mod is None:
        return {}
    cache = getattr(main_mod, "_COLAB_VIDEO_MODEL_CACHE", None)
    if not isinstance(cache, dict):
        cache = {}
        setattr(main_mod, "_COLAB_VIDEO_MODEL_CACHE", cache)
    return cache


def load_spandrel_model(model_key: str, models_dir: Path, device: str, torch_mod: Any) -> Tuple[Any, int, float, bool]:
    """Load or reuse a cached Spandrel ImageModelDescriptor model."""
    cache = _get_model_cache()
    cache_key = f"spandrel:{model_key}:{device}"
    cached = cache.get(cache_key)
    if cached is not None:
        return cached["model"], int(cached["scale"]), 0.0, True

    from spandrel import ModelLoader

    weight_path = ensure_spandrel_weight(model_key, models_dir)
    t0 = time.perf_counter()
    descriptor = ModelLoader().load_from_file(str(weight_path))
    model = descriptor.model
    model.eval()
    model.to(device)
    use_half = device.startswith("cuda") and getattr(descriptor, "supports_half", True)
    if use_half:
        with contextlib.suppress(Exception):
            model.half()
    load_sec = time.perf_counter() - t0
    scale = int(getattr(descriptor, "scale", 1) or 1)
    if model_key in SR_MODEL_URLS and scale == 1:
        scale = SR_MODEL_URLS[model_key][1]

    wrapped = {"descriptor": descriptor, "model": model, "scale": scale, "half": use_half}
    cache[cache_key] = wrapped
    return model, scale, load_sec, False


def load_rife_model(models_dir: Path, device: str, torch_mod: Any) -> Tuple[Any, float, bool]:
    """Load or reuse cached Practical-RIFE v4.25 Model instance."""
    cache = _get_model_cache()
    cache_key = f"rife:v4.25:{device}"
    cached = cache.get(cache_key)
    if cached is not None:
        return cached["model"], 0.0, True

    rife_dir = ensure_rife_weights(models_dir)
    t0 = time.perf_counter()
    rife_str = str(rife_dir.resolve())
    if rife_str not in sys.path:
        sys.path.insert(0, rife_str)

    # Set torch device expectations cleanly before importing RIFE_HDv3
    mod_spec = importlib.util.spec_from_file_location(
        "rife_hdv3_dynamic",
        str((rife_dir / "train_log" / "RIFE_HDv3.py").resolve()),
    )
    if mod_spec is None or mod_spec.loader is None:
        raise ImportError(f"Unable to load RIFE_HDv3.py from {rife_dir}")
    rife_mod = importlib.util.module_from_spec(mod_spec)
    mod_spec.loader.exec_module(rife_mod)

    model = rife_mod.Model()
    model.load_model(str((rife_dir / "train_log").resolve()), -1)
    model.eval()
    if hasattr(model, "device"):
        with contextlib.suppress(Exception):
            model.device()
    load_sec = time.perf_counter() - t0
    cache[cache_key] = {"model": model}
    return model, load_sec, False


def _pad_to_multiple(tensor: Any, multiple_of: int, torch_mod: Any) -> Tuple[Any, int, int]:
    """Reflection-pad NCHW tensor on bottom/right so H and W are divisible by multiple_of."""
    _, _, h, w = tensor.shape
    if multiple_of <= 1:
        return tensor, 0, 0
    pad_h = (multiple_of - (h % multiple_of)) % multiple_of
    pad_w = (multiple_of - (w % multiple_of)) % multiple_of
    if pad_h == 0 and pad_w == 0:
        return tensor, 0, 0
    mode = "reflect" if (h > pad_h and w > pad_w) else "replicate"
    padded = torch_mod.nn.functional.pad(tensor, (0, pad_w, 0, pad_h), mode=mode)
    return padded, pad_h, pad_w


def run_tiled_model(
    model: Any,
    img_tensor: Any,
    *,
    scale: int,
    tile_size: int,
    tile_pad: int = 32,
    multiple_of: int = 1,
    torch_mod: Any,
) -> Any:
    """Run SR or Denoise model on NCHW [0,1] tensor with tile splitting + overlap crop + multiple_of alignment."""
    b, c, h, w = img_tensor.shape
    # Match model parameter dtype (fp16/fp32) when possible
    target_dtype = None
    with contextlib.suppress(Exception):
        target_dtype = next(model.parameters()).dtype
    if target_dtype is not None and img_tensor.dtype != target_dtype:
        work_in = img_tensor.to(dtype=target_dtype)
    else:
        work_in = img_tensor

    if tile_size <= 0 or (w <= tile_size and h <= tile_size):
        padded, pad_h, pad_w = _pad_to_multiple(work_in, multiple_of, torch_mod)
        with torch_mod.inference_mode():
            out = model(padded)
        out_h = h * scale
        out_w = w * scale
        return out[:, :, :out_h, :out_w]

    out_h = h * scale
    out_w = w * scale
    out_tensor = work_in.new_zeros((b, c, out_h, out_w))

    tiles_x = math.ceil(w / tile_size)
    tiles_y = math.ceil(h / tile_size)

    for y in range(tiles_y):
        for x in range(tiles_x):
            ofs_x = x * tile_size
            ofs_y = y * tile_size
            in_start_x = ofs_x
            in_end_x = min(ofs_x + tile_size, w)
            in_start_y = ofs_y
            in_end_y = min(ofs_y + tile_size, h)

            in_start_x_pad = max(in_start_x - tile_pad, 0)
            in_end_x_pad = min(in_end_x + tile_pad, w)
            in_start_y_pad = max(in_start_y - tile_pad, 0)
            in_end_y_pad = min(in_end_y + tile_pad, h)

            tile_in = work_in[:, :, in_start_y_pad:in_end_y_pad, in_start_x_pad:in_end_x_pad]
            th, tw = tile_in.shape[2], tile_in.shape[3]
            padded_tile, _, _ = _pad_to_multiple(tile_in, multiple_of, torch_mod)

            with torch_mod.inference_mode():
                tile_out = model(padded_tile)
            tile_out = tile_out[:, :, : th * scale, : tw * scale]

            out_start_x = in_start_x * scale
            out_end_x = in_end_x * scale
            out_start_y = in_start_y * scale
            out_end_y = in_end_y * scale

            crop_start_x = (in_start_x - in_start_x_pad) * scale
            crop_end_x = crop_start_x + (out_end_x - out_start_x)
            crop_start_y = (in_start_y - in_start_y_pad) * scale
            crop_end_y = crop_start_y + (out_end_y - out_start_y)

            out_tensor[:, :, out_start_y:out_end_y, out_start_x:out_end_x] = tile_out[
                :, :, crop_start_y:crop_end_y, crop_start_x:crop_end_x
            ]

    return out_tensor


def resize_to_even_target(
    tensor: Any,
    *,
    target_w: int,
    target_h: int,
    torch_mod: Any,
) -> Any:
    """Resize NCHW tensor on GPU to even dimensions matching exact requested target scale."""
    even_w = max(2, target_w - (target_w % 2))
    even_h = max(2, target_h - (target_h % 2))
    if tensor.shape[3] == even_w and tensor.shape[2] == even_h:
        return tensor
    return torch_mod.nn.functional.interpolate(
        tensor.float(),
        size=(even_h, even_w),
        mode="bicubic",
        align_corners=False,
        antialias=True,
    ).clamp(0.0, 1.0)


def is_scene_cut(
    frame0: Any,
    frame1: Any,
    *,
    threshold: float,
    torch_mod: Any,
) -> bool:
    """Detect abrupt shot cuts using 64x64 downsampled mean L1 pixel difference."""
    small0 = torch_mod.nn.functional.interpolate(frame0.float(), size=(64, 64), mode="area")
    small1 = torch_mod.nn.functional.interpolate(frame1.float(), size=(64, 64), mode="area")
    diff = float((small0 - small1).abs().mean().item())
    return diff > threshold


def rife_interpolate_pair(
    rife_model: Any,
    frame0: Any,
    frame1: Any,
    *,
    timestep: float,
    rife_scale: float,
    scene_thresh: float,
    torch_mod: Any,
) -> Any:
    """Interpolate one intermediate frame at timestep in [0, 1] with cut protection & padding."""
    if timestep <= 1e-4:
        return frame0
    if timestep >= 1.0 - 1e-4:
        return frame1
    if is_scene_cut(frame0, frame1, threshold=scene_thresh, torch_mod=torch_mod):
        return frame0 if timestep < 0.5 else frame1

    _, _, h, w = frame0.shape
    pad_align = max(32, int(round(32.0 / max(0.25, rife_scale))))
    p0, _, _ = _pad_to_multiple(frame0.float(), pad_align, torch_mod)
    p1, _, _ = _pad_to_multiple(frame1.float(), pad_align, torch_mod)

    use_fp16_amp = (
        bool(getattr(getattr(p0, "device", None), "type", "") == "cuda")
        and hasattr(torch_mod, "amp")
        and hasattr(torch_mod.amp, "autocast")
        and hasattr(torch_mod, "float16")
    )

    def _call_rife(a: Any, b: Any) -> Any:
        try:
            return rife_model.inference(a, b, timestep=timestep, scale=rife_scale)
        except TypeError:
            return rife_model.inference(a, b, scale=rife_scale)

    with torch_mod.inference_mode():
        if use_fp16_amp:
            try:
                with torch_mod.amp.autocast("cuda", dtype=torch_mod.float16):
                    mid = _call_rife(p0, p1)
                mid = mid.float()
            except Exception:
                mid = _call_rife(p0, p1)
        else:
            mid = _call_rife(p0, p1)
    return mid[:, :, :h, :w].clamp(0.0, 1.0)


def probe_video_local(video_path: Path) -> Dict[str, Any]:
    ffprobe = shutil.which("ffprobe")
    if not ffprobe:
        raise FileNotFoundError("ffprobe not found in Colab runtime.")
    cmd = [
        ffprobe,
        "-v",
        "error",
        "-print_format",
        "json",
        "-show_format",
        "-show_streams",
        str(video_path),
    ]
    proc = subprocess.run(cmd, capture_output=True, timeout=60)
    if proc.returncode != 0:
        raise RuntimeError(f"ffprobe failed: {_safe_decode(proc.stderr)}")
    info = json.loads(_safe_decode(proc.stdout) or "{}")
    streams = info.get("streams") or []
    fmt = info.get("format") or {}
    vs = next((s for s in streams if s.get("codec_type") == "video"), None)
    if not vs:
        raise ValueError(f"No video stream found in {video_path}")
    aus = next((s for s in streams if s.get("codec_type") == "audio"), None)

    rate_str = str(vs.get("avg_frame_rate") or vs.get("r_frame_rate") or "30/1")
    if "/" in rate_str:
        n, d = rate_str.split("/", 1)
        fps = float(n) / float(d) if float(d) > 0 else 30.0
    else:
        fps = float(rate_str)
    if fps <= 0:
        fps = 30.0

    dur = float(vs.get("duration") or fmt.get("duration") or 0.0)
    nb_frames = vs.get("nb_frames")
    frame_count = int(nb_frames) if nb_frames else max(1, int(round(dur * fps)))

    return {
        "width": int(vs.get("width") or 0),
        "height": int(vs.get("height") or 0),
        "fps": fps,
        "duration_sec": dur,
        "frame_count": frame_count,
        "has_audio": aus is not None,
    }


def select_video_encoder(ffmpeg_bin: str, codec: str, crf: int) -> Tuple[str, List[str]]:
    """Probe NVENC hardware encoder availability; fallback cleanly to libx264/libx265."""
    codec_norm = (codec or "h264").strip().lower()
    want_hevc = codec_norm in {"hevc", "h265", "x265"}
    nvenc_name = "hevc_nvenc" if want_hevc else "h264_nvenc"
    sw_name = "libx265" if want_hevc else "libx264"

    probe_cmd = [
        ffmpeg_bin,
        "-y",
        "-v",
        "error",
        "-f",
        "lavfi",
        "-i",
        "color=c=black:s=256x256:d=0.1",
        "-c:v",
        nvenc_name,
        "-f",
        "null",
        "-",
    ]
    proc = subprocess.run(probe_cmd, capture_output=True, timeout=30)
    if proc.returncode == 0:
        return nvenc_name, ["-c:v", nvenc_name, "-preset", "p5", "-cq", str(crf), "-pix_fmt", "yuv420p"]
    return sw_name, ["-c:v", sw_name, "-preset", "veryfast", "-crf", str(crf), "-pix_fmt", "yuv420p"]


class _AsyncPipeWriter:
    """Bounded background queue writer so GPU inference overlaps with FFmpeg encoding."""

    def __init__(self, stream: Any, maxsize: int = 4) -> None:
        self._stream = stream
        self._q: "queue.Queue[Optional[bytes]]" = queue.Queue(maxsize=max(1, int(maxsize)))
        self._exc: Optional[BaseException] = None
        self._closed = False
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def _loop(self) -> None:
        try:
            while True:
                item = self._q.get()
                if item is None:
                    break
                self._stream.write(item)
        except BaseException as exc:
            self._exc = exc

    def write(self, data: bytes) -> None:
        if self._exc is not None:
            raise self._exc
        self._q.put(data)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._q.put(None)
        self._thread.join(timeout=60)
        with contextlib.suppress(Exception):
            if self._stream and not self._stream.closed:
                self._stream.close()
        if self._exc is not None:
            raise self._exc


def _cleanup_managed_input(input_path: Path, managed_in_dir: Path) -> None:
    with contextlib.suppress(OSError, ValueError):
        src = input_path.resolve()
        root = managed_in_dir.resolve()
        if src != root and src.is_relative_to(root) and src.is_file():
            src.unlink()


def _run_enhancement_pipeline(
    cfg: Dict[str, Any],
    status_cb: Optional[Callable[[Dict[str, Any]], None]] = None,
) -> Dict[str, Any]:
    import numpy as np
    import torch

    t_start = time.perf_counter()
    input_path = Path(cfg["input_path"]).resolve()
    if not input_path.is_file():
        raise FileNotFoundError(f"Input video not found: {input_path}")

    out_dir = Path(cfg["out_dir"]).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    output_path = Path(cfg["output_path"]).resolve()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    models_dir = Path(cfg["models_dir"]).resolve()
    models_dir.mkdir(parents=True, exist_ok=True)
    managed_in_dir = Path(cfg["managed_in_dir"]).resolve()

    ffmpeg_bin = shutil.which("ffmpeg")
    if not ffmpeg_bin:
        raise FileNotFoundError("ffmpeg not found in Colab runtime.")

    tasks: List[str] = cfg["tasks"]
    models_sel = cfg["models"]
    req_scale = int(cfg["scale"])
    vfi_mult = int(cfg["vfi_mult"])
    target_fps = cfg.get("target_fps")
    scene_thresh = float(cfg["scene_thresh"])
    keep_audio = bool(cfg["keep_audio"])
    cleanup_input = bool(cfg["cleanup_input"])
    explicit_tile = int(cfg["tile_size"])
    tile_pad = int(cfg["tile_pad"])
    crf = int(cfg["crf"])
    codec = str(cfg["codec"])

    use_cuda = torch.cuda.is_available()
    device = "cuda:0" if use_cuda else "cpu"
    gpu_name = torch.cuda.get_device_name(0) if use_cuda else "CPU"
    vram_gb = (
        torch.cuda.get_device_properties(0).total_memory / (1024 ** 3)
        if use_cuda
        else 0.0
    )
    if use_cuda:
        with contextlib.suppress(Exception):
            if hasattr(torch, "backends") and hasattr(torch.backends, "cudnn"):
                torch.backends.cudnn.benchmark = True
        if hasattr(torch.cuda, "reset_peak_memory_stats"):
            torch.cuda.reset_peak_memory_stats()

    src_info = probe_video_local(input_path)
    src_w, src_h = src_info["width"], src_info["height"]
    src_fps = float(src_info["fps"])
    est_src_frames = int(src_info["frame_count"])

    # Load required models (or hit warm cache)
    denoise_model = None
    sr_model = None
    sr_native_scale = 1
    rife_model = None
    cache_hits: Dict[str, bool] = {}

    if models_sel.get("denoise_model") == "scunet_color_real_psnr":
        denoise_model, _, _, hit = load_spandrel_model("scunet_color_real_psnr", models_dir, device, torch)
        cache_hits["denoise"] = hit

    if models_sel.get("sr_model"):
        sr_model, sr_native_scale, _, hit = load_spandrel_model(models_sel["sr_model"], models_dir, device, torch)
        cache_hits["sr"] = hit

    if models_sel.get("vfi_model"):
        rife_model, _, hit = load_rife_model(models_dir, device, torch)
        cache_hits["vfi"] = hit

    out_w = (src_w * req_scale) if sr_model is not None else src_w
    out_h = (src_h * req_scale) if sr_model is not None else src_h
    out_w = max(2, out_w - (out_w % 2))
    out_h = max(2, out_h - (out_h % 2))

    # Determine output FPS
    if rife_model is not None:
        if target_fps and target_fps > 0:
            out_fps = float(target_fps)
        else:
            out_fps = src_fps * max(1, vfi_mult)
    else:
        out_fps = src_fps

    encoder_name, encoder_args = select_video_encoder(ffmpeg_bin, codec, crf)
    denoise_tile = select_tile_size(vram_gb, model_kind="denoise", explicit_tile=explicit_tile)
    sr_tile = select_tile_size(vram_gb, model_kind="sr", explicit_tile=explicit_tile)
    rife_scale = 0.5 if max(out_w, out_h) >= 1440 else 1.0

    # Prepare decode command (inject hqdn3d directly into FFmpeg pipe if selected)
    decode_cmd = [ffmpeg_bin, "-v", "error", "-i", str(input_path)]
    if models_sel.get("denoise_model") == "ffmpeg_hqdn3d":
        decode_cmd.extend(["-vf", "hqdn3d=3.0:2.2:4.5:3.5"])
    decode_cmd.extend(["-f", "rawvideo", "-pix_fmt", "rgb24", "-"])

    raw_video_only = out_dir / f".{output_path.stem}.video_only.mp4"
    encode_cmd = [
        ffmpeg_bin,
        "-y",
        "-v",
        "error",
        "-f",
        "rawvideo",
        "-pix_fmt",
        "rgb24",
        "-s",
        f"{out_w}x{out_h}",
        "-r",
        f"{out_fps:.6f}",
        "-i",
        "-",
        "-an",
        *encoder_args,
        "-movflags",
        "+faststart",
        str(raw_video_only),
    ]

    frame_bytes = src_w * src_h * 3
    frames_read = 0
    frames_written = 0
    last_status_ts = 0.0

    def _emit_status(state: str, extra: Optional[Dict[str, Any]] = None) -> None:
        if not status_cb:
            return
        elapsed = max(0.001, time.perf_counter() - t_start)
        pct = min(99.5, round(100.0 * frames_read / max(1, est_src_frames), 2))
        fps_proc = round(frames_read / elapsed, 2)
        eta = round((max(0, est_src_frames - frames_read) / max(fps_proc, 0.01)), 1) if frames_read > 0 else None
        payload = {
            "state": state,
            "frames_done": frames_read,
            "frames_written": frames_written,
            "total_frames_est": est_src_frames,
            "progress_pct": 100.0 if state == "done" else pct,
            "proc_fps": fps_proc,
            "eta_sec": 0.0 if state == "done" else eta,
            "encoder_used": encoder_name,
            "gpu_name": gpu_name,
            "tasks": tasks,
        }
        if extra:
            payload.update(extra)
        status_cb(payload)

    def _enhance_spatial(frame_rgb_bytes: bytes) -> Any:
        arr = np.frombuffer(frame_rgb_bytes, dtype=np.uint8).reshape(src_h, src_w, 3)
        ten = torch.from_numpy(arr.copy()).permute(2, 0, 1).unsqueeze(0).to(device).float() / 255.0
        if denoise_model is not None:
            ten = run_tiled_model(
                denoise_model,
                ten,
                scale=1,
                tile_size=denoise_tile,
                tile_pad=tile_pad,
                multiple_of=64,
                torch_mod=torch,
            ).clamp(0.0, 1.0)
        if sr_model is not None:
            ten = run_tiled_model(
                sr_model,
                ten,
                scale=sr_native_scale,
                tile_size=sr_tile,
                tile_pad=tile_pad,
                multiple_of=4,
                torch_mod=torch,
            ).clamp(0.0, 1.0)
        if ten.shape[3] != out_w or ten.shape[2] != out_h:
            ten = resize_to_even_target(ten, target_w=out_w, target_h=out_h, torch_mod=torch)
        return ten

    def _tensor_to_rgb24(ten: Any) -> bytes:
        u8 = (ten.squeeze(0).permute(1, 2, 0).clamp(0.0, 1.0) * 255.0).round().to(torch.uint8).cpu().numpy()
        return u8.tobytes()

    dec_proc = subprocess.Popen(decode_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    enc_proc = subprocess.Popen(encode_cmd, stdin=subprocess.PIPE, stderr=subprocess.PIPE)
    writer: Optional[_AsyncPipeWriter] = None

    try:
        assert dec_proc.stdout is not None and enc_proc.stdin is not None
        writer = _AsyncPipeWriter(enc_proc.stdin, maxsize=4)
        _emit_status("running")

        if rife_model is None:
            while True:
                raw_frame = dec_proc.stdout.read(frame_bytes)
                if not raw_frame or len(raw_frame) < frame_bytes:
                    break
                frames_read += 1
                ten = _enhance_spatial(raw_frame)
                writer.write(_tensor_to_rgb24(ten))
                frames_written += 1

                now = time.perf_counter()
                if now - last_status_ts >= 1.5:
                    _emit_status("running")
                    last_status_ts = now
        elif target_fps and target_fps > 0:
            # Arbitrary target FPS streaming via exact src_pos mapping
            raw0 = dec_proc.stdout.read(frame_bytes)
            if raw0 and len(raw0) == frame_bytes:
                frames_read += 1
                prev_idx = 0
                prev_ten = _enhance_spatial(raw0)
                cur_idx = 0
                cur_ten = prev_ten

                raw1 = dec_proc.stdout.read(frame_bytes)
                if raw1 and len(raw1) == frame_bytes:
                    frames_read += 1
                    cur_idx = 1
                    cur_ten = _enhance_spatial(raw1)

                out_k = 0
                eof_reached = cur_idx == 0
                while True:
                    pos = out_k * src_fps / out_fps
                    want_idx0 = int(math.floor(pos))
                    want_idx1 = want_idx0 + 1

                    while not eof_reached and cur_idx < want_idx1:
                        nxt_raw = dec_proc.stdout.read(frame_bytes)
                        if not nxt_raw or len(nxt_raw) < frame_bytes:
                            eof_reached = True
                            break
                        frames_read += 1
                        prev_idx, prev_ten = cur_idx, cur_ten
                        cur_idx += 1
                        cur_ten = _enhance_spatial(nxt_raw)

                    if eof_reached and want_idx0 > cur_idx:
                        break
                    if want_idx0 >= cur_idx:
                        if eof_reached:
                            if want_idx0 == cur_idx:
                                writer.write(_tensor_to_rgb24(cur_ten))
                                frames_written += 1
                            break
                    elif want_idx0 == prev_idx and want_idx1 == cur_idx:
                        t = max(0.0, min(1.0, pos - want_idx0))
                        interp = rife_interpolate_pair(
                            rife_model,
                            prev_ten,
                            cur_ten,
                            timestep=t,
                            rife_scale=rife_scale,
                            scene_thresh=scene_thresh,
                            torch_mod=torch,
                        )
                        writer.write(_tensor_to_rgb24(interp))
                        frames_written += 1
                    else:
                        writer.write(_tensor_to_rgb24(cur_ten))
                        frames_written += 1

                    out_k += 1
                    now = time.perf_counter()
                    if now - last_status_ts >= 1.5:
                        _emit_status("running")
                        last_status_ts = now
        else:
            # Integer VFI multiplier (2x / 4x)
            mult = max(1, vfi_mult)
            raw_first = dec_proc.stdout.read(frame_bytes)
            if raw_first and len(raw_first) == frame_bytes:
                frames_read += 1
                prev_ten = _enhance_spatial(raw_first)
                while True:
                    raw_next = dec_proc.stdout.read(frame_bytes)
                    if not raw_next or len(raw_next) < frame_bytes:
                        writer.write(_tensor_to_rgb24(prev_ten))
                        frames_written += 1
                        break
                    frames_read += 1
                    curr_ten = _enhance_spatial(raw_next)
                    writer.write(_tensor_to_rgb24(prev_ten))
                    frames_written += 1
                    for m in range(1, mult):
                        mid = rife_interpolate_pair(
                            rife_model,
                            prev_ten,
                            curr_ten,
                            timestep=m / mult,
                            rife_scale=rife_scale,
                            scene_thresh=scene_thresh,
                            torch_mod=torch,
                        )
                        writer.write(_tensor_to_rgb24(mid))
                        frames_written += 1
                    prev_ten = curr_ten

                    now = time.perf_counter()
                    if now - last_status_ts >= 1.5:
                        _emit_status("running")
                        last_status_ts = now

        writer.close()
        dec_stderr = _safe_decode(dec_proc.stderr.read()) if dec_proc.stderr else ""
        enc_stderr = _safe_decode(enc_proc.stderr.read()) if enc_proc.stderr else ""
        dec_rc = dec_proc.wait()
        enc_rc = enc_proc.wait()
        if dec_rc != 0:
            raise RuntimeError(f"FFmpeg decode failed (rc={dec_rc}): {dec_stderr}")
        if enc_rc != 0:
            raise RuntimeError(f"FFmpeg encode failed (rc={enc_rc}): {enc_stderr}")
    finally:
        if writer is not None:
            with contextlib.suppress(Exception):
                writer.close()
        for p in (dec_proc, enc_proc):
            with contextlib.suppress(Exception):
                if p.stdin and not p.stdin.closed:
                    p.stdin.close()
            with contextlib.suppress(Exception):
                if p.stdout and not p.stdout.closed:
                    p.stdout.close()
            with contextlib.suppress(Exception):
                if p.stderr and not p.stderr.closed:
                    p.stderr.close()
            with contextlib.suppress(Exception):
                if p.poll() is None:
                    p.terminate()
                    p.wait(timeout=5)

    # Final audio remux if requested and source has audio
    audio_mode = "none"
    tmp_final = output_path.with_name(f".{output_path.stem}.final_tmp.mp4")
    try:
        if keep_audio and src_info["has_audio"]:
            cmd_copy = [
                ffmpeg_bin,
                "-y",
                "-v",
                "error",
                "-i",
                str(raw_video_only),
                "-i",
                str(input_path),
                "-map",
                "0:v:0",
                "-map",
                "1:a:0",
                "-c:v",
                "copy",
                "-c:a",
                "copy",
                "-shortest",
                "-movflags",
                "+faststart",
                str(tmp_final),
            ]
            pr = subprocess.run(cmd_copy, capture_output=True, timeout=900)
            if pr.returncode == 0:
                audio_mode = "copy"
            else:
                cmd_aac = [
                    ffmpeg_bin,
                    "-y",
                    "-v",
                    "error",
                    "-i",
                    str(raw_video_only),
                    "-i",
                    str(input_path),
                    "-map",
                    "0:v:0",
                    "-map",
                    "1:a:0",
                    "-c:v",
                    "copy",
                    "-c:a",
                    "aac",
                    "-b:a",
                    "192k",
                    "-shortest",
                    "-movflags",
                    "+faststart",
                    str(tmp_final),
                ]
                pr2 = subprocess.run(cmd_aac, capture_output=True, timeout=900)
                if pr2.returncode != 0:
                    raise RuntimeError(f"Audio mux failed: {_safe_decode(pr2.stderr)}")
                audio_mode = "aac_192k"
            os.replace(tmp_final, output_path)
            with contextlib.suppress(OSError):
                if raw_video_only.exists():
                    raw_video_only.unlink()
        else:
            os.replace(raw_video_only, output_path)
    finally:
        with contextlib.suppress(OSError):
            if tmp_final.exists():
                tmp_final.unlink()
        with contextlib.suppress(OSError):
            if raw_video_only.exists():
                raw_video_only.unlink()

    if cleanup_input:
        _cleanup_managed_input(input_path, managed_in_dir)

    peak_vram_mb = (
        round(torch.cuda.max_memory_allocated() / (1024 * 1024), 2)
        if use_cuda and hasattr(torch.cuda, "max_memory_allocated")
        else 0.0
    )
    if use_cuda and hasattr(torch.cuda, "empty_cache"):
        torch.cuda.empty_cache()

    elapsed_sec = round(time.perf_counter() - t_start, 3)
    out_probe = probe_video_local(output_path)
    summary = {
        "ok": True,
        "device": device,
        "gpu_name": gpu_name,
        "vram_gb": round(vram_gb, 2),
        "tasks": tasks,
        "models": models_sel,
        "cache_hits": cache_hits,
        "encoder_used": encoder_name,
        "audio_mux_mode": audio_mode,
        "src_resolution": f"{src_w}x{src_h}",
        "src_fps": round(src_fps, 4),
        "out_resolution": f"{out_probe['width']}x{out_probe['height']}",
        "out_fps": round(float(out_probe["fps"]), 4),
        "frames_read": frames_read,
        "frames_written": frames_written,
        "elapsed_sec": elapsed_sec,
        "peak_vram_mb": peak_vram_mb,
        "output_path": str(output_path),
        "output_size_mb": round(output_path.stat().st_size / (1024 * 1024), 3),
    }
    _emit_status("done", summary)
    return summary


def _pid_is_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        import ctypes

        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        STILL_ACTIVE = 259
        kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]
        handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, int(pid))
        if not handle:
            return False
        try:
            exit_code = ctypes.c_ulong()
            if kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                return exit_code.value == STILL_ACTIVE
            return True
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def _tail_lines(path: Path, max_lines: int = 25) -> List[str]:
    if not path.is_file():
        return []
    try:
        raw_lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        filtered = [ln for ln in raw_lines if not any(pat in ln for pat in _NOISY_LOG_PATTERNS)]
        return filtered[-max_lines:]
    except OSError:
        return []


def _build_job_config_from_env() -> Dict[str, Any]:
    tasks = parse_tasks(os.environ.get("VIDEO_TASKS") or "denoise,sr,vfi")
    scene = (os.environ.get("VIDEO_SCENE") or "general").strip().lower()
    quality = (os.environ.get("VIDEO_QUALITY") or "balanced").strip().lower()
    scale = int(os.environ.get("VIDEO_SCALE") or "2")
    sr_override = (os.environ.get("VIDEO_SR_MODEL") or "").strip()
    denoise_backend = (os.environ.get("VIDEO_DENOISE_BACKEND") or "auto").strip().lower()
    models_sel = resolve_model_choices(
        tasks=tasks,
        scene=scene,
        quality=quality,
        scale=scale,
        sr_model_override=sr_override,
        denoise_backend=denoise_backend,
    )

    out_dir = Path(os.environ.get("VIDEO_OUT_DIR") or "/content/video_out")
    input_raw = (os.environ.get("VIDEO_INPUT") or "").strip()
    output_raw = (os.environ.get("VIDEO_OUTPUT") or "").strip()
    target_fps_raw = (os.environ.get("VIDEO_TARGET_FPS") or "").strip()

    return {
        "input_path": input_raw,
        "output_path": output_raw or str(out_dir / "enhanced.mp4"),
        "out_dir": str(out_dir),
        "models_dir": os.environ.get("VIDEO_MODELS_DIR") or "/content/video_models",
        "managed_in_dir": os.environ.get("VIDEO_MANAGED_IN_DIR") or "/content/video_in",
        "tasks": tasks,
        "scene": scene,
        "quality": quality,
        "scale": scale,
        "models": models_sel,
        "vfi_mult": int(os.environ.get("VIDEO_VFI_MULT") or "2"),
        "target_fps": float(target_fps_raw) if target_fps_raw else None,
        "scene_thresh": float(os.environ.get("VIDEO_SCENE_THRESH") or "0.22"),
        "keep_audio": _env_flag("VIDEO_KEEP_AUDIO", default=True),
        "cleanup_input": _env_flag("VIDEO_CLEANUP_INPUT", default=True),
        "codec": (os.environ.get("VIDEO_CODEC") or "h264").strip().lower(),
        "crf": int(os.environ.get("VIDEO_CRF") or "18"),
        "tile_size": int(os.environ.get("VIDEO_TILE_SIZE") or "0"),
        "tile_pad": int(os.environ.get("VIDEO_TILE_PAD") or "32"),
    }


def main() -> None:
    try:
        mode = (os.environ.get("VIDEO_MODE") or "run").strip().lower()
        if mode not in {"setup", "run", "start", "worker", "status", "stop"}:
            raise ValueError(f"Unsupported VIDEO_MODE={mode!r}. Expected setup/run/start/worker/status/stop.")

        out_dir = Path(os.environ.get("VIDEO_OUT_DIR") or "/content/video_out")
        status_path = out_dir / "status.json"
        log_path = out_dir / "worker.log"

        if mode == "status":
            data = json.loads(status_path.read_text(encoding="utf-8-sig")) if status_path.is_file() else {"state": "missing"}
            pid = int(data.get("pid") or 0)
            alive = _pid_is_alive(pid) if pid else False
            if data.get("state") in {"starting", "running"} and pid and not alive:
                data["state"] = "crashed_or_exited"
            data["pid_alive"] = alive
            data["log_tail"] = _tail_lines(log_path, 25)
            print("=== COLAB_VIDEO_STATUS ===")
            print(json.dumps(data, ensure_ascii=False, indent=2))
            return

        if mode == "stop":
            data = json.loads(status_path.read_text(encoding="utf-8-sig")) if status_path.is_file() else {}
            pid = int(data.get("pid") or 0)
            stopped = False
            if pid and _pid_is_alive(pid):
                with contextlib.suppress(OSError):
                    os.kill(pid, signal.SIGTERM)
                    time.sleep(0.5)
                if _pid_is_alive(pid) and hasattr(signal, "SIGKILL"):
                    with contextlib.suppress(OSError):
                        os.kill(pid, signal.SIGKILL)
                stopped = not _pid_is_alive(pid)
            data["state"] = "stopped"
            data["stopped_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            _atomic_write_json(status_path, data)
            print("=== COLAB_VIDEO_STOPPED ===")
            print(json.dumps({"ok": True, "pid": pid, "stopped": stopped, "status_path": str(status_path)}, indent=2))
            return

        if mode == "worker":
            _configure_quiet_logging()
            cfg_path = Path(os.environ["VIDEO_JOB_CONFIG"]).resolve()
            cfg = json.loads(cfg_path.read_text(encoding="utf-8-sig"))
            s_path = Path(cfg["out_dir"]) / "status.json"
            wd_timer = _start_watchdog_timer(os.environ.get("VIDEO_MAX_RUNTIME_SEC"))

            def _write_worker_status(payload: Dict[str, Any]) -> None:
                payload["pid"] = os.getpid()
                payload["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
                _atomic_write_json(s_path, payload)

            extract_tmp_dir: Optional[Path] = None
            try:
                _write_worker_status({"state": "running", "stage": "installing_deps", "progress_pct": 0.0})
                try:
                    import spandrel  # noqa: F401
                    import huggingface_hub  # noqa: F401
                    import einops  # noqa: F401
                except ImportError:
                    ensure_dependencies()

                _write_worker_status({"state": "running", "stage": "loading_models", "progress_pct": 0.0})
                inputs, extract_tmp_dir = resolve_video_inputs(
                    cfg["input_path"],
                    extract_root=Path(cfg["out_dir"]),
                )
                total_items = len(inputs)
                if total_items == 1:
                    single_cfg = dict(cfg)
                    single_cfg["input_path"] = str(inputs[0])

                    def _single_cb(p: Dict[str, Any]) -> None:
                        p.setdefault("stage", "rendering" if p.get("state") == "running" else "completed")
                        p["total_items"] = 1
                        p["completed_items"] = 1 if p.get("state") == "done" else 0
                        p["current_item"] = inputs[0].name
                        _write_worker_status(p)

                    summary = _run_enhancement_pipeline(single_cfg, status_cb=_single_cb)
                else:
                    completed_outputs: List[str] = []
                    item_summaries: List[Dict[str, Any]] = []
                    out_root = Path(cfg["out_dir"]).resolve()
                    out_root.mkdir(parents=True, exist_ok=True)
                    for idx, inp_path in enumerate(inputs):
                        item_out = out_root / f"{inp_path.stem}.mp4"
                        item_cfg = dict(cfg)
                        item_cfg["input_path"] = str(inp_path)
                        item_cfg["output_path"] = str(item_out)
                        # Keep cleanup_input per-item safe; zip archive cleaned after batch succeeds
                        if extract_tmp_dir is not None:
                            item_cfg["cleanup_input"] = False

                        def _batch_cb(p: Dict[str, Any], _idx: int = idx, _name: str = inp_path.name) -> None:
                            item_pct = float(p.get("progress_pct") or 0.0)
                            overall_pct = round(((_idx + item_pct / 100.0) / total_items) * 100.0, 2)
                            payload = dict(p)
                            payload["state"] = "running"
                            payload["stage"] = "rendering"
                            payload["total_items"] = total_items
                            payload["completed_items"] = len(completed_outputs)
                            payload["current_item"] = _name
                            payload["item_progress_pct"] = item_pct
                            payload["progress_pct"] = min(99.5, overall_pct)
                            payload["completed_outputs"] = list(completed_outputs)
                            _write_worker_status(payload)

                        res_item = _run_enhancement_pipeline(item_cfg, status_cb=_batch_cb)
                        completed_outputs.append(str(item_out))
                        item_summaries.append(res_item)

                    if cfg.get("cleanup_input") and extract_tmp_dir is not None:
                        _cleanup_managed_input(Path(cfg["input_path"]), Path(cfg["managed_in_dir"]))

                    summary = {
                        "ok": True,
                        "batch": True,
                        "state": "done",
                        "stage": "completed",
                        "total_items": total_items,
                        "completed_items": len(completed_outputs),
                        "progress_pct": 100.0,
                        "eta_sec": 0.0,
                        "completed_outputs": completed_outputs,
                        "items": item_summaries,
                    }
                    _write_worker_status(summary)

                print("=== COLAB_VIDEO_SUMMARY ===")
                print(json.dumps(summary, ensure_ascii=False, indent=2))
            except Exception as exc:
                _write_worker_status({"state": "failed", "stage": "failed", "error": str(exc)})
                raise
            finally:
                if extract_tmp_dir is not None and extract_tmp_dir.exists():
                    with contextlib.suppress(OSError):
                        shutil.rmtree(extract_tmp_dir)
                if wd_timer is not None:
                    wd_timer.cancel()
            return

        if mode == "setup":
            ensure_dependencies()
            import torch

            use_cuda = torch.cuda.is_available()
            device = "cuda:0" if use_cuda else "cpu"
            gpu_name = torch.cuda.get_device_name(0) if use_cuda else "CPU"
            vram_gb = torch.cuda.get_device_properties(0).total_memory / (1024 ** 3) if use_cuda else 0.0

            cfg = _build_job_config_from_env()
            models_dir = Path(cfg["models_dir"])
            models_dir.mkdir(parents=True, exist_ok=True)
            Path(cfg["managed_in_dir"]).mkdir(parents=True, exist_ok=True)
            out_dir.mkdir(parents=True, exist_ok=True)
            if os.name != "nt":
                with contextlib.suppress(OSError):
                    Path(os.environ.get("VIDEO_SCRIPT_PATH") or "/content/video_bin/colab_video_enhance.py").parent.mkdir(
                        parents=True, exist_ok=True
                    )

            loaded: Dict[str, Any] = {}
            ms = cfg["models"]
            if ms.get("denoise_model") == "scunet_color_real_psnr":
                _, _, lsec, hit = load_spandrel_model("scunet_color_real_psnr", models_dir, device, torch)
                loaded["denoise"] = {"model": "scunet_color_real_psnr", "load_sec": round(lsec, 3), "cache_hit": hit}
            elif ms.get("denoise_model"):
                loaded["denoise"] = {"model": ms["denoise_model"], "load_sec": 0.0, "cache_hit": True}

            if ms.get("sr_model"):
                _, nat_s, lsec, hit = load_spandrel_model(ms["sr_model"], models_dir, device, torch)
                loaded["sr"] = {
                    "model": ms["sr_model"],
                    "native_scale": nat_s,
                    "load_sec": round(lsec, 3),
                    "cache_hit": hit,
                }

            if ms.get("vfi_model"):
                _, lsec, hit = load_rife_model(models_dir, device, torch)
                loaded["vfi"] = {"model": "rife_v4_25", "load_sec": round(lsec, 3), "cache_hit": hit}

            ffmpeg_bin = shutil.which("ffmpeg")
            enc_name = "unavailable"
            if ffmpeg_bin:
                enc_name, _ = select_video_encoder(ffmpeg_bin, cfg["codec"], cfg["crf"])

            summary = {
                "ok": True,
                "mode": "setup",
                "device": device,
                "gpu_name": gpu_name,
                "vram_gb": round(vram_gb, 2),
                "encoder_probed": enc_name,
                "tasks": cfg["tasks"],
                "loaded_models": loaded,
            }
            print("=== COLAB_VIDEO_SETUP_READY ===")
            print(json.dumps(summary, ensure_ascii=False, indent=2))
            return

        if mode == "start":
            _configure_quiet_logging()
            cfg = _build_job_config_from_env()
            if not cfg["input_path"]:
                raise ValueError("VIDEO_INPUT is required for VIDEO_MODE=start.")
            out_dir.mkdir(parents=True, exist_ok=True)
            Path(cfg["models_dir"]).mkdir(parents=True, exist_ok=True)
            Path(cfg["managed_in_dir"]).mkdir(parents=True, exist_ok=True)
            cfg_file = out_dir / "job_config.json"
            _atomic_write_json(cfg_file, cfg)

            script_path = _resolve_script_path(
                os.environ.get("VIDEO_SCRIPT_PATH") or "/content/video_bin/colab_video_enhance.py",
                wait_sec=5.0,
            )

            _atomic_write_json(
                status_path,
                {
                    "state": "starting",
                    "tasks": cfg["tasks"],
                    "models": cfg["models"],
                    "progress_pct": 0.0,
                    "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                },
            )
            child_env = os.environ.copy()
            max_rt = (os.environ.get("VIDEO_MAX_RUNTIME_SEC") or "").strip()
            for key in _CONSUMED_ENV_KEYS:
                child_env.pop(key, None)
            if max_rt:
                child_env["VIDEO_MAX_RUNTIME_SEC"] = max_rt
            child_env["VIDEO_MODE"] = "worker"
            child_env["VIDEO_JOB_CONFIG"] = str(cfg_file)
            child_env["PYTHONUNBUFFERED"] = "1"

            log_fh = open(log_path, "wb")
            try:
                proc = subprocess.Popen(
                    [sys.executable, str(script_path)],
                    stdout=log_fh,
                    stderr=subprocess.STDOUT,
                    stdin=subprocess.DEVNULL,
                    env=child_env,
                    start_new_session=True,
                )
            finally:
                log_fh.close()

            _atomic_write_json(
                status_path,
                {
                    "state": "starting",
                    "pid": proc.pid,
                    "tasks": cfg["tasks"],
                    "models": cfg["models"],
                    "progress_pct": 0.0,
                    "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                },
            )
            print("=== COLAB_VIDEO_STARTED ===")
            print(
                json.dumps(
                    {
                        "ok": True,
                        "pid": proc.pid,
                        "status_path": str(status_path),
                        "log_path": str(log_path),
                        "output_path": cfg["output_path"],
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return

        # mode == 'run' (synchronous warm-cache execution)
        try:
            import spandrel  # noqa: F401
            import huggingface_hub  # noqa: F401
            import einops  # noqa: F401
        except ImportError:
            ensure_dependencies()

        cfg = _build_job_config_from_env()
        if not cfg["input_path"]:
            raise ValueError("VIDEO_INPUT is required for VIDEO_MODE=run.")

        def _write_sync_status(payload: Dict[str, Any]) -> None:
            payload["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            _atomic_write_json(status_path, payload)

        wd_timer = _start_watchdog_timer(os.environ.get("VIDEO_MAX_RUNTIME_SEC"))
        try:
            summary = _run_enhancement_pipeline(cfg, status_cb=_write_sync_status)
        finally:
            if wd_timer is not None:
                wd_timer.cancel()
        print("=== COLAB_VIDEO_SUMMARY ===")
        print(json.dumps(summary, ensure_ascii=False, indent=2))
    finally:
        for key in _CONSUMED_ENV_KEYS:
            os.environ.pop(key, None)


if __name__ == "__main__":
    main()
