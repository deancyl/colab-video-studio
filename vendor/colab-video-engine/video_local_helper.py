"""Local pre-processing, scene classification, chunking, sharding, and merge helper for /colab-video.

Zero external Python dependencies: uses Python stdlib + local ffmpeg/ffprobe binaries.
Supports:
  - Composable task subsets of {denoise, sr, vfi} (1, 2, or all 3)
  - Local lightweight frame sampling & pure-Python visual scene classification with fallback to 'general'
  - Short-video direct mode vs long-video chunked + resumable atomic manifest
  - Dynamic multi-account Free (T4) / Pro (L4/A100) weighted shard planning
  - Lossless concat + audio remux (copy with AAC fallback) and markdown/json report generation
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import shutil
import statistics
import subprocess
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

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
VALID_CHUNK_STATUSES = ("pending", "running", "done", "failed")


def _safe_decode(raw: bytes) -> str:
    """Decode subprocess bytes safely on Windows (UTF-8 / GBK fallback)."""
    if not raw:
        return ""
    for enc in ("utf-8", "gbk", "cp936"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    """Atomically write bytes to disk using temp file + os.replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.{uuid.uuid4().hex[:8]}.tmp")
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


def _atomic_write_text(path: Path, text: str) -> None:
    _atomic_write_bytes(path, text.encode("utf-8"))


def _atomic_write_json(path: Path, payload: Any) -> None:
    _atomic_write_text(path, json.dumps(payload, ensure_ascii=False, indent=2) + "\n")


def _read_json_guarded(path: Path) -> Any:
    """Read JSON file; on corruption back it up to .corrupted instead of silently overwriting."""
    raw = path.read_text(encoding="utf-8-sig")
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        backup = path.with_name(f"{path.name}.{int(time.time())}.corrupted")
        with contextlib.suppress(OSError):
            shutil.copy2(path, backup)
        raise ValueError(
            f"Corrupted JSON file at {path} (preserved backup at {backup}): {exc}"
        ) from exc


def find_ffmpeg_binaries() -> Tuple[str, str]:
    """Locate ffmpeg and ffprobe across env overrides, PATH, and standard Windows install locations."""
    env_ffmpeg = (os.environ.get("FFMPEG_BIN") or "").strip()
    env_ffprobe = (os.environ.get("FFPROBE_BIN") or "").strip()

    ffmpeg_path: Optional[str] = None
    ffprobe_path: Optional[str] = None

    if env_ffmpeg and Path(env_ffmpeg).is_file():
        ffmpeg_path = str(Path(env_ffmpeg).resolve())
    if env_ffprobe and Path(env_ffprobe).is_file():
        ffprobe_path = str(Path(env_ffprobe).resolve())

    if not ffmpeg_path:
        which_ff = shutil.which("ffmpeg")
        if which_ff:
            ffmpeg_path = str(Path(which_ff).resolve())
    if not ffprobe_path:
        which_fp = shutil.which("ffprobe")
        if which_fp:
            ffprobe_path = str(Path(which_fp).resolve())

    if not ffmpeg_path or not ffprobe_path:
        candidate_dirs: List[Path] = []
        local_app = os.environ.get("LOCALAPPDATA") or ""
        user_profile = os.environ.get("USERPROFILE") or ""
        program_files = os.environ.get("ProgramFiles") or "C:\\Program Files"
        program_data = os.environ.get("ProgramData") or "C:\\ProgramData"

        if local_app:
            winget_links = Path(local_app) / "Microsoft" / "WinGet" / "Links"
            candidate_dirs.append(winget_links)
            winget_pkgs = Path(local_app) / "Microsoft" / "WinGet" / "Packages"
            if winget_pkgs.is_dir():
                for pkg_dir in sorted(winget_pkgs.glob("*FFmpeg*"), reverse=True):
                    for bin_dir in sorted(pkg_dir.glob("**/bin"), reverse=True):
                        candidate_dirs.append(bin_dir)
                    candidate_dirs.append(pkg_dir)

        candidate_dirs.extend(
            [
                Path("C:/ffmpeg/bin"),
                Path(program_files) / "ffmpeg" / "bin",
                Path(program_data) / "chocolatey" / "bin",
            ]
        )
        if user_profile:
            candidate_dirs.append(Path(user_profile) / "scoop" / "shims")

        # Also check sibling of whichever binary was already found
        if ffmpeg_path and not ffprobe_path:
            candidate_dirs.insert(0, Path(ffmpeg_path).parent)
        if ffprobe_path and not ffmpeg_path:
            candidate_dirs.insert(0, Path(ffprobe_path).parent)

        exe_suffix = ".exe" if os.name == "nt" else ""
        for d in candidate_dirs:
            if not d.is_dir():
                continue
            if not ffmpeg_path:
                cand = d / f"ffmpeg{exe_suffix}"
                if cand.is_file():
                    ffmpeg_path = str(cand.resolve())
            if not ffprobe_path:
                cand = d / f"ffprobe{exe_suffix}"
                if cand.is_file():
                    ffprobe_path = str(cand.resolve())
            if ffmpeg_path and ffprobe_path:
                break

    if not ffmpeg_path or not ffprobe_path:
        missing = []
        if not ffmpeg_path:
            missing.append("ffmpeg")
        if not ffprobe_path:
            missing.append("ffprobe")
        raise FileNotFoundError(
            f"Required binary not found ({', '.join(missing)}). "
            "Install FFmpeg (e.g. `winget install Gyan.FFmpeg`) or set FFMPEG_BIN / FFPROBE_BIN."
        )

    return ffmpeg_path, ffprobe_path


def parse_tasks(tasks_spec: str) -> List[str]:
    """Parse and canonicalize a comma/plus/space-separated subset of {denoise, sr, vfi}."""
    raw = (tasks_spec or "").strip().lower()
    if not raw:
        raise ValueError("Task specification cannot be empty. Choose from: denoise, sr, vfi, or all.")

    normalized = raw.replace("+", ",").replace(";", ",").replace("|", ",")
    tokens = [tok.strip() for part in normalized.split(",") for tok in part.split() if tok.strip()]
    if not tokens:
        raise ValueError("Task specification cannot be empty. Choose from: denoise, sr, vfi, or all.")

    selected: set[str] = set()
    for tok in tokens:
        if tok == "all":
            selected.update(CANONICAL_TASKS)
            continue
        mapped = TASK_ALIASES.get(tok)
        if not mapped:
            raise ValueError(
                f"Unknown task {tok!r}. Supported tasks: denoise, sr, vfi, all (aliases: dn, upscale, interp)."
            )
        selected.add(mapped)

    ordered = [t for t in CANONICAL_TASKS if t in selected]
    if not ordered:
        raise ValueError("At least one task must be selected from {denoise, sr, vfi}.")
    return ordered


def _parse_fps(rate_str: str) -> float:
    s = (rate_str or "").strip()
    if not s or s == "0/0":
        return 0.0
    if "/" in s:
        num_s, den_s = s.split("/", 1)
        try:
            num = float(num_s)
            den = float(den_s)
            return num / den if den > 0 else 0.0
        except ValueError:
            return 0.0
    try:
        return float(s)
    except ValueError:
        return 0.0


def probe_video(video_path: str | Path, ffprobe_bin: Optional[str] = None) -> Dict[str, Any]:
    """Probe video/audio metadata with ffprobe without modifying the file."""
    src = Path(video_path).resolve()
    if not src.is_file():
        raise FileNotFoundError(f"Video file not found: {src}")

    if not ffprobe_bin:
        _, ffprobe_bin = find_ffmpeg_binaries()

    cmd = [
        ffprobe_bin,
        "-v",
        "error",
        "-print_format",
        "json",
        "-show_format",
        "-show_streams",
        str(src),
    ]
    proc = subprocess.run(cmd, capture_output=True, timeout=60)
    if proc.returncode != 0:
        err = _safe_decode(proc.stderr).strip()
        raise RuntimeError(f"ffprobe failed for {src}: {err}")

    data = json.loads(_safe_decode(proc.stdout) or "{}")
    streams = data.get("streams") if isinstance(data.get("streams"), list) else []
    fmt = data.get("format") if isinstance(data.get("format"), dict) else {}

    video_stream = next((s for s in streams if isinstance(s, dict) and s.get("codec_type") == "video"), None)
    if not video_stream:
        raise ValueError(f"No video stream found in {src}")
    audio_stream = next((s for s in streams if isinstance(s, dict) and s.get("codec_type") == "audio"), None)

    width = int(video_stream.get("width") or 0)
    height = int(video_stream.get("height") or 0)
    fps = _parse_fps(str(video_stream.get("avg_frame_rate") or video_stream.get("r_frame_rate") or "0"))
    if fps <= 0:
        fps = _parse_fps(str(video_stream.get("r_frame_rate") or "30"))
    if fps <= 0:
        fps = 30.0

    duration_raw = video_stream.get("duration") or fmt.get("duration") or 0.0
    try:
        duration_sec = float(duration_raw)
    except (TypeError, ValueError):
        duration_sec = 0.0

    nb_frames_raw = video_stream.get("nb_frames")
    try:
        frame_count = int(nb_frames_raw) if nb_frames_raw else int(round(duration_sec * fps))
    except (TypeError, ValueError):
        frame_count = int(round(duration_sec * fps))

    stat = src.stat()
    size_bytes = stat.st_size
    bitrate_raw = fmt.get("bit_rate") or video_stream.get("bit_rate") or 0
    try:
        bitrate_kbps = round(float(bitrate_raw) / 1000.0, 2)
    except (TypeError, ValueError):
        bitrate_kbps = round((size_bytes * 8.0 / max(duration_sec, 0.1)) / 1000.0, 2)

    return {
        "path": str(src),
        "filename": src.name,
        "size_bytes": size_bytes,
        "size_mb": round(size_bytes / (1024 * 1024), 3),
        "mtime_ns": stat.st_mtime_ns,
        "width": width,
        "height": height,
        "fps": round(fps, 4),
        "duration_sec": round(duration_sec, 3),
        "frame_count": max(1, frame_count),
        "video_codec": str(video_stream.get("codec_name") or "unknown"),
        "pix_fmt": str(video_stream.get("pix_fmt") or "unknown"),
        "bitrate_kbps": bitrate_kbps,
        "has_audio": audio_stream is not None,
        "audio_codec": str(audio_stream.get("codec_name")) if audio_stream else None,
        "audio_sample_rate": int(audio_stream.get("sample_rate") or 0) if audio_stream else 0,
    }


def _analyze_rgb24_frame(buf: bytes, w: int, h: int) -> Dict[str, float]:
    """Compute lightweight visual statistics on one WxH rgb24 frame using pure Python."""
    total_px = w * h
    if len(buf) < total_px * 3 or w < 16 or h < 16:
        return {}

    mv = memoryview(buf)
    luma = bytearray(total_px)
    dark_count = 0
    sat_high_count = 0
    luma_sum = 0

    for i in range(total_px):
        off = i * 3
        r = mv[off]
        g = mv[off + 1]
        b = mv[off + 2]
        y = (77 * r + 150 * g + 29 * b) >> 8
        luma[i] = y
        luma_sum += y
        if y < 45:
            dark_count += 1
        mx = r if r >= g and r >= b else (g if g >= b else b)
        mn = r if r <= g and r <= b else (g if g <= b else b)
        if mx > 30 and (mx - mn) * 100 > mx * 45:
            sat_high_count += 1

    flat_pairs = 0
    total_pairs = 0
    hv_edges = 0
    diag_edges = 0

    for row in range(h - 1):
        row_off = row * w
        next_off = (row + 1) * w
        for col in range(w - 1):
            idx = row_off + col
            idx_b = next_off + col
            p = idx * 3
            pr = (idx + 1) * 3
            pb = idx_b * 3

            dx_rgb = abs(mv[p] - mv[pr]) + abs(mv[p + 1] - mv[pr + 1]) + abs(mv[p + 2] - mv[pr + 2])
            dy_rgb = abs(mv[p] - mv[pb]) + abs(mv[p + 1] - mv[pb + 1]) + abs(mv[p + 2] - mv[pb + 2])
            total_pairs += 1
            if dx_rgb <= 4:
                flat_pairs += 1

            dy_l = abs(luma[idx] - luma[idx_b])
            dx_l = abs(luma[idx] - luma[idx + 1])
            dd_l = abs(luma[idx] - luma[idx_b + 1])
            if (dx_l > 30 and dy_l < 6) or (dy_l > 30 and dx_l < 6):
                hv_edges += 1
            if dd_l > 25 and dx_l > 12 and dy_l > 12:
                diag_edges += 1

    # Estimate high-frequency noise on smooth 8x8 blocks (avoid textured areas)
    block_noises: List[float] = []
    for by in range(1, h - 9, 8):
        for bx in range(1, w - 9, 8):
            vals = []
            lap_sum = 0
            cnt = 0
            for yy in range(by, by + 6):
                ro = yy * w
                for xx in range(bx, bx + 6):
                    c = luma[ro + xx]
                    vals.append(c)
                    lap = abs(4 * c - luma[ro + xx - 1] - luma[ro + xx + 1] - luma[ro - w + xx] - luma[ro + w + xx])
                    lap_sum += lap
                    cnt += 1
            if cnt > 0 and (max(vals) - min(vals)) < 28:
                block_noises.append(lap_sum / cnt)

    noise_score = statistics.median(block_noises) if block_noises else 0.0

    return {
        "luma_mean": luma_sum / total_px,
        "dark_ratio": dark_count / total_px,
        "flat_ratio": flat_pairs / max(1, total_pairs),
        "sat_high_ratio": sat_high_count / total_px,
        "hv_edge_ratio": hv_edges / max(1, total_pairs),
        "diag_edge_ratio": diag_edges / max(1, total_pairs),
        "noise_score": noise_score,
    }


def classify_scene(
    video_path: str | Path,
    media: Dict[str, Any],
    ffmpeg_bin: Optional[str] = None,
    requested_scene: str = "auto",
) -> Dict[str, Any]:
    """Classify video content locally (anime / screen / lowlight_old / real) with fallback to 'general'."""
    req = (requested_scene or "auto").strip().lower()
    if req != "auto":
        if req not in VALID_SCENES:
            raise ValueError(f"Invalid scene {requested_scene!r}. Valid options: auto, {', '.join(VALID_SCENES)}")
        return {
            "requested_scene": req,
            "detected_scene": req,
            "effective_scene": req,
            "confidence": 1.0,
            "fallback_to_general": req == "general",
            "reason": "explicit_user_override",
            "signals": {},
            "scores": {},
        }

    if not ffmpeg_bin:
        ffmpeg_bin, _ = find_ffmpeg_binaries()

    src = Path(video_path).resolve()
    duration = float(media.get("duration_sec") or 0.0)
    sample_w, sample_h = 160, 90
    frame_bytes = sample_w * sample_h * 3

    if duration <= 0.2:
        return {
            "requested_scene": "auto",
            "detected_scene": "general",
            "effective_scene": "general",
            "confidence": 0.0,
            "fallback_to_general": True,
            "reason": "clip_too_short_for_sampling",
            "signals": {},
            "scores": {},
        }

    n_samples = 6 if duration >= 3.0 else 3
    timestamps = [duration * (i + 1) / (n_samples + 1) for i in range(n_samples)]
    frame_metrics: List[Dict[str, float]] = []

    for ts in timestamps:
        cmd = [
            ffmpeg_bin,
            "-v",
            "error",
            "-ss",
            f"{ts:.3f}",
            "-i",
            str(src),
            "-frames:v",
            "1",
            "-vf",
            f"scale={sample_w}:{sample_h}:flags=area",
            "-f",
            "rawvideo",
            "-pix_fmt",
            "rgb24",
            "-",
        ]
        proc = subprocess.run(cmd, capture_output=True, timeout=60)
        if proc.returncode == 0 and len(proc.stdout) >= frame_bytes:
            m = _analyze_rgb24_frame(proc.stdout[:frame_bytes], sample_w, sample_h)
            if m:
                frame_metrics.append(m)

    if len(frame_metrics) < 2:
        return {
            "requested_scene": "auto",
            "detected_scene": "general",
            "effective_scene": "general",
            "confidence": 0.0,
            "fallback_to_general": True,
            "reason": "insufficient_sampled_frames",
            "signals": {},
            "scores": {},
        }

    agg = {
        k: round(sum(m[k] for m in frame_metrics) / len(frame_metrics), 4)
        for k in frame_metrics[0]
    }
    height = int(media.get("height") or 0)
    bitrate_kbps = float(media.get("bitrate_kbps") or 0.0)

    # Heuristic scoring in [0.0, 1.0]
    anime_score = 0.0
    if agg["flat_ratio"] >= 0.42:
        anime_score += 0.45
    elif agg["flat_ratio"] >= 0.30:
        anime_score += 0.25
    if agg["sat_high_ratio"] >= 0.22:
        anime_score += 0.30
    elif agg["sat_high_ratio"] >= 0.12:
        anime_score += 0.15
    if agg["noise_score"] <= 5.5 and agg["hv_edge_ratio"] < 0.08:
        anime_score += 0.20

    screen_score = 0.0
    if agg["hv_edge_ratio"] >= 0.08:
        screen_score += 0.45
    elif agg["hv_edge_ratio"] >= 0.04:
        screen_score += 0.22
    if agg["flat_ratio"] >= 0.55:
        screen_score += 0.35
    elif agg["flat_ratio"] >= 0.40:
        screen_score += 0.18
    if agg["noise_score"] <= 3.0:
        screen_score += 0.20

    lowlight_score = 0.0
    if agg["dark_ratio"] >= 0.50 or agg["luma_mean"] <= 62.0:
        lowlight_score += 0.42
    elif agg["dark_ratio"] >= 0.32 or agg["luma_mean"] <= 82.0:
        lowlight_score += 0.22
    if agg["noise_score"] >= 8.5:
        lowlight_score += 0.35
    elif agg["noise_score"] >= 5.5:
        lowlight_score += 0.18
    if (0 < height <= 540) or (0 < bitrate_kbps <= 900):
        lowlight_score += 0.22

    real_score = 0.0
    if agg["flat_ratio"] < 0.32:
        real_score += 0.40
    elif agg["flat_ratio"] < 0.40:
        real_score += 0.18
    if agg["hv_edge_ratio"] < 0.05:
        real_score += 0.25
    if 65.0 <= agg["luma_mean"] <= 205.0 and agg["dark_ratio"] < 0.35:
        real_score += 0.20
    if agg["noise_score"] < 8.5:
        real_score += 0.15

    scores = {
        "anime": round(min(1.0, anime_score), 3),
        "screen": round(min(1.0, screen_score), 3),
        "lowlight_old": round(min(1.0, lowlight_score), 3),
        "real": round(min(1.0, real_score), 3),
    }
    ranked = sorted(scores.items(), key=lambda kv: kv[1], reverse=True)
    top_label, top_score = ranked[0]
    second_score = ranked[1][1]
    margin = round(top_score - second_score, 3)

    # Strict confidence gate: ambiguous or low-confidence falls back to 'general'
    if top_score >= 0.65 and margin >= 0.12:
        return {
            "requested_scene": "auto",
            "detected_scene": top_label,
            "effective_scene": top_label,
            "confidence": top_score,
            "margin": margin,
            "fallback_to_general": False,
            "reason": f"confident_local_match({top_label}:{top_score:.2f},margin:{margin:.2f})",
            "signals": agg,
            "scores": scores,
        }

    return {
        "requested_scene": "auto",
        "detected_scene": "general",
        "effective_scene": "general",
        "confidence": top_score,
        "margin": margin,
        "fallback_to_general": True,
        "reason": f"ambiguous_or_low_confidence(top={top_label}:{top_score:.2f},margin={margin:.2f})->fallback_general",
        "signals": agg,
        "scores": scores,
    }


def recommend_models(
    *,
    scene: str,
    tasks: Sequence[str],
    scale: int = 2,
    quality: str = "balanced",
) -> Dict[str, Any]:
    """Map effective scene + enabled task subset + quality preset into concrete cloud model choices."""
    eff_scene = scene if scene in VALID_SCENES else "general"
    qual = (quality or "balanced").strip().lower()
    if qual not in {"fast", "balanced", "hq"}:
        qual = "balanced"

    plan: Dict[str, Any] = {
        "effective_scene": eff_scene,
        "tasks": list(tasks),
        "scale": int(scale),
        "quality": qual,
        "denoise_model": None,
        "sr_model": None,
        "vfi_model": None,
    }

    if "denoise" in tasks:
        if eff_scene == "screen" or qual == "fast":
            plan["denoise_model"] = "ffmpeg_hqdn3d"
        else:
            plan["denoise_model"] = "scunet_color_real_psnr"

    if "sr" in tasks:
        if eff_scene == "anime":
            plan["sr_model"] = "RealESRGAN_x4plus_anime_6B"
        elif qual == "fast":
            plan["sr_model"] = "realesr-general-x4v3"
        elif int(scale) <= 2 and qual != "hq":
            plan["sr_model"] = "RealESRGAN_x2plus"
        else:
            plan["sr_model"] = "RealESRGAN_x4plus"

    if "vfi" in tasks:
        plan["vfi_model"] = "rife_v4_25"

    return plan


def probe_and_classify(
    video_path: str | Path,
    *,
    tasks_spec: str = "denoise,sr,vfi",
    requested_scene: str = "auto",
    scale: int = 2,
    quality: str = "balanced",
    vfi_mult: int = 2,
    target_fps: Optional[float] = None,
    direct_max_mb: float = 40.0,
    direct_max_sec: float = 45.0,
) -> Dict[str, Any]:
    """Complete local inspection: tasks parsing + ffprobe + scene detection + model recommendation."""
    ffmpeg_bin, ffprobe_bin = find_ffmpeg_binaries()
    tasks = parse_tasks(tasks_spec)
    media = probe_video(video_path, ffprobe_bin=ffprobe_bin)
    scene_info = classify_scene(
        video_path,
        media,
        ffmpeg_bin=ffmpeg_bin,
        requested_scene=requested_scene,
    )
    models = recommend_models(
        scene=scene_info["effective_scene"],
        tasks=tasks,
        scale=scale,
        quality=quality,
    )
    transfer_mode = (
        "direct"
        if media["size_mb"] <= direct_max_mb and media["duration_sec"] <= direct_max_sec
        else "chunked"
    )
    return {
        "ok": True,
        "ffmpeg_bin": ffmpeg_bin,
        "ffprobe_bin": ffprobe_bin,
        "media": media,
        "tasks": tasks,
        "scene": scene_info,
        "models": models,
        "vfi_mult": int(vfi_mult),
        "target_fps": float(target_fps) if target_fps else None,
        "recommended_transfer_mode": transfer_mode,
    }


def _extract_audio_mka(ffmpeg_bin: str, src: Path, audio_out: Path) -> bool:
    cmd = [
        ffmpeg_bin,
        "-y",
        "-v",
        "error",
        "-i",
        str(src),
        "-vn",
        "-c:a",
        "copy",
        str(audio_out),
    ]
    proc = subprocess.run(cmd, capture_output=True, timeout=300)
    if proc.returncode != 0 or not audio_out.is_file() or audio_out.stat().st_size == 0:
        with contextlib.suppress(OSError):
            if audio_out.exists():
                audio_out.unlink()
        return False
    return True


def split_video(
    *,
    video_path: str | Path,
    job_dir: str | Path,
    tasks_spec: str = "denoise,sr,vfi",
    requested_scene: str = "auto",
    scale: int = 2,
    quality: str = "balanced",
    vfi_mult: int = 2,
    target_fps: Optional[float] = None,
    chunk_sec: float = 20.0,
    direct_max_mb: float = 40.0,
    direct_max_sec: float = 45.0,
    force_chunk: bool = False,
    resume: bool = False,
) -> Dict[str, Any]:
    """Prepare job manifest and either direct input descriptor or lossless-near FFmpeg chunks."""
    src = Path(video_path).resolve()
    jdir = Path(job_dir).resolve()
    jdir.mkdir(parents=True, exist_ok=True)
    manifest_path = jdir / "manifest.json"

    probe = probe_and_classify(
        src,
        tasks_spec=tasks_spec,
        requested_scene=requested_scene,
        scale=scale,
        quality=quality,
        vfi_mult=vfi_mult,
        target_fps=target_fps,
        direct_max_mb=direct_max_mb,
        direct_max_sec=direct_max_sec,
    )
    ffmpeg_bin = probe["ffmpeg_bin"]
    media = probe["media"]
    tasks = probe["tasks"]
    models = probe["models"]
    transfer_mode = "chunked" if force_chunk else probe["recommended_transfer_mode"]

    if resume and manifest_path.exists():
        existing = _read_json_guarded(manifest_path)
        same_source = (
            isinstance(existing, dict)
            and existing.get("source", {}).get("size_bytes") == media["size_bytes"]
            and existing.get("source", {}).get("mtime_ns") == media["mtime_ns"]
            and existing.get("tasks") == tasks
            and existing.get("models") == models
        )
        if same_source and isinstance(existing.get("chunks"), list) and existing["chunks"]:
            all_inputs_exist = all(Path(c["local_in"]).is_file() for c in existing["chunks"])
            if all_inputs_exist:
                return {
                    "ok": True,
                    "resumed": True,
                    "manifest_path": str(manifest_path),
                    "manifest": existing,
                }

    chunks_dir = jdir / "chunks"
    outputs_dir = jdir / "outputs"
    chunks_dir.mkdir(parents=True, exist_ok=True)
    outputs_dir.mkdir(parents=True, exist_ok=True)

    audio_path: Optional[Path] = None
    if media["has_audio"]:
        cand_audio = jdir / "source_audio.mka"
        if _extract_audio_mka(ffmpeg_bin, src, cand_audio):
            audio_path = cand_audio

    chunk_entries: List[Dict[str, Any]] = []
    if transfer_mode == "direct":
        chunk_entries.append(
            {
                "index": 0,
                "chunk_id": "chunk_0000",
                "local_in": str(src),
                "remote_in": f"content/video_in/{jdir.name}/chunk_0000{src.suffix or '.mp4'}",
                "remote_out": f"content/video_out/{jdir.name}/chunk_0000.mp4",
                "local_out": str(outputs_dir / "chunk_0000.mp4"),
                "status": "pending",
                "account": None,
                "gpu": None,
                "error": None,
            }
        )
    else:
        for old in chunks_dir.glob("chunk_*.mp4"):
            with contextlib.suppress(OSError):
                old.unlink()
        seg_pattern = str(chunks_dir / "chunk_%04d.mp4")
        seg_sec = max(0.2, float(chunk_sec))
        cmd = [
            ffmpeg_bin,
            "-y",
            "-v",
            "error",
            "-i",
            str(src),
            "-an",
            "-c:v",
            "libx264",
            "-crf",
            "14",
            "-preset",
            "veryfast",
            "-pix_fmt",
            "yuv420p",
            "-force_key_frames",
            f"expr:gte(t,n_forced*{seg_sec:.3f})",
            "-f",
            "segment",
            "-segment_time",
            f"{seg_sec:.3f}",
            "-reset_timestamps",
            "1",
            seg_pattern,
        ]
        proc = subprocess.run(cmd, capture_output=True, timeout=900)
        if proc.returncode != 0:
            raise RuntimeError(f"ffmpeg chunk split failed:\n{_safe_decode(proc.stderr)}")

        chunk_files = sorted(chunks_dir.glob("chunk_*.mp4"))
        if not chunk_files:
            raise RuntimeError("ffmpeg chunk split produced zero chunk files.")

        for idx, cpath in enumerate(chunk_files):
            cid = f"chunk_{idx:04d}"
            chunk_entries.append(
                {
                    "index": idx,
                    "chunk_id": cid,
                    "local_in": str(cpath.resolve()),
                    "remote_in": f"content/video_in/{jdir.name}/{cpath.name}",
                    "remote_out": f"content/video_out/{jdir.name}/{cid}.mp4",
                    "local_out": str((outputs_dir / f"{cid}.mp4").resolve()),
                    "status": "pending",
                    "account": None,
                    "gpu": None,
                    "error": None,
                }
            )

    manifest: Dict[str, Any] = {
        "version": 1,
        "job_id": jdir.name,
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "transfer_mode": transfer_mode,
        "source": media,
        "audio_file": str(audio_path) if audio_path else None,
        "tasks": tasks,
        "scene": probe["scene"],
        "models": models,
        "params": {
            "scale": int(scale),
            "quality": quality,
            "vfi_mult": int(vfi_mult),
            "target_fps": float(target_fps) if target_fps else None,
            "chunk_sec": float(chunk_sec),
        },
        "chunks": chunk_entries,
    }
    _atomic_write_json(manifest_path, manifest)

    return {
        "ok": True,
        "resumed": False,
        "manifest_path": str(manifest_path),
        "manifest": manifest,
    }


def _has_active_gpu_cooldown(acc: Dict[str, Any], now_epoch: Optional[float] = None) -> bool:
    cooldowns = acc.get("cooldowns")
    if not isinstance(cooldowns, dict):
        return False
    gpu_exp = cooldowns.get("GPU")
    if not gpu_exp or not isinstance(gpu_exp, str):
        return False
    now_ts = now_epoch if now_epoch is not None else time.time()
    try:
        from datetime import datetime, timezone

        dt = datetime.fromisoformat(gpu_exp.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp() > now_ts
    except ValueError:
        return False


def plan_shards(
    manifest_path: str | Path,
    accounts_payload: Dict[str, Any],
    *,
    prefer_a100: bool = False,
    include_failed: bool = True,
    low_ccu_threshold: float = 15.0,
    allow_low_ccu: bool = False,
) -> Dict[str, Any]:
    """Dynamically assign pending chunks across currently bound eligible Colab accounts."""
    mpath = Path(manifest_path).resolve()
    manifest = _read_json_guarded(mpath)
    chunks = manifest.get("chunks") if isinstance(manifest.get("chunks"), list) else []

    target_statuses = {"pending", "failed"} if include_failed else {"pending"}
    pending_chunks = [c for c in chunks if c.get("status") in target_statuses]

    raw_accounts = accounts_payload.get("accounts") if isinstance(accounts_payload, dict) else None
    if not isinstance(raw_accounts, list):
        raise ValueError("accounts_payload must contain an 'accounts' list (from colab_list_accounts).")

    eligible: List[Dict[str, Any]] = []
    skipped: List[Dict[str, Any]] = []
    warnings: List[str] = []
    for acc in raw_accounts:
        if not isinstance(acc, dict):
            continue
        name = str(acc.get("account") or "").strip()
        if not name:
            continue
        if not acc.get("has_token"):
            skipped.append({"account": name, "reason": "missing_token"})
            continue
        if _has_active_gpu_cooldown(acc):
            skipped.append({"account": name, "reason": "gpu_cooldown"})
            continue

        tier = str(acc.get("tier") or "free").lower()
        ccu = float(acc.get("ccu_balance") or 0.0)
        is_pro = tier == "pro" and ccu > 0.0
        is_low_ccu = is_pro and ccu < low_ccu_threshold
        if is_low_ccu:
            warnings.append(
                f"Pro account '{name}' CCU ({ccu:.2f}) is below safety threshold ({low_ccu_threshold:.1f})."
            )
            if not allow_low_ccu and prefer_a100:
                warnings.append(
                    f"Downgraded '{name}' from A100 to L4 due to low CCU balance."
                )

        if is_pro:
            gpu = "A100" if (prefer_a100 and (allow_low_ccu or not is_low_ccu)) else "L4"
            weight = 1 if is_low_ccu else (3 if gpu == "A100" else 2)
        else:
            gpu = "T4"
            weight = 1

        eligible.append(
            {
                "account": name,
                "tier": "pro" if is_pro else "free",
                "ccu_balance": ccu,
                "low_ccu": is_low_ccu,
                "gpu": gpu,
                "weight": weight,
                "is_default": bool(acc.get("is_default")),
                "session_name": "video-task",
                "chunks": [],
            }
        )

    if not eligible:
        raise RuntimeError(f"No eligible Colab accounts available (skipped={skipped}).")

    # Prioritize healthy-CCU Pro -> low-CCU Pro -> Free
    eligible.sort(
        key=lambda a: (
            0 if (a["tier"] == "pro" and not a["low_ccu"]) else (1 if a["tier"] == "pro" else 2),
            -a["ccu_balance"],
            0 if a["is_default"] else 1,
            a["account"],
        )
    )

    # Weighted round-robin ring so Pro cards receive proportionally more chunks
    ring: List[Dict[str, Any]] = []
    max_w = max(a["weight"] for a in eligible)
    for round_idx in range(max_w):
        for acc in eligible:
            if round_idx < acc["weight"]:
                ring.append(acc)

    for idx, chunk in enumerate(pending_chunks):
        slot = ring[idx % len(ring)]
        slot["chunks"].append(
            {
                "index": chunk["index"],
                "chunk_id": chunk["chunk_id"],
                "local_in": chunk["local_in"],
                "remote_in": chunk["remote_in"],
                "remote_out": chunk["remote_out"],
                "local_out": chunk["local_out"],
            }
        )

    active_assignments = [
        {
            "account": a["account"],
            "tier": a["tier"],
            "ccu_balance": a["ccu_balance"],
            "gpu": a["gpu"],
            "weight": a["weight"],
            "session_name": a["session_name"],
            "chunk_count": len(a["chunks"]),
            "chunks": a["chunks"],
        }
        for a in eligible
        if a["chunks"]
    ]

    return {
        "ok": True,
        "manifest_path": str(mpath),
        "pending_chunks": len(pending_chunks),
        "eligible_accounts": len(eligible),
        "skipped_accounts": skipped,
        "warnings": warnings,
        "teardown_policy": {
            "immediate_stop_accounts": [a["account"] for a in active_assignments if a["tier"] == "pro"],
            "optional_keep_accounts": [a["account"] for a in active_assignments if a["tier"] == "free"],
        },
        "assignments": active_assignments,
    }


def update_chunk_status(
    manifest_path: str | Path,
    *,
    chunk_id: str,
    status: str,
    account: Optional[str] = None,
    gpu: Optional[str] = None,
    local_out: Optional[str] = None,
    error: Optional[str] = None,
    meta: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Atomically update one chunk's execution status inside manifest.json."""
    if status not in VALID_CHUNK_STATUSES:
        raise ValueError(f"Invalid chunk status {status!r}. Expected one of {VALID_CHUNK_STATUSES}.")

    mpath = Path(manifest_path).resolve()
    manifest = _read_json_guarded(mpath)
    chunks = manifest.get("chunks") if isinstance(manifest.get("chunks"), list) else []

    target = next((c for c in chunks if c.get("chunk_id") == chunk_id), None)
    if target is None:
        raise KeyError(f"Chunk {chunk_id!r} not found in {mpath}")

    target["status"] = status
    if account is not None:
        target["account"] = account
    if gpu is not None:
        target["gpu"] = gpu
    if local_out is not None:
        target["local_out"] = str(Path(local_out).resolve())
    if error is not None:
        target["error"] = error
    elif status == "done":
        target["error"] = None
    if meta is not None:
        target["meta"] = meta
    target["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    _atomic_write_json(mpath, manifest)
    return {"ok": True, "chunk": target}


def merge_video(
    manifest_path: str | Path,
    *,
    output_path: Optional[str | Path] = None,
) -> Dict[str, Any]:
    """Concatenate enhanced chunks and remux original audio (with AAC fallback) + emit reports."""
    mpath = Path(manifest_path).resolve()
    manifest = _read_json_guarded(mpath)
    ffmpeg_bin, ffprobe_bin = find_ffmpeg_binaries()

    chunks = sorted(manifest.get("chunks") or [], key=lambda c: int(c["index"]))
    if not chunks:
        raise ValueError("Manifest contains no chunks to merge.")

    incomplete = [c["chunk_id"] for c in chunks if c.get("status") != "done"]
    if incomplete:
        raise RuntimeError(f"Cannot merge while chunks are incomplete: {incomplete}")

    chunk_outs: List[Path] = []
    for c in chunks:
        p = Path(c["local_out"]).resolve()
        if not p.is_file() or p.stat().st_size == 0:
            raise FileNotFoundError(f"Missing enhanced chunk output for {c['chunk_id']}: {p}")
        chunk_outs.append(p)

    jdir = mpath.parent
    src_name = Path(manifest["source"]["filename"]).stem
    tasks_tag = "_".join(manifest.get("tasks") or ["enhanced"])
    final_out = (
        Path(output_path).resolve()
        if output_path
        else (jdir / f"{src_name}.{tasks_tag}.mp4").resolve()
    )
    final_out.parent.mkdir(parents=True, exist_ok=True)

    concat_list = jdir / "concat_list.txt"
    concat_lines = []
    for p in chunk_outs:
        escaped = str(p).replace("'", "'\\''")
        concat_lines.append(f"file '{escaped}'")
    _atomic_write_text(concat_list, "\n".join(concat_lines) + "\n")

    audio_file = manifest.get("audio_file")
    has_audio_file = bool(audio_file and Path(audio_file).is_file() and Path(audio_file).stat().st_size > 0)

    tmp_out = final_out.with_name(f".{final_out.stem}.tmp{final_out.suffix or '.mp4'}")
    audio_mode = "none"

    try:
        if len(chunk_outs) == 1 and not has_audio_file:
            shutil.copy2(chunk_outs[0], tmp_out)
        elif len(chunk_outs) == 1 and has_audio_file:
            # Direct/single chunk: map enhanced video + original audio
            cmd_copy = [
                ffmpeg_bin,
                "-y",
                "-v",
                "error",
                "-i",
                str(chunk_outs[0]),
                "-i",
                str(audio_file),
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
                str(tmp_out),
            ]
            proc = subprocess.run(cmd_copy, capture_output=True, timeout=900)
            if proc.returncode == 0:
                audio_mode = "copy"
            else:
                cmd_aac = [
                    ffmpeg_bin,
                    "-y",
                    "-v",
                    "error",
                    "-i",
                    str(chunk_outs[0]),
                    "-i",
                    str(audio_file),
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
                    str(tmp_out),
                ]
                proc2 = subprocess.run(cmd_aac, capture_output=True, timeout=900)
                if proc2.returncode != 0:
                    raise RuntimeError(f"ffmpeg audio mux failed:\n{_safe_decode(proc2.stderr)}")
                audio_mode = "aac_192k"
        elif has_audio_file:
            cmd_copy = [
                ffmpeg_bin,
                "-y",
                "-v",
                "error",
                "-f",
                "concat",
                "-safe",
                "0",
                "-i",
                str(concat_list),
                "-i",
                str(audio_file),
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
                str(tmp_out),
            ]
            proc = subprocess.run(cmd_copy, capture_output=True, timeout=900)
            if proc.returncode == 0:
                audio_mode = "copy"
            else:
                cmd_aac = [
                    ffmpeg_bin,
                    "-y",
                    "-v",
                    "error",
                    "-f",
                    "concat",
                    "-safe",
                    "0",
                    "-i",
                    str(concat_list),
                    "-i",
                    str(audio_file),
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
                    str(tmp_out),
                ]
                proc2 = subprocess.run(cmd_aac, capture_output=True, timeout=900)
                if proc2.returncode != 0:
                    raise RuntimeError(f"ffmpeg concat+mux failed:\n{_safe_decode(proc2.stderr)}")
                audio_mode = "aac_192k"
        else:
            cmd_concat = [
                ffmpeg_bin,
                "-y",
                "-v",
                "error",
                "-f",
                "concat",
                "-safe",
                "0",
                "-i",
                str(concat_list),
                "-an",
                "-c:v",
                "copy",
                "-movflags",
                "+faststart",
                str(tmp_out),
            ]
            proc = subprocess.run(cmd_concat, capture_output=True, timeout=900)
            if proc.returncode != 0:
                raise RuntimeError(f"ffmpeg concat failed:\n{_safe_decode(proc.stderr)}")

        os.replace(tmp_out, final_out)
    finally:
        with contextlib.suppress(OSError):
            if tmp_out.exists():
                tmp_out.unlink()

    out_media = probe_video(final_out, ffprobe_bin=ffprobe_bin)
    planned_models = manifest.get("models") if isinstance(manifest.get("models"), dict) else {}
    actual_models: Optional[Dict[str, Any]] = None
    encoders_used: List[str] = []
    for c in chunks:
        cmeta = c.get("meta") if isinstance(c.get("meta"), dict) else {}
        if isinstance(cmeta.get("models"), dict) and actual_models is None:
            actual_models = cmeta["models"]
        enc = cmeta.get("encoder_used")
        if enc and str(enc) not in encoders_used:
            encoders_used.append(str(enc))
    effective_models = actual_models or planned_models

    report_payload = {
        "ok": True,
        "job_id": manifest.get("job_id"),
        "output_path": str(final_out),
        "transfer_mode": manifest.get("transfer_mode"),
        "tasks": manifest.get("tasks"),
        "scene": manifest.get("scene"),
        "models": effective_models,
        "planned_models": planned_models,
        "encoders_used": encoders_used,
        "audio_mux_mode": audio_mode,
        "chunk_count": len(chunks),
        "accounts_used": sorted({str(c.get("account")) for c in chunks if c.get("account")}),
        "source_media": manifest.get("source"),
        "output_media": out_media,
    }

    report_json_path = jdir / "report.json"
    report_md_path = jdir / "report.md"
    _atomic_write_json(report_json_path, report_payload)

    src_m = manifest["source"]
    md_lines = [
        "# Colab 视频增强处理报告",
        "",
        f"- **任务组合**：`{', '.join(manifest.get('tasks') or [])}`",
        f"- **本地场景识别**：`{manifest['scene']['effective_scene']}` "
        f"(fallback_to_general={manifest['scene'].get('fallback_to_general')}, "
        f"reason=`{manifest['scene'].get('reason')}`)",
        f"- **实际模型映射**：denoise=`{effective_models.get('denoise_model')}`, "
        f"sr=`{effective_models.get('sr_model')}`, vfi=`{effective_models.get('vfi_model')}`"
        + (f" | **编码器**：`{', '.join(encoders_used)}`" if encoders_used else ""),
        f"- **传输模式**：`{manifest.get('transfer_mode')}` ({len(chunks)} chunks) | "
        f"**参与账号**：`{', '.join(report_payload['accounts_used']) or 'N/A'}`",
        f"- **输入规格**：{src_m['width']}x{src_m['height']} @ {src_m['fps']}fps ({src_m['duration_sec']}s, {src_m['size_mb']} MB)",
        f"- **输出规格**：{out_media['width']}x{out_media['height']} @ {out_media['fps']}fps "
        f"({out_media['duration_sec']}s, {out_media['size_mb']} MB, audio=`{audio_mode}`)",
        f"- **最终文件**：`{final_out}`",
        "",
    ]
    _atomic_write_text(report_md_path, "\n".join(md_lines))

    report_payload["report_json"] = str(report_json_path)
    report_payload["report_md"] = str(report_md_path)
    return report_payload


def _build_cli() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Local video helper for /colab-video")
    sub = parser.add_subparsers(dest="command", required=True)

    p_probe = sub.add_parser("probe", help="Probe video metadata, classify scene, and recommend models")
    p_probe.add_argument("video", help="Path to local video file")
    p_probe.add_argument("--tasks", default="denoise,sr,vfi", help="Comma-separated tasks: denoise,sr,vfi or all")
    p_probe.add_argument("--scene", default="auto", help="auto|anime|real|lowlight_old|screen|general")
    p_probe.add_argument("--scale", type=int, default=2, help="Target SR upscale factor (2 or 4)")
    p_probe.add_argument("--quality", default="balanced", help="fast|balanced|hq")
    p_probe.add_argument("--vfi-mult", type=int, default=2, help="VFI multiplier when target-fps unset")
    p_probe.add_argument("--target-fps", type=float, default=None, help="Optional target FPS for VFI")

    p_split = sub.add_parser("split", help="Create job manifest and direct/chunked input segments")
    p_split.add_argument("video", help="Path to local video file")
    p_split.add_argument("--job-dir", required=True, help="Local job working directory")
    p_split.add_argument("--tasks", default="denoise,sr,vfi")
    p_split.add_argument("--scene", default="auto")
    p_split.add_argument("--scale", type=int, default=2)
    p_split.add_argument("--quality", default="balanced")
    p_split.add_argument("--vfi-mult", type=int, default=2)
    p_split.add_argument("--target-fps", type=float, default=None)
    p_split.add_argument("--chunk-sec", type=float, default=20.0)
    p_split.add_argument("--direct-max-mb", type=float, default=40.0)
    p_split.add_argument("--direct-max-sec", type=float, default=45.0)
    p_split.add_argument("--force-chunk", action="store_true")
    p_split.add_argument("--resume", action="store_true")

    p_plan = sub.add_parser("plan-shards", help="Plan dynamic multi-account chunk assignments")
    p_plan.add_argument("--manifest", required=True, help="Path to manifest.json")
    p_plan.add_argument("--accounts-json", required=True, help="Path to JSON from colab_list_accounts")
    p_plan.add_argument("--prefer-a100", action="store_true")
    p_plan.add_argument("--low-ccu-threshold", type=float, default=15.0)
    p_plan.add_argument("--allow-low-ccu", action="store_true")

    p_upd = sub.add_parser("update-chunk", help="Update a chunk status in manifest.json")
    p_upd.add_argument("--manifest", required=True)
    p_upd.add_argument("--chunk-id", required=True)
    p_upd.add_argument("--status", required=True, choices=VALID_CHUNK_STATUSES)
    p_upd.add_argument("--account", default=None)
    p_upd.add_argument("--gpu", default=None)
    p_upd.add_argument("--local-out", default=None)
    p_upd.add_argument("--error", default=None)
    p_upd.add_argument("--meta-json", default=None, help="Optional JSON string or file path with actual cloud run metadata")

    p_merge = sub.add_parser("merge", help="Concatenate enhanced chunks and remux source audio")
    p_merge.add_argument("--manifest", required=True)
    p_merge.add_argument("--output", default=None)

    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_cli()
    args = parser.parse_args(argv)
    if args.command == "probe":
        res = probe_and_classify(
            args.video,
            tasks_spec=args.tasks,
            requested_scene=args.scene,
            scale=args.scale,
            quality=args.quality,
            vfi_mult=args.vfi_mult,
            target_fps=args.target_fps,
        )
    elif args.command == "split":
        res = split_video(
            video_path=args.video,
            job_dir=args.job_dir,
            tasks_spec=args.tasks,
            requested_scene=args.scene,
            scale=args.scale,
            quality=args.quality,
            vfi_mult=args.vfi_mult,
            target_fps=args.target_fps,
            chunk_sec=args.chunk_sec,
            direct_max_mb=args.direct_max_mb,
            direct_max_sec=args.direct_max_sec,
            force_chunk=args.force_chunk,
            resume=args.resume,
        )
    elif args.command == "plan-shards":
        accounts_payload = _read_json_guarded(Path(args.accounts_json).resolve())
        res = plan_shards(
            args.manifest,
            accounts_payload,
            prefer_a100=args.prefer_a100,
            low_ccu_threshold=args.low_ccu_threshold,
            allow_low_ccu=args.allow_low_ccu,
        )
    elif args.command == "update-chunk":
        parsed_meta: Optional[Dict[str, Any]] = None
        if args.meta_json:
            raw_mj = str(args.meta_json).strip()
            if raw_mj.startswith("{"):
                parsed_meta = json.loads(raw_mj)
            else:
                parsed_meta = _read_json_guarded(Path(raw_mj).resolve())
        res = update_chunk_status(
            args.manifest,
            chunk_id=args.chunk_id,
            status=args.status,
            account=args.account,
            gpu=args.gpu,
            local_out=args.local_out,
            error=args.error,
            meta=parsed_meta,
        )
    elif args.command == "merge":
        res = merge_video(args.manifest, output_path=args.output)
    else:  # pragma: no cover
        parser.error(f"Unknown command: {args.command}")
        return 2

    print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
