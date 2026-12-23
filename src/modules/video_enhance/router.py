"""Pluggable FastAPI router for /api/video-enhance and unified /api/jobs controls."""

from __future__ import annotations

import contextlib
import json
import mimetypes
import os
import re
import shutil
import subprocess
import time
import uuid
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Sequence

from fastapi import APIRouter, File, HTTPException, Query, Request, Response, UploadFile
from fastapi.responses import JSONResponse, StreamingResponse

try:
    from ...core.runtime_pool import AccountConflictError, VALID_PRO_GPUS, WAIT_POLICY_MAP
    from ...core.storage_utils import find_ffmpeg_binaries, safe_decode, sanitize_filename
    from .engine_bridge import EngineBridge
    from .job_manager import VideoEnhanceJobManager
except (ImportError, ValueError):
    from core.runtime_pool import AccountConflictError, VALID_PRO_GPUS, WAIT_POLICY_MAP  # type: ignore
    from core.storage_utils import find_ffmpeg_binaries, safe_decode, sanitize_filename  # type: ignore
    from modules.video_enhance.engine_bridge import EngineBridge  # type: ignore
    from modules.video_enhance.job_manager import VideoEnhanceJobManager  # type: ignore

CREATE_NO_WINDOW = 0x08000000 if os.name == "nt" else 0
_STREAM_CHUNK_BYTES = 512 * 1024


def _iter_file_range(path: Path, start: int, length: int) -> Iterator[bytes]:
    remaining = length
    with open(path, "rb") as fh:
        fh.seek(start)
        while remaining > 0:
            chunk = fh.read(min(_STREAM_CHUNK_BYTES, remaining))
            if not chunk:
                break
            remaining -= len(chunk)
            yield chunk


def serve_file_with_range(request: Request, target: Path, *, download: bool = False) -> Response:
    """Serve media file with proper HTTP 206 Partial Content Range support and deterministic file closure."""
    if not target.is_file():
        raise HTTPException(status_code=404, detail="文件不存在")
    size = target.stat().st_size
    media_type, _ = mimetypes.guess_type(str(target))
    ctype = media_type or "video/mp4"
    range_header = (request.headers.get("range") or "").strip()

    base_headers: Dict[str, str] = {
        "Accept-Ranges": "bytes",
        "Cache-Control": "no-store, max-age=0",
    }
    if download:
        base_headers["Content-Disposition"] = f'attachment; filename="{sanitize_filename(target.name)}"'

    if range_header and size > 0:
        m = re.fullmatch(r"bytes=(\d*)-(\d*)", range_header)
        if not m:
            raise HTTPException(status_code=416, detail="Invalid Range header")
        s_raw, e_raw = m.group(1), m.group(2)
        if s_raw == "" and e_raw == "":
            raise HTTPException(status_code=416, detail="Invalid Range bounds")
        if s_raw == "":
            suffix = int(e_raw)
            start = max(0, size - suffix)
            end = size - 1
        else:
            start = int(s_raw)
            end = int(e_raw) if e_raw else (size - 1)
        if start >= size or start > end:
            return Response(status_code=416, headers={"Content-Range": f"bytes */{size}"})
        end = min(end, size - 1)
        length = (end - start) + 1
        headers = {
            **base_headers,
            "Content-Range": f"bytes {start}-{end}/{size}",
            "Content-Length": str(length),
        }
        return StreamingResponse(
            _iter_file_range(target, start, length),
            status_code=206,
            media_type=ctype,
            headers=headers,
        )

    headers = {**base_headers, "Content-Length": str(size)}
    return StreamingResponse(
        _iter_file_range(target, 0, size),
        status_code=200,
        media_type=ctype,
        headers=headers,
    )


def _conflict_response(exc: AccountConflictError) -> JSONResponse:
    confs = exc.conflicts or []
    has_overlap = any(c.get("account_overlap", True) for c in confs)
    has_local_overlap = any(c.get("account_overlap", True) and c.get("kind") == "local_job" for c in confs)
    has_remote_overlap = any(c.get("account_overlap", True) and c.get("kind") == "remote_runtime" for c in confs)
    return JSONResponse(
        status_code=409,
        content={
            "ok": False,
            "code": "ACCOUNT_BUSY",
            "detail": str(exc),
            "conflicts": confs,
            "has_account_overlap": has_overlap,
            "can_parallel_after_remote_stop": (not has_local_overlap) and has_remote_overlap,
        },
    )


def _expand_and_probe_paths(
    engine: EngineBridge,
    staging_root: Path,
    paths: Sequence[Path],
    *,
    tasks_spec: str,
    requested_scene: str,
    scale: int,
    quality: str,
    vfi_mult: int,
    target_fps: Optional[float],
) -> List[Dict[str, Any]]:
    results: List[Dict[str, Any]] = []
    expanded: List[Path] = []
    for p in paths:
        rp = Path(p).resolve()
        if not rp.is_file():
            continue
        if rp.suffix.lower() == ".zip":
            ext_dir = staging_root / f"zip_{uuid.uuid4().hex[:8]}"
            expanded.extend(engine.extract_zip_safely(rp, ext_dir))
        else:
            expanded.append(rp)

    for vid in expanded:
        info = engine.probe_and_classify(
            vid,
            tasks_spec=tasks_spec,
            requested_scene=requested_scene,
            scale=scale,
            quality=quality,
            vfi_mult=vfi_mult,
            target_fps=target_fps,
        )
        results.append({
            "filename": vid.name,
            "path": str(vid),
            "media": info["media"],
            "scene": info["scene"],
            "models": info["models"],
            "tasks": info["tasks"],
            "recommended_transfer_mode": info["recommended_transfer_mode"],
        })
    return results


def _cleanup_stale_staging_dirs(job_mgr: VideoEnhanceJobManager, staging_root: Path, max_age_sec: float = 86400.0) -> int:
    referenced: set[Path] = set()
    for j in job_mgr.list_jobs(limit=500):
        for it in (j.get("items") or []):
            sp = str(it.get("source_path") or "").strip()
            if sp:
                with contextlib.suppress(Exception):
                    referenced.add(Path(sp).resolve())
    cutoff = time.time() - max_age_sec
    removed = 0
    if not staging_root.is_dir():
        return 0
    for entry in list(staging_root.iterdir()):
        if not entry.is_dir():
            continue
        with contextlib.suppress(OSError):
            if entry.stat().st_mtime > cutoff:
                continue
            res_dir = entry.resolve()
            if not res_dir.is_relative_to(staging_root):
                continue
            if any(ref.is_relative_to(res_dir) for ref in referenced):
                continue
            shutil.rmtree(res_dir, ignore_errors=True)
            removed += 1
    return removed


def create_video_enhance_router(
    *,
    job_mgr: VideoEnhanceJobManager,
    engine: EngineBridge,
    data_dir: Path,
    cfg: Dict[str, Any],
) -> APIRouter:
    """Create unified APIRouter with namespaced /api/video-enhance routes and /api/jobs endpoints."""
    router = APIRouter()
    staging_root = (data_dir / "staging").resolve()
    staging_root.mkdir(parents=True, exist_ok=True)
    picker_ps1 = Path(__file__).resolve().parent / "pick_files.ps1"

    def _expand_and_probe(
        paths: Sequence[Path],
        *,
        tasks_spec: str,
        requested_scene: str,
        scale: int,
        quality: str,
        vfi_mult: int,
        target_fps: Optional[float],
    ) -> List[Dict[str, Any]]:
        return _expand_and_probe_paths(
            engine,
            staging_root,
            paths,
            tasks_spec=tasks_spec,
            requested_scene=requested_scene,
            scale=scale,
            quality=quality,
            vfi_mult=vfi_mult,
            target_fps=target_fps,
        )

    @router.get("/api/video-enhance/catalog")
    def api_ve_catalog():
        meta = engine.load_cloud_engine_meta()
        return {
            "ok": True,
            "engine": engine.health_check(),
            "ffmpeg": find_ffmpeg_binaries(),
            "tasks": [
                {"key": "denoise", "label": "降噪 (Denoise)", "desc": "SCUNet 深度降噪 / FFmpeg 快速去噪"},
                {"key": "sr", "label": "超分 (Super-Resolution)", "desc": "RealESRGAN 2x / 4x（支持动漫与实拍自适应）"},
                {"key": "vfi", "label": "补帧 (Frame Interpolation)", "desc": "Practical-RIFE v4.25 转场感知补帧至 60fps"},
            ],
            "scenes": [
                {"key": "auto", "label": "自动侦测 (推荐)"},
                {"key": "real", "label": "实拍/写实 (Real)"},
                {"key": "anime", "label": "二次元/动漫 (Anime)"},
                {"key": "lowlight_old", "label": "夜景/老片噪点 (Lowlight)"},
                {"key": "screen", "label": "录屏/PPT文字 (Screen)"},
                {"key": "general", "label": "通用混剪 (General)"},
            ],
            "qualities": [
                {"key": "fast", "label": "极速预览", "desc": "轻量去噪 + General x4v3，最快验证效果"},
                {"key": "balanced", "label": "均衡画质（推荐）", "desc": "按场景匹配 SCUNet + x2plus/Anime6B + RIFE"},
                {"key": "hq", "label": "高精细画质", "desc": "SCUNet + RealESRGAN x4plus + RIFE 精修"},
            ],
            "sr_models": meta.get("sr_models", {}),
            "valid_pro_gpus": list(VALID_PRO_GPUS),
            "wait_policies": WAIT_POLICY_MAP,
            "defaults": {
                "tasks": ["denoise", "sr", "vfi"],
                "scene": "auto",
                "quality": "balanced",
                "scale": 2,
                "vfi_mult": 2,
                "target_fps": 60,
                "codec": "h264",
                "crf": 18,
                "chunk_sec": float(cfg.get("chunk_sec", 10.0)),
            },
        }

    @router.post("/api/video-enhance/pick-local")
    def api_ve_pick_local():
        if os.name != "nt" or not picker_ps1.is_file():
            return {"ok": False, "unsupported": True, "paths": []}
        try:
            proc = subprocess.run(
                [
                    "powershell.exe",
                    "-NoProfile",
                    "-STA",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-File",
                    str(picker_ps1),
                ],
                capture_output=True,
                timeout=120,
                creationflags=CREATE_NO_WINDOW,
            )
            stdout_s = safe_decode(proc.stdout).strip()
            for line in reversed(stdout_s.splitlines()):
                line_s = line.strip()
                if line_s.startswith("{") and line_s.endswith("}"):
                    parsed = json.loads(line_s)
                    return parsed
            return {"ok": False, "cancelled": True, "paths": []}
        except Exception as exc:
            raise HTTPException(status_code=500, detail=f"打开文件选择器失败: {exc}") from exc

    @router.post("/api/video-enhance/probe-local")
    def api_ve_probe_local(payload: Dict[str, Any]):
        raw_paths = payload.get("paths") or []
        if isinstance(raw_paths, str):
            raw_paths = [raw_paths]
        if not raw_paths:
            raise HTTPException(status_code=400, detail="请提供至少 1 个本地文件路径")
        path_objs = [Path(str(p).strip()) for p in raw_paths if str(p).strip()]
        missing = [str(p) for p in path_objs if not p.is_file()]
        if missing:
            raise HTTPException(status_code=404, detail=f"以下文件不存在: {', '.join(missing[:3])}")
        try:
            items = _expand_and_probe(
                path_objs,
                tasks_spec=str(payload.get("tasks") or "denoise,sr,vfi"),
                requested_scene=str(payload.get("scene") or "auto"),
                scale=int(payload.get("scale") or 2),
                quality=str(payload.get("quality") or "balanced"),
                vfi_mult=int(payload.get("vfi_mult") or 2),
                target_fps=float(payload["target_fps"]) if payload.get("target_fps") else 60.0,
            )
            return {"ok": True, "items": items}
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @router.post("/api/video-enhance/upload")
    async def api_ve_upload(files: List[UploadFile] = File(...)):
        if not files:
            raise HTTPException(status_code=400, detail="请选择至少 1 个文件")
        batch_dir = staging_root / f"up_{uuid.uuid4().hex[:8]}"
        batch_dir.mkdir(parents=True, exist_ok=True)
        saved_paths: List[Path] = []
        max_bytes = int(cfg.get("max_upload_mb", 2048)) * 1024 * 1024

        for uf in files:
            fname = sanitize_filename(uf.filename or "upload.mp4")
            dst = (batch_dir / fname).resolve()
            if not dst.is_relative_to(batch_dir):
                raise HTTPException(status_code=400, detail="非法文件名")
            written = 0
            try:
                with open(dst, "wb") as out_fh:
                    while True:
                        chunk = await uf.read(1024 * 1024)
                        if not chunk:
                            break
                        written += len(chunk)
                        if written > max_bytes:
                            raise HTTPException(status_code=413, detail=f"文件超过大小限制 ({cfg.get('max_upload_mb', 2048)} MB)")
                        out_fh.write(chunk)
            except Exception:
                with contextlib.suppress(OSError):
                    if dst.exists():
                        dst.unlink()
                with contextlib.suppress(OSError):
                    if batch_dir.exists() and not any(batch_dir.iterdir()):
                        batch_dir.rmdir()
                raise
            saved_paths.append(dst)

        try:
            items = _expand_and_probe(
                saved_paths,
                tasks_spec="denoise,sr,vfi",
                requested_scene="auto",
                scale=2,
                quality="balanced",
                vfi_mult=2,
                target_fps=60.0,
            )
            return {"ok": True, "staging_id": batch_dir.name, "items": items}
        except Exception as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @router.get("/api/video-enhance/stream/{job_id}/{item_idx}/{role}")
    def api_ve_stream_video(request: Request, job_id: str, item_idx: int, role: str, download: bool = Query(default=False)):
        role_c = role.strip().lower()
        if role_c not in {"source", "output"}:
            raise HTTPException(status_code=400, detail="role 仅支持 source 或 output")
        if role_c == "source":
            target = job_mgr.resolve_job_file(job_id, "source", str(item_idx))
        else:
            job = job_mgr.get_job(job_id) or {}
            items = job.get("items") or []
            if not (0 <= item_idx < len(items)) or not items[item_idx].get("output_file"):
                raise HTTPException(status_code=404, detail="成品视频尚未生成")
            target = job_mgr.resolve_job_file(job_id, "output", str(items[item_idx]["output_file"]))
        if target is None:
            raise HTTPException(status_code=404, detail="视频文件不存在")
        return serve_file_with_range(request, target, download=download)

    # ---------- Standard Unified /api/jobs Endpoints ----------

    @router.get("/api/jobs")
    def api_list_jobs(limit: int = Query(default=30, ge=1, le=200)):
        return {"ok": True, "jobs": job_mgr.list_jobs(limit=limit)}

    @router.get("/api/jobs/{job_id}")
    def api_get_job(job_id: str):
        job = job_mgr.get_job(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail="任务不存在")
        return {"ok": True, "job": job}

    @router.post("/api/jobs")
    def api_create_job(payload: Dict[str, Any]):
        if not isinstance(payload, dict):
            raise HTTPException(status_code=400, detail="请求体必须为 JSON 对象")
        sources = payload.get("sources") or payload.get("items") or []
        accounts = payload.get("accounts") or []
        tiers = payload.get("account_tiers") if isinstance(payload.get("account_tiers"), dict) else {}
        try:
            job = job_mgr.create_and_start_job(
                sources=sources,
                mode=str(payload.get("mode") or "free"),
                accounts=accounts,
                account_tiers=tiers,
                gpu=str(payload.get("gpu") or "L4"),
                high_mem=bool(payload.get("high_mem", False)),
                tasks_spec=str(payload.get("tasks") if isinstance(payload.get("tasks"), str) else ",".join(payload.get("tasks") or ["denoise", "sr", "vfi"])),
                requested_scene=str(payload.get("scene") or "auto"),
                quality=str(payload.get("quality") or "balanced"),
                scale=int(payload.get("scale") or 2),
                sr_model=str(payload.get("sr_model") or ""),
                denoise_backend=str(payload.get("denoise_backend") or "auto"),
                vfi_mult=int(payload.get("vfi_mult") or 2),
                target_fps=float(payload["target_fps"]) if payload.get("target_fps") else None,
                scene_thresh=float(payload.get("scene_thresh") or 0.22),
                codec=str(payload.get("codec") or "h264"),
                crf=int(payload.get("crf") or 18),
                keep_audio=bool(payload.get("keep_audio", True)),
                chunk_sec=float(payload.get("chunk_sec") or cfg.get("chunk_sec", 10.0)),
                force_chunk=bool(payload.get("force_chunk", False)),
                wait_policy=str(payload.get("wait_policy") or "balanced_15m"),
                min_ccu_guard=(
                    float(payload["min_ccu_guard"])
                    if payload.get("min_ccu_guard") is not None and str(payload.get("min_ccu_guard")).strip() != ""
                    else 15.0
                ),
                pro_auto_stop=bool(payload.get("pro_auto_stop", False)),
                pro_wait_timeout_sec=float(payload.get("pro_wait_timeout_sec") or 0.0),
                reuse_warm_job_id=str(payload.get("reuse_warm_job_id") or ""),
                force_interrupt=bool(payload.get("force_interrupt", False)),
                allow_parallel=bool(payload.get("allow_parallel", False)),
                title=str(payload.get("title") or ""),
            )
            return {"ok": True, "job": job}
        except AccountConflictError as exc:
            return _conflict_response(exc)
        except (ValueError, TypeError, FileNotFoundError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @router.post("/api/jobs/{job_id}/cancel")
    def api_cancel_job(job_id: str):
        if not job_mgr.cancel_job(job_id):
            raise HTTPException(status_code=404, detail="任务不存在")
        return {"ok": True}

    @router.post("/api/jobs/{job_id}/resume")
    def api_resume_job(job_id: str, payload: Optional[Dict[str, Any]] = None):
        body = payload if isinstance(payload, dict) else {}
        try:
            job = job_mgr.resume_job(
                job_id,
                accounts=body.get("accounts") if isinstance(body.get("accounts"), list) else None,
                account_tiers=body.get("account_tiers") if isinstance(body.get("account_tiers"), dict) else None,
                wait_policy=str(body["wait_policy"]) if "wait_policy" in body else None,
                force_interrupt=bool(body.get("force_interrupt", False)),
                allow_parallel=bool(body.get("allow_parallel", False)),
            )
            return {"ok": True, "job": job}
        except AccountConflictError as exc:
            return _conflict_response(exc)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (ValueError, TypeError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @router.post("/api/jobs/{job_id}/release")
    def api_release_job(job_id: str):
        try:
            return job_mgr.release_job_runtime(job_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @router.post("/api/jobs/{job_id}/retry-now")
    def api_retry_now(job_id: str):
        return {"ok": job_mgr.trigger_retry_now(job_id)}

    @router.post("/api/jobs/cleanup")
    def api_cleanup_jobs(payload: Optional[Dict[str, Any]] = None):
        scope = str((payload or {}).get("scope") or "failed")
        res = job_mgr.cleanup_jobs(scope=scope)
        staging_deleted = _cleanup_stale_staging_dirs(job_mgr, staging_root)
        return {"ok": True, **res, "staging_deleted": staging_deleted}

    @router.get("/api/jobs/{job_id}/files/{kind}/{filename}")
    def api_serve_job_file(request: Request, job_id: str, kind: str, filename: str, download: bool = Query(default=False)):
        target = job_mgr.resolve_job_file(job_id, kind, filename)
        if target is None:
            raise HTTPException(status_code=404, detail="文件不存在")
        return serve_file_with_range(request, target, download=download)

    return router
