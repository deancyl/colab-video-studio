"""SSOT bridge loading `video_local_helper.py` and `colab_video_enhance.py` without code duplication."""

from __future__ import annotations

import hashlib
import importlib.util
import os
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

try:
    from ...core.storage_utils import find_ffmpeg_binaries
except (ImportError, ValueError):
    from core.storage_utils import find_ffmpeg_binaries  # type: ignore


class EngineBridge:
    """Resolves and delegates local/cloud media logic to colab-video SSOT scripts."""

    def __init__(self, base_dir: Path, engine_dir_override: str = "") -> None:
        self.base_dir = Path(base_dir).resolve()
        self.engine_dir_override = (engine_dir_override or "").strip()
        self._local_helper_mod: Any = None
        self._cloud_engine_mod: Any = None

    def resolve_engine_paths(self) -> Dict[str, Any]:
        candidates: List[tuple[str, Path]] = []
        if self.engine_dir_override:
            candidates.append(("configured", Path(self.engine_dir_override).resolve()))
        candidates.append(("workspace_ssot", (self.base_dir.parent / "colab-bridge" / "examples").resolve()))
        candidates.append(("portable_vendor", (self.base_dir / "vendor" / "colab-video-engine").resolve()))

        for mode, folder in candidates:
            cloud_py = folder / "colab_video_enhance.py"
            helper_py = folder / "video_local_helper.py"
            if cloud_py.is_file() and helper_py.is_file():
                return {
                    "ok": True,
                    "mode": mode,
                    "engine_dir": str(folder),
                    "cloud_script": cloud_py,
                    "helper_script": helper_py,
                }
        return {
            "ok": False,
            "mode": "missing",
            "engine_dir": "",
            "cloud_script": None,
            "helper_script": None,
        }

    def health_check(self) -> Dict[str, Any]:
        info = self.resolve_engine_paths()
        return {
            "ok": bool(info["ok"]),
            "mode": info["mode"],
            "engine_dir": info["engine_dir"],
            "cloud_script_exists": bool(info["cloud_script"] and Path(info["cloud_script"]).is_file()),
            "helper_script_exists": bool(info["helper_script"] and Path(info["helper_script"]).is_file()),
        }

    def _ensure_ffmpeg_env(self) -> Dict[str, Any]:
        ff = find_ffmpeg_binaries()
        if ff.get("ffmpeg") and not os.environ.get("FFMPEG_BIN"):
            os.environ["FFMPEG_BIN"] = str(ff["ffmpeg"])
        if ff.get("ffprobe") and not os.environ.get("FFPROBE_BIN"):
            os.environ["FFPROBE_BIN"] = str(ff["ffprobe"])
        return ff

    def load_local_helper(self) -> Any:
        self._ensure_ffmpeg_env()
        if self._local_helper_mod is not None:
            return self._local_helper_mod
        info = self.resolve_engine_paths()
        if not info["ok"]:
            raise FileNotFoundError("未找到 video_local_helper.py（请检查 tools/colab-bridge/examples 或 vendor/colab-video-engine）")
        script_path = Path(info["helper_script"])
        mod_name = "colab_video_local_helper_ssot"
        spec = importlib.util.spec_from_file_location(mod_name, script_path)
        if spec is None or spec.loader is None:
            raise RuntimeError(f"无法加载本地媒体模块: {script_path}")
        mod = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = mod
        spec.loader.exec_module(mod)
        self._local_helper_mod = mod
        return mod

    def load_cloud_engine_meta(self) -> Dict[str, Any]:
        if self._cloud_engine_mod is None:
            info = self.resolve_engine_paths()
            if not info["ok"]:
                raise FileNotFoundError("未找到 colab_video_enhance.py")
            script_path = Path(info["cloud_script"])
            mod_name = "colab_video_enhance_ssot"
            spec = importlib.util.spec_from_file_location(mod_name, script_path)
            if spec is None or spec.loader is None:
                raise RuntimeError(f"无法加载云端引擎模块: {script_path}")
            mod = importlib.util.module_from_spec(spec)
            sys.modules[mod_name] = mod
            spec.loader.exec_module(mod)
            self._cloud_engine_mod = mod

        mod = self._cloud_engine_mod
        sr_urls = getattr(mod, "SR_MODEL_URLS", {})
        return {
            "tasks": list(getattr(mod, "CANONICAL_TASKS", ("denoise", "sr", "vfi"))),
            "scenes": list(getattr(mod, "VALID_SCENES", ("anime", "real", "lowlight_old", "screen", "general"))),
            "sr_models": {k: {"scale": int(v[1]), "url": v[0]} for k, v in sr_urls.items()},
            "supported_exts": sorted(getattr(mod, "SUPPORTED_VIDEO_EXTS", {".mp4", ".mkv", ".mov", ".webm", ".avi"})),
        }

    def cloud_script_path_and_hash(self) -> tuple[Path, str]:
        info = self.resolve_engine_paths()
        if not info["ok"] or not info["cloud_script"]:
            raise FileNotFoundError("未找到 colab_video_enhance.py")
        p = Path(info["cloud_script"]).resolve()
        return p, hashlib.sha256(p.read_bytes()).hexdigest()[:16]

    def extract_zip_safely(self, zip_path: Path, dest_dir: Path) -> List[Path]:
        if self._cloud_engine_mod is None:
            self.load_cloud_engine_meta()
        return list(self._cloud_engine_mod.extract_zip_safely(zip_path, dest_dir))

    def parse_tasks(self, tasks_spec: str) -> List[str]:
        mod = self.load_local_helper()
        return list(mod.parse_tasks(tasks_spec))

    def probe_and_classify(
        self,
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
        mod = self.load_local_helper()
        return dict(
            mod.probe_and_classify(
                video_path,
                tasks_spec=tasks_spec,
                requested_scene=requested_scene,
                scale=scale,
                quality=quality,
                vfi_mult=vfi_mult,
                target_fps=target_fps,
                direct_max_mb=direct_max_mb,
                direct_max_sec=direct_max_sec,
            )
        )

    def recommend_models(
        self,
        *,
        scene: str,
        tasks: Sequence[str],
        scale: int = 2,
        quality: str = "balanced",
    ) -> Dict[str, Any]:
        mod = self.load_local_helper()
        return dict(mod.recommend_models(scene=scene, tasks=tasks, scale=scale, quality=quality))

    def split_video(self, **kwargs: Any) -> Dict[str, Any]:
        mod = self.load_local_helper()
        return dict(mod.split_video(**kwargs))

    def update_chunk_status(self, manifest_path: str | Path, **kwargs: Any) -> Dict[str, Any]:
        mod = self.load_local_helper()
        return dict(mod.update_chunk_status(manifest_path, **kwargs))

    def merge_video(self, manifest_path: str | Path, *, output_path: Optional[str | Path] = None) -> Dict[str, Any]:
        mod = self.load_local_helper()
        return dict(mod.merge_video(manifest_path, output_path=output_path))
