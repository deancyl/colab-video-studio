"""Reusable Google Drive API v3 quota-project discovery, auto-enable, and 3-state user guidance.

Shared Layer 1 preflight module for colab-bridge and sibling Colab tools that persist
artifacts or checkpoints on Google Drive.
"""

from __future__ import annotations

import json
import time
import urllib.parse
from typing import Any, Callable, Dict, Optional

import requests

CLOUD_RESOURCE_MANAGER_URL = "https://cloudresourcemanager.googleapis.com/v1/projects"
SERVICE_USAGE_BASE = "https://serviceusage.googleapis.com/v1"


def _default_http_json(
    url: str,
    access_token: str,
    *,
    method: str = "GET",
    payload: Optional[Dict[str, Any]] = None,
    timeout: float = 30.0,
) -> tuple[int, Dict[str, Any]]:
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Accept": "application/json",
    }
    try:
        if method.upper() == "POST":
            resp = requests.post(url, headers=headers, json=payload if payload is not None else {}, timeout=timeout)
        else:
            resp = requests.get(url, headers=headers, timeout=timeout)
    except requests.exceptions.RequestException as exc:
        return 0, {"error": {"message": str(exc)}}

    try:
        body = resp.json() if resp.content else {}
    except ValueError:
        body = {"raw_text": (resp.text or "")[:500]}
    return int(resp.status_code), body if isinstance(body, dict) else {"data": body}


def resolve_and_enable_drive_api(
    access_token: str,
    account: str,
    *,
    preferred_project_id: str = "",
    auto_enable: bool = True,
    timeout: float = 30.0,
    http_json: Optional[Callable[..., tuple[int, Dict[str, Any]]]] = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> Dict[str, Any]:
    """Resolve an ACTIVE GCP project and ensure drive.googleapis.com is enabled.

    Returns a structured dict:
      - ok: bool
      - project_id: str
      - account: str
      - enabled_now: bool (True if newly enabled in this call)
      - error: str (empty on ok)
      - action_required: Optional[dict] with code in:
          - CREATE_GCP_PROJECT
          - ACCEPT_GCP_TOS
          - ENABLE_DRIVE_API
    """
    requester = http_json or _default_http_json
    aname = (account or "default").strip() or "default"
    pid = (preferred_project_id or "").strip()

    if not pid:
        st_p, d_p = requester(CLOUD_RESOURCE_MANAGER_URL, access_token, method="GET", timeout=timeout)
        if st_p != 200:
            return {
                "ok": False,
                "account": aname,
                "project_id": "",
                "enabled_now": False,
                "status_code": st_p,
                "error": f"列出 GCP 项目失败 (HTTP {st_p}): {json.dumps(d_p, ensure_ascii=False)[:300]}",
                "action_required": None,
            }
        projs = [
            str(p.get("projectId"))
            for p in (d_p.get("projects") or [])
            if isinstance(p, dict) and p.get("lifecycleState") == "ACTIVE" and p.get("projectId")
        ]
        if not projs:
            return {
                "ok": False,
                "account": aname,
                "project_id": "",
                "enabled_now": False,
                "status_code": 404,
                "error": f"账号 {aname} 暂无 ACTIVE GCP 项目",
                "action_required": {
                    "code": "CREATE_GCP_PROJECT",
                    "account": aname,
                    "project_id": "",
                    "url": "https://console.cloud.google.com/projectcreate",
                    "button_label": f"打开浏览器为 {aname} 创建免费 GCP 项目",
                    "message": f"账号 {aname} 尚未创建 GCP 项目，请点击按钮新建免费项目后再点「重新检测」。",
                },
            }
        pid = projs[0]

    quoted_pid = urllib.parse.quote(pid, safe="")
    svc_url = f"{SERVICE_USAGE_BASE}/projects/{quoted_pid}/services/drive.googleapis.com"
    st_s, d_s = requester(svc_url, access_token, method="GET", timeout=timeout)
    if st_s != 200:
        return {
            "ok": False,
            "account": aname,
            "project_id": pid,
            "enabled_now": False,
            "status_code": st_s,
            "error": f"检查 drive.googleapis.com 状态失败 (HTTP {st_s}): {json.dumps(d_s, ensure_ascii=False)[:300]}",
            "action_required": None,
        }

    if str(d_s.get("state") or "").upper() == "ENABLED":
        return {
            "ok": True,
            "account": aname,
            "project_id": pid,
            "enabled_now": False,
            "error": "",
            "action_required": None,
        }

    enable_console_url = f"https://console.cloud.google.com/apis/library/drive.googleapis.com?project={quoted_pid}"
    tos_url = "https://console.developers.google.com/terms/universal"

    if not auto_enable:
        return {
            "ok": False,
            "account": aname,
            "project_id": pid,
            "enabled_now": False,
            "status_code": 403,
            "error": f"项目 {pid} 尚未启用 drive.googleapis.com",
            "action_required": {
                "code": "ENABLE_DRIVE_API",
                "account": aname,
                "project_id": pid,
                "url": tos_url,
                "enable_url": enable_console_url,
                "button_label": f"打开浏览器启用 Drive API（{aname}）",
                "message": f"账号 {aname}（项目 {pid}）尚未启用 Google Drive API，请同意条款或手动启用后点「重新检测」。",
            },
        }

    st_en, d_en = requester(f"{svc_url}:enable", access_token, method="POST", payload={}, timeout=timeout)
    if st_en not in (200, 201, 202):
        err_txt = json.dumps(d_en, ensure_ascii=False)
        if "UREQ_TOS_NOT_ACCEPTED" in err_txt or "terms/universal" in err_txt:
            return {
                "ok": False,
                "account": aname,
                "project_id": pid,
                "enabled_now": False,
                "status_code": st_en,
                "error": f"项目 {pid} 需先同意 Google Cloud 服务条款",
                "action_required": {
                    "code": "ACCEPT_GCP_TOS",
                    "account": aname,
                    "project_id": pid,
                    "url": tos_url,
                    "enable_url": enable_console_url,
                    "button_label": f"打开浏览器同意条款（{aname}）",
                    "message": f"账号 {aname}（项目 {pid}）需先在浏览器点击一次「同意条款」，完成后点「重新检测」。",
                },
            }
        return {
            "ok": False,
            "account": aname,
            "project_id": pid,
            "enabled_now": False,
            "status_code": st_en,
            "error": f"自动启用 drive.googleapis.com 失败 (HTTP {st_en})",
            "action_required": {
                "code": "ENABLE_DRIVE_API",
                "account": aname,
                "project_id": pid,
                "url": enable_console_url,
                "enable_url": enable_console_url,
                "button_label": f"打开浏览器手动启用 Drive API（{aname}）",
                "message": f"账号 {aname}（项目 {pid}）自动启用 Drive API 返回 HTTP {st_en}，请点按钮手动启用。",
            },
        }

    op_name = d_en.get("name")
    if op_name and not d_en.get("done"):
        deadline = time.monotonic() + 35.0
        while time.monotonic() < deadline:
            st_op, d_op = requester(f"{SERVICE_USAGE_BASE}/{op_name}", access_token, method="GET", timeout=timeout)
            if st_op == 200 and d_op.get("done"):
                break
            sleep_fn(1.5)
    sleep_fn(2.0)

    return {
        "ok": True,
        "account": aname,
        "project_id": pid,
        "enabled_now": True,
        "error": "",
        "action_required": None,
    }
