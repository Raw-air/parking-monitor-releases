"""
GitHub Releases 線上自動更新模組

流程：
  1. check_update() 查詢 GitHub Releases API（/repos/{GITHUB_REPO}/releases/latest）
  2. 比對版本號（語意化版本 2.0.0 < 2.1.0）
  3. apply_update(download_url) 下載 .zip 更新包 → 解壓至暫存資料夾
     → 產生 Windows 更新批次檔，等待目前程式結束後覆蓋新檔（保留 logs/、DBF、progress_save.json）並自動重啟
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

import httpx

from version import APP_VERSION, GITHUB_REPO

BASE_DIR = Path(__file__).parent


def _parse_ver(v: str) -> tuple[int, ...]:
    nums = re.findall(r"\d+", v or "0")
    return tuple(int(x) for x in nums) if nums else (0,)


def check_update(repo: str | None = None) -> dict:
    """檢查 GitHub Releases 是否有新版本。"""
    target_repo = (repo or GITHUB_REPO or "").strip()
    if not target_repo:
        return {
            "ok": True,
            "configured": False,
            "has_update": False,
            "current_version": APP_VERSION,
            "latest_version": APP_VERSION,
            "message": "尚未在 version.py 設定 GITHUB_REPO",
        }

    api_url = f"https://api.github.com/repos/{target_repo}/releases/latest"
    try:
        resp = httpx.get(
            api_url,
            headers={"Accept": "application/vnd.github+json", "User-Agent": "ParkingMonitorUpdater"},
            timeout=10,
        )
        if resp.status_code != 200:
            return {
                "ok": False,
                "configured": True,
                "has_update": False,
                "current_version": APP_VERSION,
                "message": f"無法連線更新伺服器 (HTTP {resp.status_code})",
            }
        data = resp.json()
        latest_tag = str(data.get("tag_name") or APP_VERSION).lstrip("vV")
        notes = str(data.get("body") or "").strip()
        assets = data.get("assets") or []
        zip_asset = next((a for a in assets if str(a.get("name", "")).lower().endswith(".zip")), None)
        download_url = zip_asset.get("browser_download_url", "") if zip_asset else ""
        asset_name = zip_asset.get("name", "") if zip_asset else ""

        has_update = _parse_ver(latest_tag) > _parse_ver(APP_VERSION)
        return {
            "ok": True,
            "configured": True,
            "has_update": has_update,
            "current_version": APP_VERSION,
            "latest_version": latest_tag,
            "release_notes": notes[:500],
            "download_url": download_url,
            "asset_name": asset_name,
            "message": f"發現新版本 v{latest_tag}" if has_update else f"目前已是最新版本 (v{APP_VERSION})",
        }
    except Exception as e:
        return {
            "ok": False,
            "configured": True,
            "has_update": False,
            "current_version": APP_VERSION,
            "message": f"檢查更新失敗：{e}",
        }


def apply_update(download_url: str) -> dict:
    """下載更新包並排程覆蓋安裝與重啟。"""
    if not download_url:
        return {"ok": False, "error": "缺少更新檔下載網址"}

    staging = Path(tempfile.mkdtemp(prefix="pkm_update_"))
    zip_path = staging / "update.zip"
    extract_dir = staging / "extracted"

    try:
        with httpx.stream("GET", download_url, follow_redirects=True, timeout=120) as r:
            r.raise_for_status()
            with zip_path.open("wb") as f:
                for chunk in r.iter_bytes(65536):
                    f.write(chunk)

        with zipfile.ZipFile(zip_path, "r") as zf:
            zf.extractall(extract_dir)

        # 若 zip 內只有一層根目錄，自動往下取一層
        entries = list(extract_dir.iterdir())
        src_root = entries[0] if len(entries) == 1 and entries[0].is_dir() else extract_dir

        # 建立純 Python 跨版本更新腳本（相容 Windows 7 ~ Windows 11 中文路徑，不依賴 robocopy）：
        # 等待目前程序結束 → 複製新檔（完整保留 proxies.enc、machine_config.json、progress_save.json、*.DBF、logs/）→ 重啟
        helper_py = staging / "apply_update_helper.py"
        pid = os.getpid()
        helper_code = f"""# -*- coding: utf-8 -*-
import os, shutil, subprocess, sys, time
from pathlib import Path

pid = {pid}
src = Path({str(src_root)!r})
dst = Path({str(BASE_DIR)!r})
staging = Path({str(staging)!r})

# 等待主程式完全退出（最多等 15 秒）
for _ in range(30):
    try:
        out = subprocess.check_output(["tasklist", "/FI", f"PID eq {{pid}}"], stderr=subprocess.DEVNULL)
        if str(pid).encode() not in out:
            break
    except Exception:
        break
    time.sleep(0.5)

skip_dirs = {{"logs", "__pycache__"}}
preserve_if_exists = {{"proxies.enc", "proxy_config.json", "progress_save.json", "machine_config.json", "imported_plates.json", "firebase_sa.enc", "firebase_sa.json"}}

for item in src.rglob("*"):
    rel = item.relative_to(src)
    if any(part in skip_dirs for part in rel.parts):
        continue
    if item.is_dir():
        continue
    target = dst / rel
    if item.suffix.lower() == ".dbf":
        continue
    if rel.name in preserve_if_exists and target.exists():
        continue
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        shutil.copy2(item, target)
    except Exception:
        pass

py_exe = Path(sys.executable)
pyw = py_exe.parent / "pythonw.exe"
runner = str(pyw if pyw.exists() else py_exe)
subprocess.Popen([runner, "-X", "utf8", str(dst / "web_panel.py"), "--replace"], cwd=str(dst))
time.sleep(1.0)
shutil.rmtree(staging, ignore_errors=True)
"""
        helper_py.write_text(helper_code, encoding="utf-8")
        subprocess.Popen(
            [sys.executable, "-X", "utf8", str(helper_py)],
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        )
        return {"ok": True, "message": "更新包下載完成，正在自動套用並重新啟動（您的代理金鑰與黑名單將完整保留）..."}
    except Exception as e:
        shutil.rmtree(staging, ignore_errors=True)
        return {"ok": False, "error": f"下載或解壓更新失敗：{e}"}
