"""
Proxy 管理器
從 proxy_config.json 載入代理清單，分配給各 Chrome 實例。
支援多個 proxy 輪流使用，每個 Chrome 綁定一個固定的 proxy（sticky session）。
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from urllib.parse import urlparse

logger = logging.getLogger(__name__)

CONFIG_PATH = Path(__file__).parent / "proxy_config.json"
ENC_CONFIG_PATH = Path(__file__).parent / "proxies.enc"


def load_proxies(path: str | Path | None = None) -> list[dict]:
    """載入啟用中的 proxy 清單（客戶端優先讀取加密的 proxies.enc，開發環境可讀取 proxy_config.json）。"""
    data = None
    if path is None and ENC_CONFIG_PATH.exists():
        try:
            from proxy_crypto import load_encrypted_config
            data = load_encrypted_config(ENC_CONFIG_PATH)
            logger.info("已從加密檔 proxies.enc 載入代理設定")
        except Exception as e:
            logger.error("解密 proxies.enc 失敗: %s", e)

    if data is None:
        p = Path(path) if path else CONFIG_PATH
        if not p.exists():
            logger.info("找不到 %s，使用直連", p)
            return [{"name": "direct", "url": None}]
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
        except Exception as e:
            logger.error("讀取 proxy_config.json 失敗: %s，使用直連", e)
            return [{"name": "direct", "url": None}]

    proxies = []
    for entry in data.get("proxies", []):
        if entry.get("enabled", True):
            proxies.append({
                "name": entry.get("name", "unnamed"),
                "url": entry.get("url"),
            })

    if not proxies:
        logger.warning("代理設定裡沒有啟用的 proxy，使用直連")
        return [{"name": "direct", "url": None}]

    names = [p["name"] for p in proxies]
    logger.info("載入 %d 個 proxy: %s", len(proxies), ", ".join(names))
    return proxies


def assign_proxy(worker_id: int, proxies: list[dict]) -> dict:
    """依 worker_id 輪流分配 proxy。"""
    return proxies[worker_id % len(proxies)]


def load_secret_bundle(path: str | Path | None = None) -> dict:
    """讀取加密的 proxies.enc（優先）或開發環境 proxy_config.json，回傳完整設定 dict。"""
    if path is None and ENC_CONFIG_PATH.exists():
        try:
            from proxy_crypto import load_encrypted_config
            return load_encrypted_config(ENC_CONFIG_PATH)
        except Exception as e:
            logger.error("解密 proxies.enc 失敗: %s", e)

    p = Path(path) if path else CONFIG_PATH
    if p.exists():
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except Exception as e:
            logger.error("讀取 proxy_config.json 失敗: %s", e)
    return {}


def partition_proxies_for_machine(proxies: list[dict], machine_slot: str = "A") -> list[dict]:
    """雙機分流：A 號機只用前半段 IP，B 號機只用後半段 IP（20 顆時各 10 顆）。
    兩台同時開也絕對不會用到同一顆 IP。
    """
    if len(proxies) <= 1:
        return list(proxies)
    slot = (machine_slot or "A").strip().upper()
    mid = (len(proxies) + 1) // 2
    if slot == "B":
        return list(proxies[mid:])
    return list(proxies[:mid])


def with_session(url: str | None, session_id: str) -> str | None:
    """DataImpulse：在帳號後加 ;sessid.X，30 分鐘內固定同一個 IP。

    Cloudflare 的驗證和 IP 綁定，每次換 IP 就要重新驗證，所以一輪查詢要用同一個 IP。
    其他代理商或已指定 sessid 的網址原樣回傳。
    """
    if not url:
        return url
    p = urlparse(url)
    if "dataimpulse" not in (p.hostname or "") or not p.username or "sessid." in p.username:
        return url
    user = f"{p.username};sessid.{session_id}"
    netloc = f"{user}:{p.password or ''}@{p.hostname}:{p.port}"
    return p._replace(netloc=netloc).geturl()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    proxies = load_proxies()
    for i, p in enumerate(proxies):
        url_display = p["url"][:40] + "..." if p["url"] and len(p["url"]) > 40 else p["url"]
        print(f"  [{i}] {p['name']:20s} {url_display or '(直連)'}")
