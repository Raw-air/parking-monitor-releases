"""
模擬不同使用者的瀏覽器設定檔。
每個 "使用者" 有不同的 User-Agent、視窗大小、語系、proxy 等。
延遲策略使用高斯分布，更貼近真實人類操作節奏。
"""

from __future__ import annotations

import random
from typing import Optional, Sequence

# Chrome 133-138（2026 年主流版本），Win10 / Win11
_USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/138.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 11.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/138.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 11.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 11.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 11.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 11.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 11.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.0.0 Safari/537.36",
]

# 常見的螢幕解析度
_VIEWPORTS = [
    {"width": 1920, "height": 1080},
    {"width": 1536, "height": 864},
    {"width": 1366, "height": 768},
    {"width": 1440, "height": 900},
    {"width": 1280, "height": 720},
    {"width": 1600, "height": 900},
    {"width": 1280, "height": 800},
    {"width": 1680, "height": 1050},
]

_LOCALES = ["zh-TW", "zh-TW", "zh-TW", "zh-Hant", "zh-Hant-TW"]
_TIMEZONES = ["Asia/Taipei"]

# 降低自動化偵測的 Chrome 啟動參數
_CHROME_FLAGS = [
    "--disable-blink-features=AutomationControlled",
    "--disable-infobars",
    "--no-first-run",
    "--no-default-browser-check",
    "--disable-background-timer-throttling",
    "--disable-backgrounding-occluded-windows",
    "--disable-renderer-backgrounding",
]


def generate_profile(
    profile_id: int,
    *,
    proxy_list: Optional[Sequence[str]] = None,
) -> dict:
    """產生一組模擬使用者設定。

    Args:
        profile_id: 使用者編號，決定可重現的隨機種子。
        proxy_list: 可選的 proxy 列表（如 ``["http://host:port", ...]``），
                    會依 profile_id 輪流分配。
    """
    rng = random.Random(profile_id * 7 + 42)

    # 高斯延遲的個人化參數（每人略有不同的操作節奏）
    delay_mu = round(rng.uniform(1.0, 1.4), 2)
    delay_sigma = round(rng.uniform(0.3, 0.5), 2)
    reading_mu = round(rng.uniform(0.6, 1.0), 2)
    reading_sigma = round(rng.uniform(0.15, 0.25), 2)

    # 每 N 筆查詢休息一次（個人化門檻）
    break_threshold = rng.randint(80, 120)

    # proxy 輪流分配
    proxy: Optional[str] = None
    if proxy_list:
        proxy = proxy_list[profile_id % len(proxy_list)]

    return {
        "id": profile_id,
        "user_agent": rng.choice(_USER_AGENTS),
        "viewport": rng.choice(_VIEWPORTS),
        "locale": rng.choice(_LOCALES),
        "timezone": rng.choice(_TIMEZONES),
        "chrome_flags": list(_CHROME_FLAGS),
        "proxy": proxy,
        # 高斯延遲參數
        "delay_mu": delay_mu,
        "delay_sigma": delay_sigma,
        "reading_mu": reading_mu,
        "reading_sigma": reading_sigma,
        # 向後相容：保留 min/max_delay 供舊程式碼使用
        "min_delay": round(max(0.3, delay_mu - delay_sigma), 2),
        "max_delay": round(delay_mu + delay_sigma, 2),
        # 休息門檻
        "break_threshold": break_threshold,
    }


def _gauss_delay(mu: float, sigma: float, floor: float = 0.3) -> float:
    """高斯分布延遲，保證不低於 floor。"""
    return max(floor, random.gauss(mu, sigma))


def human_delay(profile: dict) -> float:
    """查詢間延遲（高斯分布，μ≈1.2s σ≈0.4s，下限 0.3s）。"""
    return _gauss_delay(profile.get("delay_mu", 1.2), profile.get("delay_sigma", 0.4))


def reading_delay(profile: dict) -> float:
    """模擬閱讀結果頁面的延遲（高斯分布，μ≈0.8s σ≈0.2s）。"""
    return _gauss_delay(profile.get("reading_mu", 0.8), profile.get("reading_sigma", 0.2))


def burst_cooldown() -> float:
    """連續查詢後的冷卻休息（均勻分布 5-15 秒）。"""
    return random.uniform(5.0, 15.0)


def should_take_break(query_count: int, profile: Optional[dict] = None) -> bool:
    """判斷是否該進入 burst_cooldown 休息。

    依 profile 的 break_threshold（預設每 80-120 筆）觸發。
    """
    threshold = 100
    if profile and "break_threshold" in profile:
        threshold = profile["break_threshold"]
    return query_count > 0 and query_count % threshold == 0
