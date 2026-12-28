"""
持久化流量追蹤器 — 精確記錄每一次查詢的代理流量

流量紀錄存在 logs/traffic_log.json，不會因為關閉或重啟程式而遺失。
記錄每日、每次 session、以及歷史總計的流量，與 DataImpulse 後台對帳。

用法:
    from traffic_tracker import tracker
    tracker.record_session(bytes_used=123456, queries=300, platform="utaggo")
    info = tracker.summary()
"""

from __future__ import annotations

import json
import os
import threading
from datetime import datetime, timedelta
from pathlib import Path

LOG_DIR = Path(__file__).parent / "logs"
TRAFFIC_FILE = LOG_DIR / "traffic_log.json"
_lock = threading.Lock()


def _load() -> dict:
    if not TRAFFIC_FILE.exists():
        return {
            "total_bytes": 0,
            "total_queries": 0,
            "total_sessions": 0,
            "budget_gb": 25.0,
            "daily": {},
            "sessions": [],
            "created": datetime.now().isoformat(),
        }
    try:
        return json.loads(TRAFFIC_FILE.read_text(encoding="utf-8"))
    except (ValueError, OSError):
        return {
            "total_bytes": 0,
            "total_queries": 0,
            "total_sessions": 0,
            "budget_gb": 25.0,
            "daily": {},
            "sessions": [],
            "created": datetime.now().isoformat(),
        }


def _save(data: dict):
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    tmp = TRAFFIC_FILE.with_suffix(".tmp")
    try:
        tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, TRAFFIC_FILE)
    except OSError:
        pass


class TrafficTracker:
    """線程安全的持久化流量追蹤器。"""

    def __init__(self):
        self._data: dict | None = None

    def _ensure_loaded(self) -> dict:
        if self._data is None:
            self._data = _load()
        return self._data

    def record_session(
        self,
        bytes_used: int,
        queries: int,
        platform: str = "utaggo",
        cycle: int = 0,
        duration_secs: float = 0,
    ):
        """記錄一次查詢 session 的流量。每輪查詢結束時呼叫。"""
        with _lock:
            d = self._ensure_loaded()
            now = datetime.now()
            today = now.strftime("%Y-%m-%d")

            d["total_bytes"] = d.get("total_bytes", 0) + bytes_used
            d["total_queries"] = d.get("total_queries", 0) + queries
            d["total_sessions"] = d.get("total_sessions", 0) + 1

            if "daily" not in d:
                d["daily"] = {}
            day = d["daily"].setdefault(today, {"bytes": 0, "queries": 0, "sessions": 0})
            day["bytes"] = day.get("bytes", 0) + bytes_used
            day["queries"] = day.get("queries", 0) + queries
            day["sessions"] = day.get("sessions", 0) + 1

            if "sessions" not in d:
                d["sessions"] = []
            d["sessions"].append({
                "ts": now.isoformat(),
                "platform": platform,
                "cycle": cycle,
                "bytes": bytes_used,
                "queries": queries,
                "duration_secs": round(duration_secs, 1),
                "avg_bytes_per_query": round(bytes_used / max(queries, 1)),
            })
            if len(d["sessions"]) > 500:
                d["sessions"] = d["sessions"][-500:]

            # 清理 60 天前的日資料
            cutoff = (now - timedelta(days=60)).strftime("%Y-%m-%d")
            d["daily"] = {k: v for k, v in d["daily"].items() if k >= cutoff}

            d["last_updated"] = now.isoformat()
            _save(d)

    def record_bytes(self, additional_bytes: int):
        """即時追加流量（用於輪次中間的增量更新）。"""
        if additional_bytes <= 0:
            return
        with _lock:
            d = self._ensure_loaded()
            d["total_bytes"] = d.get("total_bytes", 0) + additional_bytes
            today = datetime.now().strftime("%Y-%m-%d")
            if "daily" not in d:
                d["daily"] = {}
            day = d["daily"].setdefault(today, {"bytes": 0, "queries": 0, "sessions": 0})
            day["bytes"] = day.get("bytes", 0) + additional_bytes
            d["last_updated"] = datetime.now().isoformat()
            _save(d)

    def set_budget(self, gb: float):
        """設定流量預算（GB）。"""
        with _lock:
            d = self._ensure_loaded()
            d["budget_gb"] = gb
            _save(d)

    def summary(self) -> dict:
        """取得流量摘要。"""
        with _lock:
            d = self._ensure_loaded()
            total_bytes = d.get("total_bytes", 0)
            budget_gb = d.get("budget_gb", 25.0)
            budget_bytes = int(budget_gb * 1073741824)

            today = datetime.now().strftime("%Y-%m-%d")
            today_data = d.get("daily", {}).get(today, {})
            today_bytes = today_data.get("bytes", 0)
            today_queries = today_data.get("queries", 0)

            # 計算每筆查詢平均流量
            total_queries = d.get("total_queries", 0)
            avg_per_query = round(total_bytes / max(total_queries, 1))

            # 預估每日/每月用量
            # 300筆/小時 × 13小時 = 3900筆/天
            daily_queries_target = 300 * 13
            est_daily_bytes = avg_per_query * daily_queries_target if avg_per_query > 0 else 0
            est_monthly_bytes = est_daily_bytes * 30

            # 預算剩餘
            remaining_bytes = max(0, budget_bytes - total_bytes)
            est_days_left = int(remaining_bytes / est_daily_bytes) if est_daily_bytes > 0 else 999

            # 最近 7 天日均
            daily = d.get("daily", {})
            week_ago = (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%d")
            recent_days = {k: v for k, v in daily.items() if k >= week_ago}
            week_bytes = sum(v.get("bytes", 0) for v in recent_days.values())
            week_avg_daily = week_bytes / max(len(recent_days), 1) if recent_days else 0

            return {
                "total_bytes": total_bytes,
                "total_gb": round(total_bytes / 1073741824, 4),
                "total_queries": total_queries,
                "total_sessions": d.get("total_sessions", 0),
                "avg_bytes_per_query": avg_per_query,
                "budget_gb": budget_gb,
                "budget_bytes": budget_bytes,
                "remaining_bytes": remaining_bytes,
                "remaining_gb": round(remaining_bytes / 1073741824, 4),
                "pct_used": round(total_bytes * 100.0 / max(budget_bytes, 1), 2),
                "today_bytes": today_bytes,
                "today_gb": round(today_bytes / 1073741824, 4),
                "today_queries": today_queries,
                "est_daily_mb": round(est_daily_bytes / 1048576, 1),
                "est_monthly_gb": round(est_monthly_bytes / 1073741824, 2),
                "est_days_left": est_days_left,
                "week_avg_daily_mb": round(week_avg_daily / 1048576, 1),
                "last_updated": d.get("last_updated", ""),
                "created": d.get("created", ""),
            }

    def daily_breakdown(self, days: int = 30) -> list[dict]:
        """取得最近 N 天的每日流量明細。"""
        with _lock:
            d = self._ensure_loaded()
            cutoff = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
            daily = d.get("daily", {})
            rows = []
            for date_str in sorted(daily.keys()):
                if date_str < cutoff:
                    continue
                v = daily[date_str]
                rows.append({
                    "date": date_str,
                    "bytes": v.get("bytes", 0),
                    "mb": round(v.get("bytes", 0) / 1048576, 2),
                    "queries": v.get("queries", 0),
                    "sessions": v.get("sessions", 0),
                })
            return rows

    def recent_sessions(self, limit: int = 20) -> list[dict]:
        """取得最近的 session 紀錄。"""
        with _lock:
            d = self._ensure_loaded()
            sessions = d.get("sessions", [])
            return list(reversed(sessions[-limit:]))


tracker = TrafficTracker()
