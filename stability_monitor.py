"""
穩定度監控：每 15 分鐘發一次 Discord 狀態報告。
用法：跟 run_batch.py 一起跑。

    python stability_monitor.py
"""
import json
import os
import time
import datetime
import httpx

WEBHOOK_URL = "https://discord.com/api/webhooks/1579118430504882248/0v4eYGRaM25Naxe_xhGnZjltyz8cEIM9MIVHeF3xzt2cJC88YTnx-sxfdiGpYzKY9GuO"
TRAFFIC_LOG = os.path.join(os.path.dirname(__file__), "logs", "traffic_log.json")
REPORT_INTERVAL = 900  # 15 分鐘

_start_time = None
_start_bytes = 0


def _read_traffic():
    """讀 traffic_log.json 的累計流量。"""
    try:
        with open(TRAFFIC_LOG, "r", encoding="utf-8") as f:
            data = json.load(f)
        total = data.get("total_bytes", 0)
        queries = data.get("total_queries", 0)
        return total, queries
    except Exception:
        return 0, 0


def _format_bytes(b):
    if b < 1024:
        return f"{b} B"
    elif b < 1024 * 1024:
        return f"{b / 1024:.1f} KB"
    elif b < 1024 * 1024 * 1024:
        return f"{b / (1024*1024):.1f} MB"
    else:
        return f"{b / (1024*1024*1024):.2f} GB"


def _send_report(total_bytes, queries, session_bytes, session_queries, uptime_min):
    now = datetime.datetime.now().strftime("%m/%d %H:%M")
    per_query = session_bytes / max(session_queries, 1)

    fields = [
        {"name": "本次啟動", "value": f"{session_queries} 筆 | {_format_bytes(session_bytes)}", "inline": True},
        {"name": "每筆流量", "value": f"{_format_bytes(int(per_query))}", "inline": True},
        {"name": "運行時間", "value": f"{uptime_min:.0f} 分鐘", "inline": True},
    ]

    embed = {
        "title": "📊 穩定度監控報告",
        "color": 0x9B59B6,
        "fields": fields,
        "footer": {"text": f"{now} · 每 15 分鐘更新"},
    }

    try:
        resp = httpx.post(WEBHOOK_URL, json={"embeds": [embed]}, timeout=10)
        return resp.status_code in (200, 204)
    except Exception as e:
        print(f"[監控] Discord 發送失敗: {e}")
        return False


def main():
    global _start_time, _start_bytes

    print("[監控] 啟動穩定度監控，每 15 分鐘發一次 DC 報告")
    _start_time = time.time()
    start_total, start_queries = _read_traffic()
    _start_bytes = start_total

    # 開機通知
    try:
        httpx.post(WEBHOOK_URL, json={
            "embeds": [{
                "title": "🟢 監控系統啟動",
                "description": "開始記錄流量與穩定度",
                "color": 0x2ECC71,
                "footer": {"text": datetime.datetime.now().strftime("%Y/%m/%d %H:%M")},
            }]
        }, timeout=10)
    except Exception:
        pass

    while True:
        time.sleep(REPORT_INTERVAL)
        total_bytes, total_queries = _read_traffic()
        session_bytes = total_bytes - _start_bytes
        session_queries = total_queries - start_queries
        uptime_min = (time.time() - _start_time) / 60

        ok = _send_report(total_bytes, total_queries, session_bytes, session_queries, uptime_min)
        status = "OK" if ok else "FAIL"
        print(f"[監控] {status} | {session_queries} 筆 | {_format_bytes(session_bytes)} | {uptime_min:.0f}min")


if __name__ == "__main__":
    main()
