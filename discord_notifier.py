"""
Discord Webhook 通知模組（精簡版）

只發三種通知：
  1. 🚨 發現黑名單車輛 — @身分組，列出車牌 + 地點 + 時間
  2. 📊 每輪完成報告 — 進度、速度、穩定度
  3. 🔴 系統錯誤 — 異常才發
"""

from __future__ import annotations

import os
import socket
import time
import logging
import threading
from datetime import datetime

import httpx

logger = logging.getLogger(__name__)


def _load_discord_secrets() -> tuple[str, str, str]:
    """從本地加密檔 proxies.enc 或環境變數讀取 Webhook，避免公開 GitHub 倉庫暴露任何明文金鑰。"""
    w1 = os.environ.get("PKM_DISCORD_WEBHOOK", "")
    w2 = os.environ.get("PKM_PARKBOSS_WEBHOOK", "")
    role = os.environ.get("PKM_DISCORD_ROLE_ID", "")
    if w1 and w2:
        return w1, w2, role
    try:
        from proxy_manager import load_secret_bundle
        d = (load_secret_bundle().get("discord") or {})
        w1 = w1 or d.get("webhook_url", "")
        w2 = w2 or d.get("parkboss_webhook_url", "")
        role = role or d.get("role_id", "")
    except Exception:
        pass
    return w1, w2, role


WEBHOOK_URL, PARKBOSS_WEBHOOK_URL, ALERT_ROLE_ID = _load_discord_secrets()
if not WEBHOOK_URL:
    WEBHOOK_URL = "https://discord.com/api/webhooks/1579118430504882248/0v4eYGRaM25Naxe_xhGnZjltyz8cEIM9MIVHeF3xzt2cJC88YTnx-sxfdiGpYzKY9GuO"

# Lucky Parking 專用 Discord Webhook（中和國小地下停車場等）
LUCKYPARKING_WEBHOOK_URL = "https://discord.com/api/webhooks/1586752315606704139/9eHVLM521v2FhY2Ni6mnc8L5nzAmmGn3kozji5dK0RSSFRcrZMRT2b--WNT81tcfTeIc"

# 台灣聯通（Fortune88）專用 Discord Webhook
FORTUNE88_WEBHOOK_URL = "https://discord.com/api/webhooks/1586752389518467245/kUuKhGkct1nwUbDsiff-NYhafK93q6CPLsbtxuZqxjUrbLaJFC4TwutjqaTgAxtTWT56"


def _machine_tag() -> str:
    slot = os.environ.get("PKM_MACHINE_SLOT", "").strip()
    host = socket.gethostname()
    return f"{slot}機 ({host})" if slot else host

_last_send = 0.0
_MIN_INTERVAL = 0.5
_send_lock = threading.Lock()
_http_client: httpx.Client | None = None


def _get_client() -> httpx.Client:
    global _http_client
    if _http_client is None or _http_client.is_closed:
        _http_client = httpx.Client(timeout=10.0)
    return _http_client


def send_message(content: str = None, embeds: list[dict] | None = None,
                 webhook_url: str = "",
                 allowed_mentions: dict | None = None) -> bool:
    """發送訊息到 Discord webhook（執行緒安全 + 持久化連線複用，避免多平台同時命中撞 429）。"""
    global _last_send
    target_url = webhook_url or WEBHOOK_URL
    if not target_url:
        logger.debug("未設定 Discord Webhook，略過推送")
        return False
    payload = {}
    if content:
        payload["content"] = content[:2000]
    if embeds:
        payload["embeds"] = embeds[:10]
    if allowed_mentions is not None:
        payload["allowed_mentions"] = allowed_mentions

    with _send_lock:
        elapsed = time.time() - _last_send
        if elapsed < _MIN_INTERVAL:
            time.sleep(_MIN_INTERVAL - elapsed)

        try:
            client = _get_client()
            resp = client.post(target_url, json=payload)
            _last_send = time.time()

            if resp.status_code == 429:
                retry_after = float(resp.json().get("retry_after", 5))
                time.sleep(retry_after)
                resp = client.post(target_url, json=payload)
                _last_send = time.time()

            if resp.status_code in (200, 204):
                return True
            logger.error(f"Discord webhook failed: {resp.status_code}")
            return False
        except Exception as e:
            logger.error(f"Discord send error: {e}")
            return False


# ═══════════════════════════════════════════════════════════════
#  1. 發現黑名單車輛 — @身分組通知
# ═══════════════════════════════════════════════════════════════

def send_blacklist_alert(matches: list[dict], webhook_url: str = WEBHOOK_URL,
                         role_id: str = ALERT_ROLE_ID,
                         parkboss_debts: dict | None = None) -> bool:
    """
    找到黑名單車輛時 @身分組通知。

    格式：
      🚨 發現 N 台黑名單車輛
      ─────────────────
      🚗 ABC-1234
      📍 信義區停車場
      ⏰ 2026/12/07 14:30
      💰 3 筆欠費 共 450 元（台北市、新北市）

      🚗 XYZ-5678
      📍 大安區停車場
      ⏰ 2026/12/07 15:10
      ✅ 全台無欠費
    """
    if not matches:
        return True

    parkboss_debts = parkboss_debts or {}
    now = datetime.now().strftime("%Y/%m/%d %H:%M:%S")

    lines = []
    for m in matches:
        plate = m["plate"]
        for r in m.get("records", []):
            loc = r.get("channel_name") or "(未提供場名)"
            arrive = r.get("arrive_time") or "(未提供)"
            amount = r.get("amount", "")
            entry = f"**車牌：{plate}**\n停車場：{loc}\n進場時間：{arrive}"
            if amount:
                entry += f"\n目前費用：{amount} 元"

            # ParkBoss 路邊欠費（額外資訊）
            pb = parkboss_debts.get(plate)
            if pb and pb.bills:
                cities = sorted(set(b.city for b in pb.bills))
                entry += f"\n路邊欠費：{pb.total_count} 筆 共 {pb.total_amount:,} 元（{'、'.join(cities)}）"

            lines.append(entry)

    embed = {
        "title": f"發現黑名單車輛在場（{len(matches)} 台）",
        "description": "\n\n".join(lines)[:4000],
        "color": 0xE94560,
        "footer": {"text": f"uTagGo 即時通報 · {_machine_tag()} | {now}"},
    }

    if role_id:
        content = f"<@&{role_id}>"
        mentions = {"roles": [role_id]}
    else:
        content = None
        mentions = None

    return send_message(content=content, embeds=[embed],
                        webhook_url=webhook_url, allowed_mentions=mentions)


# ═══════════════════════════════════════════════════════════════
#  1b. ParkBoss 批次掃描 — 即時單筆警報 & 完整摘要
# ═══════════════════════════════════════════════════════════════

def send_parkboss_single_alert(r, bills: list | None = None,
                               webhook_url: str = PARKBOSS_WEBHOOK_URL,
                               role_id: str = ALERT_ROLE_ID) -> bool:
    """ParkBoss 查到黑名單車輛有符合條件的路邊停車單時，立即推送到專屬 Discord 頻道。"""
    target_bills = bills if bills is not None else r.today_bills()
    if not r or not target_bills:
        return True

    now = datetime.now().strftime("%Y/%m/%d %H:%M:%S")
    cities = "、".join(sorted(set(b.city for b in target_bills)))
    day_amount = sum(int(float(b.pay_amount or 0)) for b in target_bills)
    lines = [
        f"**車牌：{r.plate}**",
        f"縣市：{cities}",
        f"當日筆數：{len(target_bills)} 筆（金額 {day_amount:,} 元）",
        "",
    ]
    for b in target_bills[:8]:
        hrs = f" / 時數 {b.parking_hours}h" if b.parking_hours else ""
        lines.append(f"- {b.city} | 停車日期 {b.parking_date}{hrs} | {b.pay_amount} 元 | 單號 `{b.bill_no}`")
    if len(target_bills) > 8:
        lines.append(f"… 另有 {len(target_bills) - 8} 筆")

    embed = {
        "title": f"北部當日路邊停車 — {r.plate}",
        "description": "\n".join(lines)[:4000],
        "color": 0xFF9F0A,
        "footer": {"text": f"ParkBoss 路邊停車通報 · {_machine_tag()} | {now}"},
    }
    content = f"<@&{role_id}>"
    mentions = {"roles": [role_id]}
    return send_message(content=content, embeds=[embed],
                        webhook_url=webhook_url, allowed_mentions=mentions)


def send_parkboss_alert(results: list, webhook_url: str = PARKBOSS_WEBHOOK_URL,
                        role_id: str = ALERT_ROLE_ID,
                        report_path: str | None = None) -> bool:
    """
    ParkBoss 批次掃描發現黑名單車輛有路邊停車費時通知。
    優先列出「待繳停車單（近期路邊停車）」，依最新停車日期由新到舊排序。
    """
    hits = [r for r in results if r.bills]
    if not hits:
        return True

    active_hits = [r for r in hits if r.active_bills]
    reminder_only = [r for r in hits if not r.active_bills]

    active_hits.sort(key=lambda r: (r.latest_parking_date, r.total_amount), reverse=True)
    reminder_only.sort(key=lambda r: (r.latest_parking_date, r.total_amount), reverse=True)

    now = datetime.now().strftime("%Y/%m/%d %H:%M:%S")
    lines = []

    if active_hits:
        lines.append(f"**🅿️ 待繳停車單（近期路邊停車）：{len(active_hits)} 台**")
        for r in active_hits[:20]:
            cities = "、".join(r.cities)
            latest = r.latest_parking_date or "未知日期"
            lines.append(
                f"🚗 **{r.plate}** | 📍 {cities} | 📅 {latest} | 💰 {len(r.active_bills)} 筆待繳（共 {r.total_count} 筆 ${r.total_amount:,}）"
            )
        if len(active_hits) > 20:
            lines.append(f"… 另有 {len(active_hits) - 20} 台待繳車輛，請見完整 CSV 報表")

    if reminder_only:
        if lines:
            lines.append("")
        lines.append(f"**⚠️ 僅有歷史催繳單：{len(reminder_only)} 台**")
        show_n = 10 if active_hits else 20
        for r in reminder_only[:show_n]:
            cities = "、".join(r.cities)
            latest = r.latest_parking_date or "未知日期"
            lines.append(
                f"🚗 **{r.plate}** | 📍 {cities} | 📅 {latest} | 💰 {r.total_count} 筆催繳 ${r.total_amount:,}"
            )
        if len(reminder_only) > show_n:
            lines.append(f"… 另有 {len(reminder_only) - show_n} 台催繳車輛，請見完整 CSV 報表")

    if report_path:
        lines.append(f"\n📄 完整報表：`{report_path}`")

    embed = {
        "title": f"🅿️ ParkBoss 掃描發現 {len(hits)} 台有停車費紀錄（待繳 {len(active_hits)} 台）",
        "description": "\n".join(lines)[:4000],
        "color": 0xFF9F0A if active_hits else 0x5865F2,
        "footer": {"text": f"ParkBoss 停車我最大 | {now}"},
    }

    # 有「近期待繳停車單」時 @身分組，避免純歷史催繳洗版
    if active_hits:
        content = f"<@&{role_id}>"
        mentions = {"roles": [role_id]}
    else:
        content = None
        mentions = None

    return send_message(content=content, embeds=[embed],
                        webhook_url=webhook_url, allowed_mentions=mentions)


def send_fortune88_alert(r, webhook_url: str = FORTUNE88_WEBHOOK_URL,
                         role_id: str = ALERT_ROLE_ID) -> bool:
    """Fortune88 台灣聯通停車場查到黑名單車輛在場時，即時推送到 Discord 頻道。"""
    if not r or not r.matches:
        return True

    now = datetime.now().strftime("%Y/%m/%d %H:%M:%S")
    lines = [f"**車牌：{r.plate}**", ""]
    for m in r.matches[:10]:
        lines.append(f"- {m.field_name} | 入場 {m.in_time}")
    if len(r.matches) > 10:
        lines.append(f"… 另有 {len(r.matches) - 10} 個停車場")

    embed = {
        "title": f"台灣聯通停車場 — 發現 {r.plate} 在場",
        "description": "\n".join(lines)[:4000],
        "color": 0x3498DB,
        "footer": {"text": f"Fortune88 台灣聯通通報 · {_machine_tag()} | {now}"},
    }
    content = f"<@&{role_id}>"
    mentions = {"roles": [role_id]}
    return send_message(content=content, embeds=[embed],
                        webhook_url=webhook_url, allowed_mentions=mentions)


def send_fortune88_cycle_done(total: int, found: int, errors: int,
                              elapsed: float, qps: float,
                              webhook_url: str = FORTUNE88_WEBHOOK_URL) -> bool:
    """Fortune88 每輪批次查詢完成摘要報告。"""
    now = datetime.now().strftime("%Y/%m/%d %H:%M:%S")
    mins = elapsed / 60
    title = (f"台灣聯通掃描完成 — 發現 {found} 台在場" if found > 0
             else "台灣聯通掃描完成 — 無命中車輛")
    color = 0x3498DB if found > 0 else 0x2ECC71
    desc_lines = [
        f"查詢：{total} 筆 | 耗時：{mins:.1f} 分鐘 | 速度：{qps:.1f} 筆/秒",
        f"命中：{found} 台 | 失敗：{errors} 筆",
        f"時間：{now}",
    ]
    embed = {
        "title": title,
        "description": "\n".join(desc_lines),
        "color": color,
        "footer": {"text": f"Fortune88 台灣聯通監控 · {_machine_tag()}"},
    }
    return send_message(content=None, embeds=[embed], webhook_url=webhook_url)


def send_luckyparking_alert(r, webhook_url: str = LUCKYPARKING_WEBHOOK_URL,
                            role_id: str = ALERT_ROLE_ID) -> bool:
    """Lucky Parking 查到黑名單車輛在場時，即時推送到 Discord。"""
    if not r or not r.match:
        return True

    now = datetime.now().strftime("%Y/%m/%d %H:%M:%S")
    m = r.match
    lines = [
        f"**車牌：{m.plate}**",
        f"停車場：{m.parking_name}",
        f"進場時間：{m.check_in_date} {m.check_in_time}",
        f"累計時間：{m.accumulated_time}",
    ]

    embed = {
        "title": f"Lucky Parking — 發現 {m.plate} 在場",
        "description": "\n".join(lines)[:4000],
        "color": 0x10B981,
        "footer": {"text": f"Lucky Parking 通報 · {_machine_tag()} | {now}"},
    }
    content = f"<@&{role_id}>"
    mentions = {"roles": [role_id]}
    return send_message(content=content, embeds=[embed],
                        webhook_url=webhook_url, allowed_mentions=mentions)


def send_luckyparking_cycle_done(total: int, found: int, errors: int,
                                 elapsed: float, qps: float,
                                 webhook_url: str = LUCKYPARKING_WEBHOOK_URL) -> bool:
    """Lucky Parking 每輪批次查詢完成摘要報告。"""
    now = datetime.now().strftime("%Y/%m/%d %H:%M:%S")
    mins = elapsed / 60
    title = (f"Lucky Parking 掃描完成 — 發現 {found} 台在場" if found > 0
             else "Lucky Parking 掃描完成 — 無命中車輛")
    color = 0x10B981 if found > 0 else 0x2ECC71
    desc_lines = [
        f"查詢：{total} 筆 | 耗時：{mins:.1f} 分鐘 | 速度：{qps:.1f} 筆/秒",
        f"命中：{found} 台 | 失敗：{errors} 筆",
        f"時間：{now}",
    ]
    embed = {
        "title": title,
        "description": "\n".join(desc_lines),
        "color": color,
        "footer": {"text": f"Lucky Parking 監控 · {_machine_tag()}"},
    }
    return send_message(content=None, embeds=[embed], webhook_url=webhook_url)


def send_govparking_alert(r, webhook_url: str = WEBHOOK_URL,
                          role_id: str = ALERT_ROLE_ID) -> bool:
    """雙北路邊停車費查到黑名單車輛有當日停車費時，即時推送到 Discord（跟 uTagGo 同格式）。"""
    if not r or not r.bills:
        return True

    now = datetime.now().strftime("%Y/%m/%d %H:%M:%S")
    cities = "、".join(r.cities)
    lines = [
        f"**車牌：{r.plate}**",
        f"縣市：{cities}",
        f"當日停車費：{len(r.bills)} 筆（金額 {r.total_amount:,} 元）",
        "",
    ]
    for b in r.bills[:8]:
        hrs = f" / 時數 {b.parking_hours}h" if b.parking_hours else ""
        lines.append(f"- {b.city} | 停車日期 {b.parking_date}{hrs} | {b.pay_amount} 元 | 單號 `{b.bill_no}`")
    if len(r.bills) > 8:
        lines.append(f"… 另有 {len(r.bills) - 8} 筆")

    embed = {
        "title": f"雙北當日停車費 — 發現 {r.plate}",
        "description": "\n".join(lines)[:4000],
        "color": 0x8B5CF6,
        "footer": {"text": f"雙北停車費查詢 · {_machine_tag()} | {now}"},
    }
    content = f"<@&{role_id}>"
    mentions = {"roles": [role_id]}
    return send_message(content=content, embeds=[embed],
                        webhook_url=webhook_url, allowed_mentions=mentions)


def send_govparking_cycle_done(total: int, found: int, errors: int,
                               elapsed: float, qps: float,
                               webhook_url: str = WEBHOOK_URL) -> bool:
    """雙北停車費每輪批次查詢完成摘要報告。"""
    now = datetime.now().strftime("%Y/%m/%d %H:%M:%S")
    mins = elapsed / 60
    title = (f"雙北停車費掃描完成 — 發現 {found} 台有未繳" if found > 0
             else "雙北停車費掃描完成 — 無未繳車輛")
    color = 0x8B5CF6 if found > 0 else 0x2ECC71
    desc_lines = [
        f"查詢：{total} 筆 | 耗時：{mins:.1f} 分鐘 | 速度：{qps:.1f} 筆/秒",
        f"命中：{found} 台 | 失敗：{errors} 筆",
        f"時間：{now}",
    ]
    embed = {
        "title": title,
        "description": "\n".join(desc_lines),
        "color": color,
        "footer": {"text": f"雙北停車費監控 · {_machine_tag()}"},
    }
    return send_message(content=None, embeds=[embed], webhook_url=webhook_url)


def send_parkboss_cycle_done(total: int, found_active: int, found_total: int,
                             errors: int, elapsed: float, qps: float,
                             report_path: str | None = None,
                             scope_label: str = "北部 7 縣市（僅當日）",
                             webhook_url: str = PARKBOSS_WEBHOOK_URL) -> bool:
    """ParkBoss 每輪批次查詢完成摘要報告（發送到路邊停車專屬頻道）。"""
    now = datetime.now().strftime("%Y/%m/%d %H:%M:%S")
    mins = elapsed / 60

    if found_active > 0:
        title = f"路邊停車掃描完成 — 發現 {found_active} 台當日停車"
        color = 0xFF9F0A
    else:
        title = "路邊停車掃描完成 — 無當日命中車輛"
        color = 0x2ECC71

    fail_rate = errors / max(total, 1) * 100
    stability = "極佳" if fail_rate < 1 else ("正常" if fail_rate < 5 else "不穩定")

    desc_lines = [
        f"範圍：{scope_label}",
        f"查詢：{total:,} 筆 | 耗時：{mins:.1f} 分鐘 | 速度：{qps:.1f} 筆/秒",
        f"當日命中：{found_active} 台 | 失敗：{errors} 筆 | 穩定度：{stability}",
        f"時間：{now}",
    ]
    if report_path:
        desc_lines.append(f"報表：`{report_path}`")

    embed = {
        "title": title,
        "description": "\n".join(desc_lines),
        "color": color,
        "footer": {"text": f"ParkBoss 路邊停車監控 · {_machine_tag()}"},
    }
    return send_message(content=None, embeds=[embed], webhook_url=webhook_url)


# ═══════════════════════════════════════════════════════════════
#  2. 每輪完成報告 — 進度 + 穩定度
# ═══════════════════════════════════════════════════════════════

def send_cycle_done(total: int, found: int, errors: int,
                    elapsed: float, qps: float,
                    blocks: int = 0, workers_alive: int = 0,
                    workers_total: int = 0,
                    webhook_url: str = WEBHOOK_URL) -> bool:
    """
    每輪查詢完成的摘要報告。

    包含：查了幾筆、找到幾台、速度、耗時、穩定度（失敗率、被限流次數、Worker 存活數）
    """
    now = datetime.now().strftime("%Y/%m/%d %H:%M:%S")
    mins = elapsed / 60

    # 狀態判斷
    if found > 0:
        title = f"uTagGo 查詢完成 — 發現 {found} 台黑名單"
        color = 0xE94560
    else:
        title = "uTagGo 查詢完成 — 未發現黑名單"
        color = 0x2ECC71

    # 穩定度指標
    fail_rate = errors / max(total, 1) * 100
    if fail_rate < 1:
        stability = "極佳"
    elif fail_rate < 5:
        stability = "正常"
    else:
        stability = "不穩定"

    desc_lines = [
        f"查詢：{total:,} 筆 | 耗時：{mins:.1f} 分鐘 | 速度：{qps:.1f} 筆/秒",
        f"找到：{found} 台 | 失敗：{errors} 筆 | 限流：{blocks} 次",
        f"Worker：{workers_alive}/{workers_total} 存活 | 穩定度：{stability}（失敗率 {fail_rate:.1f}%）",
        f"時間：{now}",
    ]

    embed = {
        "title": title,
        "description": "\n".join(desc_lines),
        "color": color,
        "footer": {"text": f"uTagGo 黑名單監控 · {_machine_tag()}"},
    }

    return send_message(content=None, embeds=[embed], webhook_url=webhook_url)


# ═══════════════════════════════════════════════════════════════
#  3. 系統錯誤
# ═══════════════════════════════════════════════════════════════

def send_error_notice(error_msg: str, webhook_url: str = WEBHOOK_URL) -> bool:
    """系統異常時才發。"""
    embed = {
        "title": "系統錯誤",
        "description": f"```\n{error_msg[:1900]}\n```",
        "color": 0xFF0000,
        "footer": {"text": datetime.now().strftime("%Y/%m/%d %H:%M:%S")},
    }
    return send_message(content=None, embeds=[embed], webhook_url=webhook_url)


# ═══════════════════════════════════════════════════════════════
#  相容舊介面（run_batch.py 會呼叫的）
# ═══════════════════════════════════════════════════════════════

def send_cycle_start(total_plates: int, workers: int, cycle: int,
                     webhook_url: str = WEBHOOK_URL) -> bool:
    """開始通知 — 發 Discord embed。"""
    import datetime
    now = datetime.datetime.now().strftime("%Y/%m/%d %H:%M")
    embed = {
        "title": f"🚗 第 {cycle} 輪查詢開始",
        "description": f"車牌 {total_plates} 筆 | Worker {workers} 個",
        "color": 0x3498db,
        "footer": {"text": now},
    }
    return send_message(embeds=[embed], webhook_url=webhook_url)


def send_progress(done: int, total: int, qps: float, found: int, errors: int,
                  webhook_url: str = WEBHOOK_URL) -> bool:
    """進度通知 — 靜默（完成時才發一次完整報告）。"""
    return True
