"""
uTagGo 批次查詢排程器
支援從 DBF 黑名單或 watchlist.txt 載入車牌，
可指定隨機抽取筆數，每輪重新抽樣。

用法:
    python run_batch.py                        # DBF 全部車牌，持續排程
    python run_batch.py --count 5000           # 隨機抽 5,000 筆
    python run_batch.py --count 500 --once     # 抽 500 筆，只跑一次
    python run_batch.py --source watchlist     # 改用 watchlist.txt
    python run_batch.py --interval 15          # 每 15 分鐘
    python run_batch.py --users 8              # 8 個瀏覽器
"""

from __future__ import annotations

import asyncio
import argparse
import csv
import gc
import os
import sys
import time
import logging
from datetime import datetime, timedelta
from pathlib import Path

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)

from batch_processor import BatchProcessor, MatchResult
from plate_reader import (
    load_plates_from_dbf, sample_plates, dbf_info, DEFAULT_DBF,
    load_pool, load_priority, remove_priority, sample_with_priority, plate_key,
)
from proxy_manager import load_proxies, partition_proxies_for_machine
from traffic_tracker import tracker as traffic_tracker
from discord_notifier import (
    send_blacklist_alert, send_error_notice,
    send_cycle_start, send_progress, send_cycle_done,
    send_parkboss_alert, send_parkboss_single_alert, send_parkboss_cycle_done,
    send_fortune88_alert, send_fortune88_cycle_done,
    send_luckyparking_alert, send_luckyparking_cycle_done,
    send_govparking_alert, send_govparking_cycle_done,
)
from firebase_sync import init_sync, get_sync, shutdown_sync

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

WATCHLIST_PATH = Path(__file__).parent / "watchlist.txt"
STABILITY_CSV = Path(__file__).parent / "logs" / "stability_history.csv"
STOP_AFTER_CYCLE_FLAG = Path(__file__).parent / "logs" / "stop_after_cycle.flag"
STOP_AFTER_CYCLE_FLAG_PB = Path(__file__).parent / "logs" / "stop_after_cycle_pb.flag"
# 記錄這次路邊停車刷新後已經查過哪些車牌（同一次刷新只查一遍）
PB_WINDOW_FILE = Path(__file__).parent / "logs" / "pb_window.json"
STABILITY_HEADERS = [
    "時間", "平台", "輪次", "總筆數", "成功筆數", "失敗筆數",
    "成功率%", "被限流次數", "自動過驗證", "Worker存活",
    "命中數", "耗時(分)", "速度(筆/秒)",
]

# 營業時間設定（只在這個時段查 uTagGo）
OPERATING_HOUR_START = 9
OPERATING_HOUR_END = 22


def is_within_operating_hours() -> bool:
    """檢查目前時間是否在營業時段（09:00-22:00）內。"""
    now = datetime.now()
    return OPERATING_HOUR_START <= now.hour < OPERATING_HOUR_END


def seconds_until_next_operating_start() -> float:
    """計算距離下一個營業時段開始還有幾秒。"""
    now = datetime.now()
    if now.hour < OPERATING_HOUR_START:
        target = now.replace(hour=OPERATING_HOUR_START, minute=0, second=0, microsecond=0)
    else:
        target = (now + timedelta(days=1)).replace(hour=OPERATING_HOUR_START, minute=0, second=0, microsecond=0)
    return max(0, (target - now).total_seconds())


def record_stability(
    platform: str,
    cycle: int,
    total: int,
    errors: int,
    blocks: int,
    challenges_cleared: int,
    workers_alive: int,
    workers_total: int,
    found: int,
    elapsed: float,
    qps: float,
) -> Path:
    """將每一輪的成功率與被封鎖/限流統計追加寫入 logs/stability_history.csv。"""
    STABILITY_CSV.parent.mkdir(parents=True, exist_ok=True)
    need_header = not STABILITY_CSV.exists() or STABILITY_CSV.stat().st_size == 0
    ok_count = max(total - errors, 0)
    success_rate = ok_count * 100.0 / max(total, 1)
    row = [
        datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        platform,
        cycle,
        total,
        ok_count,
        errors,
        f"{success_rate:.1f}%",
        blocks,
        challenges_cleared,
        f"{workers_alive}/{workers_total}" if workers_total > 0 else "-",
        found,
        f"{elapsed / 60:.1f}",
        f"{qps:.2f}",
    ]
    with STABILITY_CSV.open("a", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        if need_header:
            w.writerow(STABILITY_HEADERS)
        w.writerow(row)
    return STABILITY_CSV


def load_watchlist(path: Path = WATCHLIST_PATH) -> list[str]:
    """載入 watchlist.txt 車牌清單（舊格式，向下相容）。"""
    if not path.exists():
        logger.error("找不到 watchlist: %s", path)
        return []

    plates = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        plate = line.upper().strip()
        if plate:
            plates.append(plate)

    seen = set()
    unique = []
    for p in plates:
        key = p.replace("-", "")
        if key not in seen:
            seen.add(key)
            unique.append(p)

    return unique


def load_plates(source: str, count: int | None, dbf_path: str | None) -> list[str]:
    """根據來源和筆數載入車牌。每次呼叫都重新隨機抽樣。"""
    if source == "watchlist":
        plates = load_watchlist()
        label = "watchlist.txt"
    else:
        path = Path(dbf_path) if dbf_path else DEFAULT_DBF
        plates, n_prio = sample_with_priority(count, path)
        total = len(load_pool(path))
        if n_prio:
            logger.info("📥 新匯入車牌 %d 筆排在本輪最前面優先查詢", n_prio)
        if count and 0 < count < total:
            logger.info("📋 從黑名單 %d 筆中抽取 %d 筆", total, count)
        else:
            logger.info("📋 載入黑名單全部 %d 筆（已隨機打散）", total)
        return plates

    if count and 0 < count < len(plates):
        import random
        plates = random.sample(plates, count)
        logger.info("📋 從 %s 的 %d 筆中隨機抽取 %d 筆", label, len(plates), count)
    else:
        logger.info("📋 從 %s 載入 %d 筆", label, len(plates))

    return plates


async def run_one_cycle(
    plates: list[str],
    num_users: int = 1,
    headless: bool = False,
    turbo: bool = False,
    slow: bool = False,
    cycle: int = 1,
    tabs: int = 3,
    target: int = 2000,
    use_proxy: bool = True,
    processor: BatchProcessor | None = None,
    pb_cache: dict | None = None,
    boot_event: asyncio.Event | None = None,
    boot_state: dict | None = None,
) -> dict:
    """執行一次完整的批次查詢循環。支援傳入持久化 BatchProcessor 跨輪熱複用（0 秒啟動、0 啟動流量）。"""
    start_time = time.time()
    total = len(plates)
    found: dict[str, dict] = {}
    error_count = 0
    own_processor = processor is None

    mode = "headless" if headless else "visible"
    logger.info(f"=" * 60)
    logger.info(f"開始批次查詢: {total} 筆車牌 ({mode})")
    logger.info(f"設定: {num_users} 位模擬使用者同時查詢")
    logger.info(f"=" * 60)

    # Discord: 開始通知
    send_cycle_start(total, num_users, cycle)

    # 記錄已即時推送過的車牌，避免重複通知
    alerted_plates: set[str] = set()
    pending_alert_tasks: list[asyncio.Task] = []
    parkboss_debts: dict = {}

    async def _notify_match_immediately(match_info: dict):
        """查到黑名單車輛的當下，馬上查 ParkBoss（自動複用同輪北部快取，僅補查剩餘縣市）並即時推送 Discord。"""
        plate = match_info["plate"]
        pb_map = {}
        try:
            from parkboss import query_plate_all_cities, CITIES, NORTH_CITIES
            cached_pb = pb_cache.get(plate) if pb_cache is not None else None
            if cached_pb is not None and cached_pb.success:
                north_set = set(NORTH_CITIES)
                rest_cities = [c for c in CITIES if c not in north_set]
                pb = await query_plate_all_cities(plate, cities=rest_cities, seed_result=cached_pb)
            else:
                pb = await query_plate_all_cities(plate)
            if pb.bills:
                parkboss_debts[plate] = pb
                pb_map[plate] = pb
                logger.info(f"  💰 {plate}: {pb.total_count} 筆欠費，共 {pb.total_amount} 元")
        except Exception as e:
            logger.warning(f"  ParkBoss 即時查詢失敗 ({plate}): {e}")
        try:
            await asyncio.to_thread(send_blacklist_alert, [match_info], parkboss_debts=pb_map)
            logger.info(f"  📣 已即時推送 {plate} 到 Discord")
        except Exception as e:
            logger.warning(f"  Discord 即時推送失敗 ({plate}): {e}")

    def on_match(result: MatchResult):
        """有結果時的回呼：相似車牌只記 log，完全匹配立即推送 Discord。"""
        if not result.has_exact:
            return
        match_info = {
            "plate": result.query_plate,
            "records": result.exact_records,
        }
        found[result.query_plate] = match_info
        locations = ", ".join(r["channel_name"] for r in result.exact_records)
        logger.info(f"  🚨 找到黑名單車輛 {result.query_plate} → {locations}")

        if result.query_plate not in alerted_plates:
            alerted_plates.add(result.query_plate)
            pending_alert_tasks.append(asyncio.create_task(_notify_match_immediately(match_info)))

    # Discord 進度通知：每 25% 發一次
    _last_pct_reported = 0

    def on_progress(done: int, total: int, qps: float):
        nonlocal _last_pct_reported
        pct = done * 100 // max(total, 1)
        logger.info(f"  進度: {done}/{total} ({pct}%) | 速度: {qps:.2f} 筆/秒")

        # 每 25% 發一次 Discord 進度
        milestone = (pct // 25) * 25
        if milestone > _last_pct_reported and milestone > 0:
            _last_pct_reported = milestone
            try:
                send_progress(done, total, qps, len(found), error_count)
            except Exception:
                pass

    def on_start_msg(msg: str):
        logger.info(f"  {msg}")

    if own_processor:
        proxies = load_proxies() if use_proxy else [{"name": "direct", "url": None}]
        if use_proxy and len(proxies) > 1 and cycle > 1:
            offset = ((cycle - 1) * num_users) % len(proxies)
            proxies = proxies[offset:] + proxies[:offset]
            logger.info(f"  本輪 IP 輪替起始: {proxies[0]['name']}（共 {len(proxies)} 顆可用）")
        processor = BatchProcessor(num_users, headless=headless, turbo=turbo, slow=slow,
                                   tabs=tabs, target_per_30min=target,
                                   proxies=proxies)
    try:
        if own_processor:
            await processor.start(progress_callback=on_start_msg)
        else:
            await processor.ensure_ready(progress_callback=on_start_msg)
        startup_secs = time.time() - start_time
        if boot_state is not None:
            boot_state["utaggo_ok"] = True
        if boot_event is not None:
            boot_event.set()

        def on_blocked(index: int, plate: str, pause: float):
            ts = datetime.now().strftime("%H:%M:%S")
            if plate == "IP_BLOCKED":
                msg = f"[{ts}] ❌ IP 被 Cloudflare 硬封鎖！Worker 自動換 IP"
            elif pause == 0:
                msg = f"[{ts}] {plate:10s} !! Cloudflare 驗證中，等通過後重查"
            else:
                msg = (f"[{ts}] {plate:10s} !! 驗證未自動通過，暫停 {pause:.0f} 秒"
                       f"（降速到 {processor.limiter.rate:.2f} 筆/秒）")
            print(f"  {msg}", flush=True)

        def on_result(done: int, total: int, qps: float, result: MatchResult):
            """每筆查詢完成後單一管道即時輸出（避免同時寫 stderr+stdout 造成面板重複解析與命中數翻倍）。"""
            nonlocal error_count
            pct = done * 100 // max(total, 1)
            plate = result.query_plate
            ts = datetime.now().strftime("%H:%M:%S")

            if result.error:
                error_count += 1
                line = f"[{ts}] [{done}/{total} {pct}%] {plate:10s} X FAIL: {result.error[:50]}"
            elif result.has_exact:
                locs = ", ".join(r["channel_name"] for r in result.exact_records[:2])
                line = f"[{ts}] [{done}/{total} {pct}%] {plate:10s} >>> FOUND! {locs}"
            else:
                line = f"[{ts}] [{done}/{total} {pct}%] {plate:10s} -- not found"

            print(f"  {line}", flush=True)

            hs = get_sync()
            if hs:
                hs.set_qps(qps)
                if not result.error:
                    hs.mark_done(plate)
                if result.has_exact:
                    hs.mark_found(plate, ", ".join(r["channel_name"] for r in result.exact_records[:2]))

            if done % max(total // 10, 50) == 0 or done == total:
                eta = (total - done) / max(qps, 0.01)
                tb = getattr(processor, 'total_bytes', 0)
                summary = (f"  === {qps:.2f}/s | ETA {eta:.0f}s"
                           f" | found={len(found)} err={error_count}"
                           f" blocked={processor.limiter.blocks}"
                           f" bytes={tb} ===")
                print(summary, flush=True)

        query_start = time.time()
        results = await processor.process_batch(
            plates, on_match=on_match, on_progress=on_progress,
            on_result=on_result, on_blocked=on_blocked,
        )
        query_secs = time.time() - query_start

        if processor.fatal_error:
            elapsed = time.time() - start_time
            msg = (f"查詢中斷：{processor.fatal_error}"
                   f"（已完成 {len(results)}/{total} 筆）")
            logger.error(msg)
            send_error_notice(msg)
            try:
                record_stability(
                    platform="uTagGo",
                    cycle=cycle,
                    total=total,
                    errors=total - len([r for r in results if r and not r.error]),
                    blocks=processor.limiter.blocks,
                    challenges_cleared=processor.challenges_cleared,
                    workers_alive=len([w for w in processor._workers if w.is_alive]),
                    workers_total=len(processor._workers),
                    found=len(found),
                    elapsed=elapsed,
                    qps=len(results) / max(query_secs, 1),
                )
            except Exception:
                pass
            return {"total": total, "matches": list(found.values()),
                    "errors": total - len(results), "elapsed": elapsed}

        # 失敗的車牌重查一次
        failed = [r.query_plate for r in results if r.error]
        if failed:
            logger.info(f"  {len(failed)} 筆查詢失敗，重查一次...")
            print(f"\n  === 重查 {len(failed)} 筆失敗車牌 ===")
            retry = await processor.process_batch(failed, on_match=on_match,
                                                  on_result=on_result,
                                                  on_blocked=on_blocked)
            still_failed = {r.query_plate for r in retry if r.error}
            failed = [p for p in failed if p in still_failed]

        elapsed = time.time() - start_time
        qps = total / max(query_secs, 1)
        matches = list(found.values())

        workers_alive = len([w for w in processor._workers if w.is_alive])
        workers_total = len(processor._workers)
        blocks = processor.limiter.blocks

        logger.info(f"=" * 60)
        logger.info(f"批次查詢完成!")
        logger.info(f"  總筆數: {total}")
        logger.info(f"  找到黑名單車輛: {len(matches)}")
        logger.info(f"  最終失敗: {len(failed)}")
        logger.info(f"  Cloudflare 被限流: {blocks} 次"
                    f"（自動通過 {processor.challenges_cleared} 次）")
        logger.info(f"  Worker 存活: {workers_alive}/{workers_total}")
        logger.info(f"  Chrome 啟動: {startup_secs:.0f} 秒")
        logger.info(f"  查詢耗時: {query_secs:.0f} 秒 → 速度 {qps:.2f} 筆/秒"
                    f"（約 {qps * 1800:,.0f} 筆/30分鐘）")
        logger.info(f"  總耗時: {elapsed:.0f} 秒 ({elapsed/60:.1f} 分鐘)")
        if failed:
            logger.warning(f"  未查成功的車牌: {', '.join(failed[:20])}")
        logger.info(f"=" * 60)

        # 等待所有即時 Discord 推送任務完成
        if pending_alert_tasks:
            await asyncio.gather(*pending_alert_tasks, return_exceptions=True)

        # Discord: 完成摘要（含穩定度）
        send_cycle_done(total, len(matches), len(failed), elapsed, qps,
                        blocks=blocks, workers_alive=workers_alive,
                        workers_total=workers_total)

        # 記錄本輪穩定度到 logs/stability_history.csv
        try:
            record_stability(
                platform="uTagGo",
                cycle=cycle,
                total=total,
                errors=len(failed),
                blocks=blocks,
                challenges_cleared=processor.challenges_cleared,
                workers_alive=workers_alive,
                workers_total=workers_total,
                found=len(matches),
                elapsed=elapsed,
                qps=qps,
            )
        except Exception as e:
            logger.warning(f"寫入穩定度紀錄失敗: {e}")

        # 補推任何未在即時推送階段發出的命中車輛（保險起見）
        unalerted = [m for m in matches if m["plate"] not in alerted_plates]
        if unalerted:
            send_blacklist_alert(unalerted, parkboss_debts=parkboss_debts)

        # 記錄本輪流量到持久化流量追蹤器
        try:
            tb = getattr(processor, 'total_bytes', 0)
            traffic_tracker.record_session(
                bytes_used=tb,
                queries=total - len(failed),
                platform="utaggo",
                cycle=cycle,
                duration_secs=elapsed,
            )
        except Exception as e:
            logger.warning(f"流量記錄失敗: {e}")

        return {
            "total": total,
            "matches": matches,
            "errors": len(failed),
            "elapsed": elapsed,
            "parkboss_debts": parkboss_debts,
        }

    except Exception as e:
        err_msg = str(e)
        elapsed = time.time() - start_time
        from batch_processor import FirewallBlockedError
        if isinstance(e, FirewallBlockedError):
            logger.error(f"🔥 {err_msg}")
        elif "IP" in err_msg and ("封鎖" in err_msg or "blocked" in err_msg.lower()):
            logger.error(f"❌ {err_msg}")
            logger.error("建議：等待 10-30 分鐘後重試，或設定新的 Proxy")
        else:
            logger.error(f"批次查詢失敗: {e}", exc_info=True)
        send_error_notice(err_msg)
        try:
            record_stability(
                platform="uTagGo",
                cycle=cycle,
                total=total,
                errors=total,
                blocks=processor.limiter.blocks,
                challenges_cleared=processor.challenges_cleared,
                workers_alive=0,
                workers_total=num_users,
                found=len(found),
                elapsed=elapsed,
                qps=0.0,
            )
        except Exception:
            pass
        return {"total": total, "matches": [], "errors": total, "elapsed": elapsed,
                "ip_blocked": "封鎖" in err_msg or "blocked" in err_msg.lower()}

    finally:
        if boot_event is not None and not boot_event.is_set():
            boot_event.set()
        if own_processor:
            await processor.close()


async def run_parkboss_cycle(
    plates: list[str],
    concurrency: int = 14,
    cycle: int = 1,
    emit_panel_progress: bool = True,
    north_only: bool = True,
    today_only: bool = True,
    pb_cache: dict | None = None,
    wait_boot_event: asyncio.Event | None = None,
    boot_state: dict | None = None,
) -> dict:
    """執行一次 ParkBoss 路邊停車費批次查詢（預設：北部 7 縣市 + 僅篩選當天）。"""
    from parkboss import batch_query, save_report, NORTH_CITIES, CITIES

    # 雙平台模式下，先等 Chrome 分批啟動完畢再開始大量 HTTP 掃描，避免搶佔啟動期 CPU 與 Event Loop；
    # 若 uTagGo 啟動失敗，自動接管面板進度條避免畫面卡在「啟動中...」
    if wait_boot_event is not None:
        await wait_boot_event.wait()
        if boot_state is not None and not boot_state.get("utaggo_ok", False):
            emit_panel_progress = True

    target_cities = NORTH_CITIES if north_only else CITIES
    from datetime import timedelta
    from parkboss import PB_REFRESH_HOURS
    now_dt = datetime.now()
    today_str = now_dt.strftime("%Y-%m-%d")
    match_dates = [today_str]
    if now_dt.hour < max(PB_REFRESH_HOURS):
        # 21:02 之前的掃描：前一天的停車單也一起抓
        match_dates.append((now_dt - timedelta(days=1)).strftime("%Y-%m-%d"))
    alerted = _load_pb_alerted()
    new_alerted: set[str] = set()
    scope_label = (
        f"{'北部 7 縣市' if north_only else '全台 21 縣市'}"
        f"（{'停車日 ' + '、'.join(sorted(match_dates)) if today_only else '全部日期'}）"
    )

    total = len(plates)
    prefix = "" if emit_panel_progress else "[PB] "

    logger.info("=" * 60)
    logger.info(f"{prefix}開始 ParkBoss 批次查詢: {total:,} 筆車牌 | {scope_label}（並行 {concurrency}）")
    logger.info("=" * 60)

    found_matched = 0
    found_total = 0
    error_count = 0
    total_bytes = 0
    pb_alert_tasks: list[asyncio.Task] = []
    pb_alerted_plates: set[str] = set()

    # 邊查邊存進度：中途按停止再重開，會從沒查過的接著查，也不會重複通知
    from parkboss import pb_window_key
    window = pb_window_key()
    unsaved: list[str] = []
    sent: set[str] = set()

    async def _notify_pb_immediately(r, matched_bills):
        try:
            await asyncio.to_thread(send_parkboss_single_alert, r, bills=matched_bills)
            sent.update(_pb_bill_key(r.plate, b) for b in matched_bills)
            _save_pb_alerted(alerted | sent)
            logger.info(f"  📣 [PB] 已即時推送 {r.plate} 到路邊停車 Discord 頻道")
        except Exception as e:
            logger.warning(f"  [PB] Discord 即時推送失敗 ({r.plate}): {e}")

    def on_result(done: int, tot: int, qps: float, r):
        nonlocal found_matched, found_total, error_count, total_bytes
        if r.success:
            unsaved.append(r.plate)
            if len(unsaved) >= 100:
                # 最後這一筆的通知還沒排進去，留到下一批再存
                mark_pb_checked(unsaved[:-1], window, sorted(pb_alerted_plates))
                del unsaved[:-1]
        if pb_cache is not None and r.success:
            pb_cache[r.plate] = r
        pct = done * 100 // max(tot, 1)
        ts = datetime.now().strftime("%H:%M:%S")
        total_bytes += r.bytes_transferred

        if today_only:
            bills = [b for d in match_dates for b in r.today_bills(d)]
        else:
            bills = r.active_bills
        # 已經通知過的停車單（例如 17:10 那次就抓到的）不再算命中、不重複通知
        matched_bills = [b for b in bills if _pb_bill_key(r.plate, b) not in alerted]
        if r.success and matched_bills:
            new_alerted.update(_pb_bill_key(r.plate, b) for b in matched_bills)

        if not r.success:
            error_count += 1
            if emit_panel_progress:
                line = f"[{ts}] [{done}/{tot} {pct}%] {r.plate:10s} X FAIL: {r.error[:50]}"
            else:
                line = f"[{ts}] [PB {done}/{tot} {pct}%] {r.plate:10s} X FAIL: {r.error[:50]}"
        elif matched_bills:
            found_matched += 1
            found_total += 1
            cities = "、".join(sorted(set(b.city for b in matched_bills)))
            day_amt = sum(int(float(b.pay_amount or 0)) for b in matched_bills)
            bill_dates = "、".join(sorted({(b.parking_date or "")[:10] for b in matched_bills}))
            if emit_panel_progress:
                line = (
                    f"[{ts}] [{done}/{tot} {pct}%] {r.plate:10s} >>> FOUND! "
                    f"新停車單 {len(matched_bills)} 筆 ${day_amt:,} ({cities} {bill_dates})"
                )
            else:
                line = (
                    f"[{ts}] [PB] {r.plate:10s} >>> FOUND! "
                    f"新停車單 {len(matched_bills)} 筆 ${day_amt:,} ({cities} {bill_dates})"
                )
            # 篩到北部當日路邊停車，馬上推送到專屬 Discord 頻道！
            if r.plate not in pb_alerted_plates:
                pb_alerted_plates.add(r.plate)
                pb_alert_tasks.append(asyncio.create_task(_notify_pb_immediately(r, matched_bills)))
        else:
            if r.bills:
                found_total += 1
            if emit_panel_progress:
                line = f"[{ts}] [{done}/{tot} {pct}%] {r.plate:10s} -- not found"
            else:
                line = None

        if line:
            print(f"  {line}", flush=True)

        # 給面板「路邊停車速度表」用的精簡進度（面板會吃掉這行，不顯示在紀錄視窗）
        if done % 10 == 0 or done == tot:
            print(f"[PB_PROG] {done} {tot} {qps:.3f} {error_count} {found_matched}", flush=True)

        step = max(tot // 10, 50)
        if done % step == 0 or done == tot:
            eta = (tot - done) / max(qps, 0.01)
            if emit_panel_progress:
                summary = (
                    f"  === {qps:.2f}/s | ETA {eta:.0f}s"
                    f" | found={found_matched} err={error_count}"
                    f" blocked=0 bytes={total_bytes} ==="
                )
            else:
                summary = (
                    f"  === [PB] {done}/{tot} ({pct}%) | {qps:.2f}/s | ETA {eta:.0f}s"
                    f" | 當日命中={found_matched} err={error_count} ==="
                )
            print(summary, flush=True)

    try:
        results, stats = await batch_query(
            plates,
            concurrency=concurrency,
            on_result=on_result,
            cities=target_cities,
        )

        report_path = save_report(results, only_date=today_str if today_only else None)
        report_str = str(report_path.name) if report_path else None

        elapsed = stats["elapsed"]
        qps = stats["qps"]

        logger.info("=" * 60)
        logger.info(f"{prefix}ParkBoss 批次查詢完成! ({scope_label})")
        logger.info(f"  總筆數: {total:,}")
        logger.info(f"  當日北部命中: {found_matched} 台")
        logger.info(f"  查詢失敗: {stats['errors']} 筆")
        logger.info(f"  查詢耗時: {elapsed:.0f} 秒 ({elapsed/60:.1f} 分鐘) → 速度 {qps:.2f} 筆/秒")
        if report_path:
            logger.info(f"  完整報表: {report_path}")
        logger.info("=" * 60)

        # 等待所有即時 Discord 推送完成
        if pb_alert_tasks:
            await asyncio.gather(*pb_alert_tasks, return_exceptions=True)
        _save_pb_alerted(alerted | new_alerted)

        # 記錄本輪 ParkBoss 穩定度到 logs/stability_history.csv
        try:
            record_stability(
                platform="ParkBoss",
                cycle=cycle,
                total=total,
                errors=stats["errors"],
                blocks=0,
                challenges_cleared=0,
                workers_alive=concurrency,
                workers_total=concurrency,
                found=found_matched,
                elapsed=elapsed,
                qps=qps,
            )
        except Exception as e:
            logger.warning(f"寫入 ParkBoss 穩定度紀錄失敗: {e}")

        # 有查到北部當日車輛才發送該輪摘要到路邊停車頻道（沒查到不洗版）
        if found_matched > 0:
            send_parkboss_cycle_done(
                total=total,
                found_active=found_matched,
                found_total=found_total,
                errors=stats["errors"],
                elapsed=elapsed,
                qps=qps,
                report_path=report_str,
                scope_label=scope_label,
            )

        return {
            "total": total,
            "found_active": found_matched,
            "found_total": found_total,
            "errors": stats["errors"],
            "elapsed": elapsed,
            "report_path": str(report_path) if report_path else None,
            "ok_plates": [r.plate for r in results if r.success],
            "hit_plates": sorted(pb_alerted_plates),
        }
    except Exception as e:
        logger.error(f"ParkBoss 批次查詢失敗: {e}", exc_info=True)
        send_error_notice(f"ParkBoss 批次查詢失敗: {e}")
        return {"total": total, "found_active": 0, "found_total": 0, "errors": total, "elapsed": 0}


PB_MAX_PER_WINDOW = 5000  # 每次資料刷新最多查幾筆；名單更多時，下次刷新接著查後面的
PB_PLATES_FILE = Path(__file__).parent / "logs" / "pb_plates.json"  # 給面板左側顯示路邊名單用
PB_ALERTED_FILE = Path(__file__).parent / "logs" / "pb_alerted_bills.json"


def _pb_bill_key(plate: str, b) -> str:
    no = b.bill_no or f"{b.city}|{b.parking_hours}|{b.pay_amount}"
    day = (b.parking_date or "").strip().replace("/", "-")[:10]
    return f"{plate_key(plate)}|{day}|{no}"


def _load_pb_alerted() -> set[str]:
    import json as _json
    try:
        return set(_json.loads(PB_ALERTED_FILE.read_text(encoding="utf-8")))
    except (OSError, ValueError, TypeError):
        return set()


def _save_pb_alerted(keys: set[str]) -> None:
    """只留最近 3 天的停車單紀錄，檔案不會一直變大。"""
    import json as _json
    from datetime import timedelta
    cutoff = (datetime.now() - timedelta(days=3)).strftime("%Y-%m-%d")
    keep = sorted(k for k in keys if k.split("|")[1] >= cutoff)
    try:
        PB_ALERTED_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = PB_ALERTED_FILE.with_suffix(".tmp")
        tmp.write_text(_json.dumps(keep, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, PB_ALERTED_FILE)
    except OSError as e:
        logger.warning(f"寫入路邊停車已通知紀錄失敗: {e}")


def _pb_window_state() -> dict:
    import json as _json
    from parkboss import pb_window_key
    key = pb_window_key()
    try:
        d = _json.loads(PB_WINDOW_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        d = {}
    if d.get("window") != key:
        d = {"window": key, "checked": []}
    return d


def _pb_window_plates(pool: list[str], window: str) -> list[str]:
    """名單超過上限時，每次刷新輪流取一段，連續幾次刷新就能把整份名單查過一遍。"""
    n = len(pool)
    if n <= PB_MAX_PER_WINDOW:
        return list(pool)
    import hashlib
    order = sorted(pool, key=lambda p: hashlib.md5(plate_key(p).encode("utf-8")).hexdigest())
    at = datetime.strptime(window, "%Y-%m-%d %H:%M")
    start = (at.toordinal() * 2 + (1 if at.hour >= 12 else 0)) * PB_MAX_PER_WINDOW % n
    return (order + order)[start:start + PB_MAX_PER_WINDOW]


def pick_pb_batch(source: str, dbf_path: str | None, slot: str, split: bool) -> tuple[list[str], str]:
    """路邊停車每次刷新只查一遍：回傳 (這輪還沒查過的車牌, 刷新時段)。全部查過就印 [PB_IDLE] 給面板顯示倒數。"""
    from parkboss import pb_next_scan
    st = _pb_window_state()
    checked = set(st["checked"])
    pool = load_watchlist() if source == "watchlist" else load_pool(
        Path(dbf_path) if dbf_path else DEFAULT_DBF, target="parkboss")
    mine = _pb_window_plates(pool, st["window"])
    if split:
        # 兩台同時在跑：依車牌排序後單雙號各查一半
        idx = 0 if slot == "A" else 1
        mine = [p for i, p in enumerate(sorted(mine, key=plate_key)) if i % 2 == idx]
    todo = [p for p in mine if plate_key(p) not in checked]
    if len(pool) > PB_MAX_PER_WINDOW:
        logger.info(f"路邊停車：名單 {len(pool)} 筆，每次刷新最多查 {PB_MAX_PER_WINDOW} 筆，其餘下次刷新接著查")
    nxt = pb_next_scan()
    if todo:
        logger.info(f"路邊停車：{st['window']} 這次刷新還有 {len(todo)} 筆沒查，本輪查這些")
    else:
        logger.info(f"路邊停車：{st['window']} 這次刷新的 {len(mine)} 筆都查過了，"
                    f"下次 {nxt:%m/%d %H:%M} 再查")
    try:
        import json as _json
        PB_PLATES_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = PB_PLATES_FILE.with_suffix(".tmp")
        tmp.write_text(_json.dumps({
            "window": st["window"], "plates": mine,
            "checked": [p for p in mine if plate_key(p) in checked],
            "hits": st.get("hits", []),
        }, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, PB_PLATES_FILE)
    except OSError as e:
        logger.warning(f"寫入路邊停車名單失敗: {e}")
    print(f"[PB_IDLE] {int(nxt.timestamp())} {0 if todo else 1} {len(mine) - len(todo)} {len(mine)}", flush=True)
    return todo, st["window"]


def mark_pb_checked(plates: list[str], window: str, hits: list[str] | None = None) -> None:
    import json as _json
    if not plates:
        return
    st = _pb_window_state()
    if st["window"] != window:
        return  # 查的途中剛好跨過刷新時間：這批算舊資料，新時段重查
    done = set(st["checked"])
    done.update(plate_key(p) for p in plates)
    st["checked"] = sorted(done)
    st["hits"] = sorted(set(st.get("hits", [])) | set(hits or []))
    try:
        PB_WINDOW_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = PB_WINDOW_FILE.with_suffix(".tmp")
        tmp.write_text(_json.dumps(st, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, PB_WINDOW_FILE)
    except OSError as e:
        logger.warning(f"寫入路邊停車查詢紀錄失敗: {e}")


async def run_fortune88_cycle(
    plates: list[str],
    concurrency: int = 3,
    cycle: int = 1,
    emit_panel_progress: bool = True,
) -> dict:
    """執行一次 Fortune88 台灣聯通停車場批次查詢。"""
    from fortune88 import batch_query, save_report

    total = len(plates)
    prefix = "" if emit_panel_progress else "[F88] "

    logger.info("=" * 60)
    logger.info(f"{prefix}開始 Fortune88 台灣聯通批次查詢: {total} 筆車牌（並行 {concurrency}）")
    logger.info("=" * 60)

    if emit_panel_progress:
        import json as _json
        # 給面板左側清單用：這輪要查哪些車牌
        print(f"[F88_PLATES] {_json.dumps(plates, ensure_ascii=False)}", flush=True)

    found_count = 0
    error_count = 0
    alert_tasks: list[asyncio.Task] = []

    async def _notify_f88(r):
        try:
            await asyncio.to_thread(send_fortune88_alert, r)
            logger.info(f"  [F88] 已即時推送 {r.plate} 到 Discord")
        except Exception as e:
            logger.warning(f"  [F88] Discord 推送失敗 ({r.plate}): {e}")

    def on_result(done: int, tot: int, qps: float, r):
        nonlocal found_count, error_count
        ts = datetime.now().strftime("%H:%M:%S")
        pct = done * 100 // max(tot, 1)

        if not r.success:
            error_count += 1
            line = f"[{ts}] [{done}/{tot} {pct}%] {r.plate:10s} X FAIL: {r.error[:50]}"
        elif r.found:
            found_count += 1
            locs = ", ".join(r.locations[:3])
            line = f"[{ts}] [{done}/{tot} {pct}%] {r.plate:10s} >>> FOUND! {locs}"
            alert_tasks.append(asyncio.create_task(_notify_f88(r)))
        else:
            line = f"[{ts}] [{done}/{tot} {pct}%] {r.plate:10s} -- not found"
            if not emit_panel_progress:
                line = None

        if line:
            print(f"  {line}", flush=True)

        if emit_panel_progress:
            print(f"[F88_PROG] {done} {tot} {qps:.3f} {error_count} {found_count}", flush=True)

    try:
        results, stats = await batch_query(
            plates,
            concurrency=concurrency,
            on_result=on_result,
        )

        report_path = save_report(results)
        elapsed = stats["elapsed"]
        qps = stats["qps"]

        logger.info("=" * 60)
        logger.info(f"{prefix}Fortune88 批次查詢完成!")
        logger.info(f"  總筆數: {total}")
        logger.info(f"  命中: {found_count} 台")
        logger.info(f"  失敗: {stats['errors']} 筆")
        logger.info(f"  耗時: {elapsed:.0f} 秒 ({elapsed/60:.1f} 分鐘) | 速度 {qps:.2f} 筆/秒")
        if report_path:
            logger.info(f"  報表: {report_path}")
        logger.info("=" * 60)

        if alert_tasks:
            await asyncio.gather(*alert_tasks, return_exceptions=True)

        try:
            record_stability(
                platform="Fortune88",
                cycle=cycle,
                total=total,
                errors=stats["errors"],
                blocks=0,
                challenges_cleared=0,
                workers_alive=concurrency,
                workers_total=concurrency,
                found=found_count,
                elapsed=elapsed,
                qps=qps,
            )
        except Exception as e:
            logger.warning(f"寫入 Fortune88 穩定度紀錄失敗: {e}")

        if found_count > 0:
            send_fortune88_cycle_done(total, found_count, stats["errors"], elapsed, qps)

        return {
            "total": total,
            "found": found_count,
            "errors": stats["errors"],
            "elapsed": elapsed,
        }
    except Exception as e:
        logger.error(f"Fortune88 批次查詢失敗: {e}", exc_info=True)
        send_error_notice(f"Fortune88 批次查詢失敗: {e}")
        return {"total": total, "found": 0, "errors": total, "elapsed": 0}


async def run_luckyparking_cycle(
    plates: list[str],
    cycle: int = 1,
    emit_panel_progress: bool = True,
    parking_id: str = "dari030",
) -> dict:
    """執行一次 Lucky Parking 停車場批次查詢。"""
    from luckyparking import batch_query, save_report, PARKING_LOTS

    total = len(plates)
    parking_name = PARKING_LOTS.get(parking_id, parking_id)

    logger.info("=" * 60)
    logger.info(f"開始 Lucky Parking 批次查詢: {total} 筆車牌 | {parking_name}")
    logger.info("=" * 60)

    if emit_panel_progress:
        import json as _json
        print(f"[LP_PLATES] {_json.dumps(plates, ensure_ascii=False)}", flush=True)

    found_count = 0
    error_count = 0
    alert_tasks: list[asyncio.Task] = []

    async def _notify_lp(r):
        try:
            await asyncio.to_thread(send_luckyparking_alert, r)
            logger.info(f"  [LP] 已即時推送 {r.plate} 到 Discord")
        except Exception as e:
            logger.warning(f"  [LP] Discord 推送失敗 ({r.plate}): {e}")

    def on_result(done: int, tot: int, qps: float, r):
        nonlocal found_count, error_count
        ts = datetime.now().strftime("%H:%M:%S")
        pct = done * 100 // max(tot, 1)

        if not r.success:
            error_count += 1
            line = f"[{ts}] [{done}/{tot} {pct}%] {r.plate:10s} X FAIL: {r.error[:50]}"
        elif r.found:
            found_count += 1
            m = r.match
            line = f"[{ts}] [{done}/{tot} {pct}%] {r.plate:10s} >>> FOUND! {m.parking_name} 入場 {m.check_in_date} {m.check_in_time}"
            alert_tasks.append(asyncio.create_task(_notify_lp(r)))
        else:
            line = f"[{ts}] [{done}/{tot} {pct}%] {r.plate:10s} -- not found"
            if not emit_panel_progress:
                line = None

        if line:
            print(f"  {line}", flush=True)

        if emit_panel_progress:
            print(f"[LP_PROG] {done} {tot} {qps:.3f} {error_count} {found_count}", flush=True)

    try:
        results, stats = await batch_query(
            plates,
            parking_id=parking_id,
            on_result=on_result,
        )

        report_path = save_report(results)
        elapsed = stats["elapsed"]
        qps = stats["qps"]

        logger.info("=" * 60)
        logger.info(f"Lucky Parking 批次查詢完成!")
        logger.info(f"  總筆數: {total}")
        logger.info(f"  命中: {found_count} 台")
        logger.info(f"  失敗: {stats['errors']} 筆")
        logger.info(f"  耗時: {elapsed:.0f} 秒 ({elapsed/60:.1f} 分鐘) | 速度 {qps:.2f} 筆/秒")
        if report_path:
            logger.info(f"  報表: {report_path}")
        logger.info("=" * 60)

        if alert_tasks:
            await asyncio.gather(*alert_tasks, return_exceptions=True)

        try:
            record_stability(
                platform="LuckyParking",
                cycle=cycle,
                total=total,
                errors=stats["errors"],
                blocks=0,
                challenges_cleared=0,
                workers_alive=1,
                workers_total=1,
                found=found_count,
                elapsed=elapsed,
                qps=qps,
            )
        except Exception as e:
            logger.warning(f"寫入 Lucky Parking 穩定度紀錄失敗: {e}")

        if found_count > 0:
            send_luckyparking_cycle_done(total, found_count, stats["errors"], elapsed, qps)

        return {
            "total": total,
            "found": found_count,
            "errors": stats["errors"],
            "elapsed": elapsed,
        }
    except Exception as e:
        logger.error(f"Lucky Parking 批次查詢失敗: {e}", exc_info=True)
        send_error_notice(f"Lucky Parking 批次查詢失敗: {e}")
        return {"total": total, "found": 0, "errors": total, "elapsed": 0}
    finally:
        try:
            from luckyparking import close_pool, close_http_client
            await close_pool()
            await close_http_client()
        except Exception:
            pass


async def run_govparking_cycle(
    plates: list[str],
    cycle: int = 1,
    emit_panel_progress: bool = True,
) -> dict:
    """執行一次雙北路邊停車費批次查詢（政府公開 API，免驗證）。"""
    from govparking import batch_query, save_report

    total = len(plates)

    logger.info("=" * 60)
    logger.info(f"開始雙北停車費查詢: {total} 筆車牌（台北市 + 新北市）")
    logger.info("=" * 60)

    if emit_panel_progress:
        import json as _json
        print(f"[GP_PLATES] {_json.dumps(plates, ensure_ascii=False)}", flush=True)

    found_count = 0
    error_count = 0
    alert_tasks: list[asyncio.Task] = []

    async def _notify_gp(r):
        try:
            await asyncio.to_thread(send_govparking_alert, r)
            logger.info(f"  [GP] 已即時推送 {r.plate} 到 Discord")
        except Exception as e:
            logger.warning(f"  [GP] Discord 推送失敗 ({r.plate}): {e}")

    def on_result(done: int, tot: int, qps: float, r):
        nonlocal found_count, error_count
        ts = datetime.now().strftime("%H:%M:%S")
        pct = done * 100 // max(tot, 1)

        if not r.success:
            error_count += 1
            line = f"[{ts}] [{done}/{tot} {pct}%] {r.plate:10s} X FAIL: {r.error[:50]}"
        elif r.found:
            found_count += 1
            cities = "、".join(r.cities)
            line = f"[{ts}] [{done}/{tot} {pct}%] {r.plate:10s} >>> FOUND! {len(r.bills)} 筆 ${r.total_amount:,} ({cities})"
            alert_tasks.append(asyncio.create_task(_notify_gp(r)))
        else:
            line = f"[{ts}] [{done}/{tot} {pct}%] {r.plate:10s} -- not found"
            if not emit_panel_progress:
                line = None

        if line:
            print(f"  {line}", flush=True)

        if emit_panel_progress:
            print(f"[GP_PROG] {done} {tot} {qps:.3f} {error_count} {found_count}", flush=True)

    try:
        results, stats = await batch_query(
            plates,
            on_result=on_result,
        )

        report_path = save_report(results)
        elapsed = stats["elapsed"]
        qps = stats["qps"]

        logger.info("=" * 60)
        logger.info(f"雙北停車費查詢完成!")
        logger.info(f"  總筆數: {total}")
        logger.info(f"  命中: {found_count} 台")
        logger.info(f"  失敗: {stats['errors']} 筆")
        logger.info(f"  耗時: {elapsed:.0f} 秒 ({elapsed/60:.1f} 分鐘) | 速度 {qps:.2f} 筆/秒")
        if report_path:
            logger.info(f"  報表: {report_path}")
        logger.info("=" * 60)

        if alert_tasks:
            await asyncio.gather(*alert_tasks, return_exceptions=True)

        try:
            record_stability(
                platform="GovParking",
                cycle=cycle,
                total=total,
                errors=stats["errors"],
                blocks=0,
                challenges_cleared=0,
                workers_alive=1,
                workers_total=1,
                found=found_count,
                elapsed=elapsed,
                qps=qps,
            )
        except Exception as e:
            logger.warning(f"寫入雙北停車費穩定度紀錄失敗: {e}")

        if found_count > 0:
            send_govparking_cycle_done(total, found_count, stats["errors"], elapsed, qps)

        return {
            "total": total,
            "found": found_count,
            "errors": stats["errors"],
            "elapsed": elapsed,
        }
    except Exception as e:
        logger.error(f"雙北停車費查詢失敗: {e}", exc_info=True)
        send_error_notice(f"雙北停車費查詢失敗: {e}")
        return {"total": total, "found": 0, "errors": total, "elapsed": 0}


async def scheduler(
    interval_minutes: int = 30,
    num_users: int = 12,
    run_once: bool = False,
    source: str = "dbf",
    count: int | None = None,
    dbf_path: str | None = None,
    headless: bool = False,
    turbo: bool = False,
    slow: bool = False,
    tabs: int = 3,
    target: int = 2000,
    use_proxy: bool = True,
    mode: str = "utaggo",
    pb_concurrency: int = 14,
    machine_slot: str = "A",
    low_ram_idle: bool = False,
):
    """排程器：每隔指定分鐘執行一次查詢。支援跨輪熱複用、省記憶體待機回收與雙機交接自動停機。"""
    cycle = 0
    shared_processor: BatchProcessor | None = None
    os.environ["PKM_MACHINE_SLOT"] = machine_slot

    eff_users = num_users
    my_proxies: list[dict] = []
    _last_ip_count = 0

    sync = None
    if mode in ("utaggo", "both") and use_proxy:
        sync = await init_sync(machine_slot)
        if sync:
            machine_slot = sync.slot
            os.environ["PKM_MACHINE_SLOT"] = machine_slot
            logger.info(f"[多主機] Firebase 同步已啟動（自動判斷本機 = {sync.slot} 機，每 {interval_minutes} 分鐘整點對齊開輪）")
        else:
            import firebase_sync as _fsync
            reason = _fsync.SYNC_OFF_REASON or "無法和另一台分工"
            logger.warning(f"[多主機] ⚠️ {reason}，本機單獨查完整清單")
            print(f"[SYNC_OFF] {reason}", flush=True)

    async def _run_plates(batch: list[str], pb_batch: list[str] | None = None) -> dict:
        try:
            import json as _json
            plates_file = Path(__file__).parent / "logs" / "current_plates.json"
            plates_file.parent.mkdir(parents=True, exist_ok=True)
            plates_file.write_text(
                _json.dumps({"cycle": cycle, "plates": batch}, ensure_ascii=False),
                encoding="utf-8",
            )
            print(f"  [PLATES_READY] cycle={cycle} count={len(batch)}", flush=True)
        except Exception:
            pass

        if mode == "both" and pb_batch:
            # 同輪共享北部路邊查詢快取，且先完成 Chrome 啟動再啟動路邊併發掃描，杜絕啟動期互相搶資源
            cycle_pb_cache: dict = {}
            boot_evt = asyncio.Event()
            b_state = {"utaggo_ok": False}
            utaggo_res, pb_res = await asyncio.gather(
                run_one_cycle(
                    batch, eff_users, headless=headless,
                    turbo=turbo, slow=slow, cycle=cycle, tabs=tabs,
                    target=target, use_proxy=use_proxy,
                    processor=shared_processor, pb_cache=cycle_pb_cache,
                    boot_event=boot_evt, boot_state=b_state,
                ),
                run_parkboss_cycle(
                    pb_batch,
                    concurrency=pb_concurrency,
                    cycle=cycle,
                    emit_panel_progress=False,
                    pb_cache=cycle_pb_cache,
                    wait_boot_event=boot_evt,
                    boot_state=b_state,
                ),
            )
            return {**utaggo_res, "parkboss": pb_res}
        return await run_one_cycle(
            batch, eff_users, headless=headless,
            turbo=turbo, slow=slow, cycle=cycle, tabs=tabs,
            target=target, use_proxy=use_proxy,
            processor=shared_processor,
        )

    try:
        while True:
            # 營業時間檢查：uTagGo 只在 09:00-22:00 運作（手機代理省流量）
            if mode in ("utaggo", "both") and use_proxy and not is_within_operating_hours():
                wait_secs = seconds_until_next_operating_start()
                next_start = datetime.fromtimestamp(time.time() + wait_secs)
                logger.info(f"\n{'━' * 60}")
                logger.info(f"⏸️ 目前時間不在營業時段（{OPERATING_HOUR_START:02d}:00-{OPERATING_HOUR_END:02d}:00）")
                logger.info(f"   下次開始查詢: {next_start:%Y/%m/%d %H:%M:%S}（{wait_secs / 3600:.1f} 小時後）")
                logger.info(f"   省流量待機中...")
                logger.info(f"{'━' * 60}")
                # 釋放 Chrome 記憶體
                if shared_processor is not None:
                    logger.info("  [省流量待機] 釋放所有背景瀏覽器，營業時間到了再自動喚醒")
                    await shared_processor.close()
                    shared_processor = None
                await asyncio.sleep(wait_secs)
                continue

            cycle += 1
            now = datetime.now().strftime("%Y/%m/%d %H:%M:%S")
            logger.info(f"\n{'━' * 60}")
            logger.info(f"第 {cycle} 輪查詢 [{mode.upper()}] | {now}")
            logger.info(f"{'━' * 60}")

            # 雙北停車費獨立模式：純 GET 免驗證，超輕量
            if mode == "govparking":
                gp_plates = load_pool(Path(dbf_path) if dbf_path else DEFAULT_DBF, target="govparking")
                if not gp_plates:
                    logger.warning("雙北停車費名單是空的，請先到「名單管理」匯入車牌，跳過此輪")
                    if run_once:
                        break
                    await asyncio.sleep(interval_minutes * 60)
                    continue
                cycle_start = time.time()
                await run_govparking_cycle(gp_plates, cycle=cycle)
                if run_once:
                    break
                wait = interval_minutes * 60 - (time.time() - cycle_start)
                if wait > 0:
                    next_at = datetime.fromtimestamp(time.time() + wait).strftime("%H:%M:%S")
                    logger.info(f"\n下一輪將於 {next_at} 開始（{wait / 60:.1f} 分鐘後）")
                    await asyncio.sleep(wait)
                continue

            # Lucky Parking 獨立模式：用 patchright 無頭瀏覽器解 Turnstile 後查 API
            if mode == "luckyparking":
                lp_plates = load_pool(Path(dbf_path) if dbf_path else DEFAULT_DBF, target="luckyparking")
                if not lp_plates:
                    logger.warning("Lucky Parking 名單是空的，請先到「名單管理」匯入車牌，跳過此輪")
                    if run_once:
                        break
                    await asyncio.sleep(interval_minutes * 60)
                    continue
                cycle_start = time.time()
                await run_luckyparking_cycle(lp_plates, cycle=cycle)
                if run_once:
                    break
                wait = interval_minutes * 60 - (time.time() - cycle_start)
                if wait > 0:
                    next_at = datetime.fromtimestamp(time.time() + wait).strftime("%H:%M:%S")
                    logger.info(f"\n下一輪將於 {next_at} 開始（{wait / 60:.1f} 分鐘後）")
                    await asyncio.sleep(wait)
                continue

            # Fortune88 獨立模式：只查台灣聯通停車場，不需要 Chrome、Proxy、Firebase
            if mode == "fortune88":
                f88_plates = load_pool(Path(dbf_path) if dbf_path else DEFAULT_DBF, target="fortune88")
                if not f88_plates:
                    logger.warning("台灣聯通名單是空的，請先到「名單管理」匯入車牌，跳過此輪")
                    if run_once:
                        break
                    await asyncio.sleep(interval_minutes * 60)
                    continue
                cycle_start = time.time()
                await run_fortune88_cycle(f88_plates, concurrency=3, cycle=cycle)
                if run_once:
                    break
                wait = interval_minutes * 60 - (time.time() - cycle_start)
                if wait > 0:
                    next_at = datetime.fromtimestamp(time.time() + wait).strftime("%H:%M:%S")
                    logger.info(f"\n下一輪將於 {next_at} 開始（{wait / 60:.1f} 分鐘後）")
                    await asyncio.sleep(wait)
                continue

            # 每輪重新載入 & 隨機抽樣（確保每輪查不同車牌；DBF 已有自動記憶體快取）
            plates = [] if mode == "parkboss" else load_plates(source, count, dbf_path)
            # 兩個平台名單分開：uTagGo 沒名單時，路邊停車有名單還是要查
            ut_empty = not plates
            if ut_empty and not (mode in ("both", "parkboss") and load_pool(
                    Path(dbf_path) if dbf_path else DEFAULT_DBF, target="parkboss")):
                logger.warning("車牌清單為空，跳過此輪")
                if run_once:
                    break
                logger.info(f"等待 {interval_minutes} 分鐘後重試...")
                await asyncio.sleep(interval_minutes * 60)
                continue

            cycle_start = time.time()
            synced = False
            slot_end = 0.0
            if sync and plates:
                try:
                    await sync.join_cycle(interval_minutes, plates)
                    slot_end = sync.slot_end_local()
                    if use_proxy and sync.other_uses_all_ips(len(load_proxies())):
                        # 另一台先開、這輪已經用全部 IP 在查 → 本機這輪不重複用同一批 IP，只同步畫面
                        nxt = datetime.fromtimestamp(slot_end).strftime("%H:%M")
                        logger.info(f"[多主機] {sync.other_slot} 機這輪已經用全部 IP 在查，本機這輪待命（畫面會同步它的進度），"
                                    f"{nxt} 下一輪起兩台各用一半 IP 分工")
                        plates = await sync.standby_until(slot_end - 30)
                    else:
                        plates = await sync.claim_next()
                        if not plates:
                            plates = await sync.wait_or_takeover(slot_end - 30)
                    synced = True
                except Exception as e:
                    logger.warning(f"[多主機] Firebase 同步失敗，本輪改單機查完整清單: {e}")

            # 動態 IP 分配：單機用全部，另一台在線就各用一半
            other_up = False
            if mode in ("utaggo", "both") and use_proxy:
                raw_proxies = load_proxies()
                other_up = synced and sync and sync.other_alive()
                if other_up:
                    my_proxies = partition_proxies_for_machine(raw_proxies, machine_slot)
                else:
                    my_proxies = list(raw_proxies)
                eff_users = max(1, min(num_users, len(my_proxies)))
                if sync:
                    sync.set_ip_count(len(my_proxies))
                if _last_ip_count > 0 and _last_ip_count != len(my_proxies):
                    logger.info(f"  [分流] IP 數量異動（{_last_ip_count} → {len(my_proxies)}），重建查詢引擎")
                    if shared_processor is not None:
                        await shared_processor.close()
                        shared_processor = None
                _last_ip_count = len(my_proxies)
            elif not my_proxies:
                my_proxies = [{"name": "direct", "url": None}]

            if mode in ("utaggo", "both") and shared_processor is None and plates:
                if use_proxy and len(my_proxies) > 1:
                    logger.info(f"  機台分流 [{machine_slot}號機]：使用 {my_proxies[0]['name']} ~ {my_proxies[-1]['name']}（共 {len(my_proxies)} 顆獨立 IP）")
                shared_processor = BatchProcessor(
                    eff_users, headless=headless, turbo=turbo, slow=slow,
                    tabs=tabs, target_per_30min=len(plates) or target,
                    proxies=my_proxies if use_proxy else [{"name": "direct", "url": None}],
                )

            pb_batch: list[str] = []
            pb_window = ""
            if mode in ("parkboss", "both"):
                pb_batch, pb_window = pick_pb_batch(source, dbf_path, machine_slot, split=bool(other_up))

            result: dict = {}
            progressed = True
            if plates:
                logger.info(f"本輪查詢: {len(plates)} 筆車牌")
                before = len(sync.done) if synced else 0
                result = await _run_plates(plates, pb_batch)
                progressed = (len(sync.done) > before) if synced else True
                pb_res = result.get("parkboss") or {}
                mark_pb_checked(pb_res.get("ok_plates") or [], pb_window, pb_res.get("hit_plates"))
                if not result.get("ip_blocked"):
                    remove_priority(plates)
            elif ut_empty:
                if pb_batch:
                    pb_res = await run_parkboss_cycle(pb_batch, concurrency=pb_concurrency, cycle=cycle,
                                                      emit_panel_progress=mode == "parkboss")
                    mark_pb_checked(pb_res.get("ok_plates") or [], pb_window, pb_res.get("hit_plates"))
            else:
                logger.info("[多主機] 本時段的車牌另一台已經查完，本機待命到下一輪")

            # 另一台中途關機／斷線 → 接手它沒查完的車牌
            if synced:
                try:
                    while progressed and not result.get("ip_blocked"):
                        extra = await sync.wait_or_takeover(slot_end - 30)
                        if not extra:
                            break
                        before = len(sync.done)
                        result = await _run_plates(extra)
                        progressed = len(sync.done) > before
                    if not progressed:
                        logger.warning("[多主機] 這批一筆都沒查成功，先不接手，下一輪再試")
                    await sync.finish_cycle()
                except Exception as e:
                    logger.warning(f"[多主機] 接手檢查失敗: {e}")

            if run_once:
                logger.info("單次模式，結束。")
                break

            stop_flag = STOP_AFTER_CYCLE_FLAG_PB if mode == "parkboss" else STOP_AFTER_CYCLE_FLAG
            if stop_flag.exists():
                try:
                    stop_flag.unlink()
                except Exception:
                    pass
                logger.info("收到「本輪跑完自動停機（交接換機）」指令，已安全收工並釋放所有背景資源。")
                break

            # 省記憶體待機模式（老電腦／Win7 推薦）：兩輪之間等待的 20 分鐘先完全關閉背景 Chrome，待機 0 MB RAM！
            if low_ram_idle and shared_processor is not None:
                logger.info("  [省記憶體待機] 本輪查詢完成，已自動釋放所有背景瀏覽器記憶體（待下一輪開始再自動喚醒）")
                await shared_processor.close()
                shared_processor = None

            # 全域 IP 被封鎖時釋放並等待冷卻後重建
            gc.collect()
            if result.get("ip_blocked"):
                if shared_processor is not None:
                    await shared_processor.close()
                    shared_processor = None
                cooldown = 15  # 分鐘
                logger.warning(f"⚠ IP 被封鎖，等待 {cooldown} 分鐘後重試...")
                await asyncio.sleep(cooldown * 60)
                continue

            # 以每輪「開始時間」計算間隔，確保每 N 分鐘跑一輪；多主機時兩台都對齊同一個整點／半點
            if synced:
                wait = slot_end + 3 - time.time()
            else:
                wait = interval_minutes * 60 - (time.time() - cycle_start)
                if mode == "parkboss":
                    from parkboss import pb_next_scan
                    wait = min(wait, pb_next_scan().timestamp() + 1 - time.time())  # 資料一刷新就開查
            if wait <= 0:
                logger.warning(f"本輪超過 {interval_minutes} 分鐘，立即開始下一輪"
                               f"（建議減少 --count 或增加 --users）")
                continue

            # 下一輪如果會落在營業時間外，直接等到明天 9:00
            next_cycle_time = time.time() + wait
            next_hour = datetime.fromtimestamp(next_cycle_time).hour
            if mode in ("utaggo", "both") and use_proxy and not (OPERATING_HOUR_START <= next_hour < OPERATING_HOUR_END):
                wait = seconds_until_next_operating_start()
                next_at = datetime.fromtimestamp(time.time() + wait).strftime("%Y/%m/%d %H:%M")
                logger.info(f"\n下一輪超出營業時間（{OPERATING_HOUR_START:02d}:00-{OPERATING_HOUR_END:02d}:00），"
                            f"將於 {next_at} 自動恢復（{wait / 3600:.1f} 小時後）")
                # 釋放 Chrome 記憶體過夜
                if shared_processor is not None:
                    logger.info("  [省流量待機] 釋放所有背景瀏覽器，明天營業時間自動喚醒")
                    await shared_processor.close()
                    shared_processor = None
            else:
                next_at = datetime.fromtimestamp(time.time() + wait).strftime("%H:%M:%S")
                logger.info(f"\n下一輪將於 {next_at} 開始（{wait / 60:.1f} 分鐘後）")
            await asyncio.sleep(wait)
    finally:
        if shared_processor is not None:
            await shared_processor.close()
        try:
            from parkboss import close_shared_client
            await close_shared_client()
        except Exception:
            pass
        try:
            from fortune88 import close_shared_client as f88_close
            await f88_close()
        except Exception:
            pass
        try:
            from luckyparking import close_pool as lp_close_pool, close_http_client as lp_close_http
            await lp_close_pool()
            await lp_close_http()
        except Exception:
            pass
        try:
            from govparking import close_shared_client as gp_close
            await gp_close()
        except Exception:
            pass
        await shutdown_sync()


def main():
    parser = argparse.ArgumentParser(
        description="uTagGo 批次查詢排程器",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
範例:
  python run_batch.py --count 2000              5 個 IP 並行，查 2,000 筆
  python run_batch.py --count 200 --once        抽 200 筆測試，只跑一次
  python run_batch.py --users 8                  8 個 IP 並行（更快）
  python run_batch.py --source watchlist         改用 watchlist.txt
        """,
    )
    parser.add_argument("--once", action="store_true", help="只執行一次")
    parser.add_argument("--interval", type=int, default=60, help="查詢間隔(分鐘)，預設 60")
    parser.add_argument("--users", type=int, default=5, help="Worker 數（每個=獨立 Proxy IP），手機代理預設 5")
    parser.add_argument("--tabs", type=int, default=1, help="（相容用，已不需要多分頁）")
    parser.add_argument("--target", type=int, default=300, help="目標速度：每小時筆數，預設 300")
    parser.add_argument(
        "--source", choices=["dbf", "watchlist"], default="dbf",
        help="車牌來源: dbf=CAR2.DBF (預設), watchlist=watchlist.txt",
    )
    parser.add_argument(
        "--count", type=int, default=300,
        help="每輪查詢筆數，預設 300（每小時 300 筆）。每輪重新抽樣。",
    )
    parser.add_argument(
        "--headless", action="store_true",
        help="隱藏瀏覽器視窗（背景執行）",
    )
    parser.add_argument(
        "--no-proxy", action="store_true",
        help="不使用 proxy_config.json 的代理，直接連線",
    )
    parser.add_argument(
        "--turbo", action="store_true",
        help="加速模式：不限目標速度，盡量快，被 Cloudflare 擋時才自動降速",
    )
    parser.add_argument(
        "--slow", action="store_true",
        help="超穩慢速模式：每 IP 每 4-6 秒查 1 筆，搭配 10-20 顆 IP 最不容易被封鎖",
    )
    parser.add_argument(
        "--mode", choices=["utaggo", "parkboss", "both", "fortune88", "luckyparking", "govparking"], default="utaggo",
        help="查詢平台: utaggo=僅uTagGo, parkboss=僅停車我最大, both=兩者同時查, fortune88=僅台灣聯通",
    )
    parser.add_argument(
        "--pb-concurrency", type=int, default=14,
        help="ParkBoss 同時查詢車牌數（預設 14，伺服器最佳甜蜜點約 5.5~6 筆/秒）",
    )
    parser.add_argument(
        "--machine-slot", choices=["A", "B"], default="A",
        help="雙機輪流分流代號: A=優先前半段 IP, B=優先後半段 IP",
    )
    parser.add_argument(
        "--low-ram", action="store_true",
        help="省記憶體待機模式：每輪結束後釋放背景 Chrome 記憶體，待機 0 MB（適合老電腦/Win7）",
    )
    parser.add_argument("--dbf", type=str, default=None, help="指定 DBF 檔案路徑")
    parser.add_argument("--watchlist", type=str, default=None, help="指定 watchlist 檔案路徑")
    args = parser.parse_args()

    if args.watchlist:
        global WATCHLIST_PATH
        WATCHLIST_PATH = Path(args.watchlist)

    # 顯示啟動資訊
    logger.info("黑名單停車場批次查詢系統")
    logger.info(f"  查詢平台: {args.mode.upper()}")
    logger.info(f"  資料來源: {args.source.upper()}")
    if args.source == "dbf":
        dbf = Path(args.dbf) if args.dbf else DEFAULT_DBF
        try:
            info = dbf_info(dbf)
            total = info["num_records"]
            logger.info(f"  DBF 檔案: {dbf.name} ({total:,} 筆)")
        except Exception:
            total = "?"
            logger.info(f"  DBF 檔案: {dbf}")
    if args.count:
        logger.info(f"  隨機抽取: {args.count:,} 筆/輪（每輪重新抽樣）")
    else:
        logger.info(f"  查詢範圍: 全部")
    mode_parts = []
    if args.headless:
        mode_parts.append("Hidden")
    if args.turbo:
        mode_parts.append("Turbo")
    logger.info(f"  模式: {' + '.join(mode_parts) if mode_parts else 'Normal'}")
    logger.info(f"  Worker: {args.users} 個（每個=獨立 Proxy IP）")
    logger.info(f"  查詢間隔: {args.interval} 分鐘")
    if not args.turbo:
        logger.info(f"  目標速度: {args.target:,} 筆/30分鐘")

    asyncio.run(scheduler(
        interval_minutes=args.interval,
        num_users=args.users,
        run_once=args.once,
        source=args.source,
        count=args.count,
        dbf_path=args.dbf,
        headless=args.headless,
        turbo=args.turbo,
        slow=args.slow,
        use_proxy=not args.no_proxy,
        tabs=args.tabs,
        target=args.target,
        mode=args.mode,
        pb_concurrency=args.pb_concurrency,
        machine_slot=args.machine_slot,
        low_ram_idle=args.low_ram,
    ))


if __name__ == "__main__":
    main()
