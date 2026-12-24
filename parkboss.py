"""
ParkBoss 停車我最大 — 路邊停車費查詢模組

API 端點：https://c02.parkboss.tw/api/v1/query-parking-bill.php
純 JSON、無 Cloudflare、不需瀏覽器，直接 httpx 呼叫。

整合用途：
  1. 搭配 uTagGo：黑名單車輛在場時，順便查有沒有欠路邊停車費。
  2. 獨立批次掃描：每 30 分鐘針對 2,000 筆黑名單車牌掃描全台 21 縣市路邊停車資訊。
"""

from __future__ import annotations

import asyncio
import csv
import json
import logging
import time
from dataclasses import dataclass, field, asdict
from datetime import datetime
from pathlib import Path

import httpx

logger = logging.getLogger(__name__)
# 避免 2,000 筆 × 21 縣市時 httpx 印出 4 萬多行 INFO log 洗版
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

API_URL = "https://c02.parkboss.tw/api/v1/query-parking-bill.php"

CITIES = [
    ("TPE", "台北市"), ("NWT", "新北市"), ("KEE", "基隆市"),
    ("TAO", "桃園市"), ("HSZ", "新竹市"), ("HSQ", "新竹縣"),
    ("MIA", "苗栗縣"), ("TXG", "台中市"), ("CHA", "彰化縣"),
    ("YUN", "雲林縣"), ("CYI", "嘉義市"), ("CYQ", "嘉義縣"),
    ("TNN", "台南市"), ("KHH", "高雄市"), ("PIF", "屏東縣"),
    ("NAN", "南投縣"), ("ILA", "宜蘭縣"), ("HUA", "花蓮縣"),
    ("TTT", "台東縣"), ("KIN", "金門縣"), ("PEN", "澎湖縣"),
]

# 北部 7 縣市（台北、新北、基隆、桃園、新竹市、新竹縣、宜蘭）
NORTH_CITIES = [
    ("TPE", "台北市"), ("NWT", "新北市"), ("KEE", "基隆市"),
    ("TAO", "桃園市"), ("HSZ", "新竹市"), ("HSQ", "新竹縣"),
    ("ILA", "宜蘭縣"),
]


# 路邊停車掃描時段：每天 17:02、18:02、20:02、21:02
PB_REFRESH_HOURS = (17, 18, 20, 21)
PB_SCAN_DELAY_MIN = 2


def _pb_scan_points(now: datetime) -> list[datetime]:
    from datetime import timedelta
    pts = []
    for day_off in (-1, 0, 1):
        d = (now + timedelta(days=day_off)).date()
        for h in PB_REFRESH_HOURS:
            pts.append(datetime(d.year, d.month, d.day, h) + timedelta(minutes=PB_SCAN_DELAY_MIN))
    return sorted(pts)


def pb_window_key(now: datetime | None = None) -> str:
    """目前屬於哪一次刷新（例：'2026-12-09 17:10'），同一次刷新只需要掃一遍。"""
    now = now or datetime.now()
    return max(p for p in _pb_scan_points(now) if p <= now).strftime("%Y-%m-%d %H:%M")


def pb_next_scan(now: datetime | None = None) -> datetime:
    """下一次開掃時間（刷新時間 + PB_SCAN_DELAY_MIN）。"""
    now = now or datetime.now()
    return min(p for p in _pb_scan_points(now) if p > now)


def _safe_int(val, default: int = 0) -> int:
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return default


@dataclass
class ParkingBill:
    city: str
    bill_no: str
    parking_date: str
    parking_hours: str
    pay_amount: str
    pay_limit_date: str
    is_reminder: bool = False


@dataclass
class ParkBossResult:
    plate: str
    bills: list[ParkingBill] = field(default_factory=list)
    total_amount: int = 0
    total_count: int = 0
    success: bool = False
    error: str = ""
    error_cities: int = 0
    bytes_transferred: int = 0

    @property
    def active_bills(self) -> list[ParkingBill]:
        """尚未進入催繳的待繳停車單（通常為近期路邊停車）。"""
        return [b for b in self.bills if not b.is_reminder]

    @property
    def reminder_bills(self) -> list[ParkingBill]:
        """催繳單。"""
        return [b for b in self.bills if b.is_reminder]

    @property
    def latest_parking_date(self) -> str:
        """所有帳單中最新的停車日期（YYYY-MM-DD），無則回傳空字串。"""
        dates = [b.parking_date for b in self.bills if b.parking_date]
        return max(dates) if dates else ""

    @property
    def cities(self) -> list[str]:
        return sorted(set(b.city for b in self.bills))

    def today_bills(self, date_str: str | None = None) -> list[ParkingBill]:
        """只回傳指定日期（預設今天 YYYY-MM-DD）的停車單。"""
        target = date_str or datetime.now().strftime("%Y-%m-%d")
        matched = []
        for b in self.bills:
            norm = (b.parking_date or "").strip().replace("/", "-")[:10]
            if norm == target:
                matched.append(b)
        return matched


_SHARED_CLIENT: httpx.AsyncClient | None = None
_SHARED_LOOP: asyncio.AbstractEventLoop | None = None


def get_shared_client(max_conn: int = 240, timeout: float = 15.0) -> httpx.AsyncClient:
    """取得綁定當前 event loop 的共用持久化 AsyncClient，跨輪與即時通報皆可複用 TLS 連線池。"""
    global _SHARED_CLIENT, _SHARED_LOOP
    loop = asyncio.get_running_loop()
    if _SHARED_CLIENT is None or _SHARED_CLIENT.is_closed or _SHARED_LOOP is not loop:
        limits = httpx.Limits(
            max_connections=max(max_conn, 120),
            max_keepalive_connections=max(int(max_conn * 0.75), 80),
            keepalive_expiry=60.0,
        )
        _SHARED_CLIENT = httpx.AsyncClient(
            limits=limits,
            timeout=timeout,
            headers={
                "Accept": "application/json, text/plain, */*",
                "Accept-Encoding": "gzip, deflate",
                "Connection": "keep-alive",
            },
        )
        _SHARED_LOOP = loop
    return _SHARED_CLIENT


async def close_shared_client():
    global _SHARED_CLIENT, _SHARED_LOOP
    if _SHARED_CLIENT is not None and not _SHARED_CLIENT.is_closed:
        try:
            await _SHARED_CLIENT.aclose()
        except Exception:
            pass
    _SHARED_CLIENT = None
    _SHARED_LOOP = None


async def query_plate_all_cities(
    plate: str,
    car_type: str = "C",
    timeout: float = 15,
    client: httpx.AsyncClient | None = None,
    cities: list[tuple[str, str]] | None = None,
    retries: int = 1,
    req_sem: asyncio.Semaphore | None = None,
    seed_result: ParkBossResult | None = None,
) -> ParkBossResult:
    """查詢單一車牌在指定或全台縣市的停車費資訊。

    支援傳入共用 client、請求級別 req_sem（消除慢速縣市的佇列頭阻塞），
    以及 seed_result（雙平台同輪已查過北部 7 縣市時，僅補查剩餘 14 縣市，省下重複請求流量）。
    """
    target_cities = list(cities or CITIES)
    if seed_result is not None and seed_result.success:
        result = ParkBossResult(
            plate=plate,
            bills=list(seed_result.bills),
            total_amount=seed_result.total_amount,
            total_count=seed_result.total_count,
        )
    else:
        result = ParkBossResult(plate=plate)

    if not target_cities:
        result.success = True
        return result

    async def _do_one_request(c: httpx.AsyncClient, code: str) -> httpx.Response:
        if req_sem is not None:
            async with req_sem:
                return await c.get(
                    API_URL,
                    params={"City": code, "CarID": plate, "CarType": car_type},
                    timeout=timeout,
                )
        return await c.get(
            API_URL,
            params={"City": code, "CarID": plate, "CarType": car_type},
            timeout=timeout,
        )

    async def _query_city(c: httpx.AsyncClient, code: str, name: str):
        for attempt in range(retries + 1):
            try:
                resp = await _do_one_request(c, code)
                result.bytes_transferred += len(resp.content)

                if resp.status_code != 200:
                    last_err = f"HTTP {resp.status_code}"
                    if attempt < retries:
                        await asyncio.sleep(0.3)
                        continue
                    result.error_cities += 1
                    return

                text = resp.text.strip()
                if not text:
                    # 部分縣市（如 HSZ、PEN）查無資料時會回傳空字串
                    return

                data = resp.json()

                if data.get("Status") != "SUCCESS":
                    return

                r = data.get("Result")
                if not r:
                    return

                for bill in r.get("Bills") or []:
                    result.bills.append(ParkingBill(
                        city=name,
                        bill_no=str(bill.get("BillNo", "")),
                        parking_date=str(bill.get("ParkingDate", "")),
                        parking_hours=str(bill.get("ParkingHours", "")),
                        pay_amount=str(bill.get("PayAmount", "")),
                        pay_limit_date=str(bill.get("PayLimitDate", "")),
                        is_reminder=False,
                    ))

                for reminder in r.get("Reminders") or []:
                    p_date = ""
                    p_hours = ""
                    sub_bills = reminder.get("Bills") or []
                    if sub_bills:
                        p_date = str(sub_bills[0].get("ParkingDate", ""))
                        p_hours = str(sub_bills[0].get("ParkingHours", ""))
                    result.bills.append(ParkingBill(
                        city=name,
                        bill_no=str(reminder.get("ReminderNo", "")),
                        parking_date=p_date,
                        parking_hours=p_hours,
                        pay_amount=str(reminder.get("PayAmount", "")),
                        pay_limit_date=str(reminder.get("ReminderLimitDate", "")),
                        is_reminder=True,
                    ))

                if r.get("TotalAmount") is not None:
                    result.total_amount += _safe_int(r["TotalAmount"])
                if r.get("TotalCount") is not None:
                    result.total_count += _safe_int(r["TotalCount"])
                return

            except (httpx.TimeoutException, httpx.ConnectError, httpx.RemoteProtocolError) as e:
                last_err = e
                if attempt < retries:
                    await asyncio.sleep(0.4)
                    continue
                result.error_cities += 1
                logger.debug(f"ParkBoss {name} ({plate}) 連線失敗: {e}")
            except Exception as e:
                last_err = e
                result.error_cities += 1
                logger.debug(f"ParkBoss {name} ({plate}) 查詢失敗: {e}")
                return

    active_client = client or get_shared_client(timeout=timeout)
    await asyncio.gather(
        *[_query_city(active_client, code, name) for code, name in target_cities]
    )

    if result.error_cities >= len(target_cities):
        result.success = False
        result.error = "所有縣市皆查詢失敗"
    else:
        result.success = True
    return result


async def batch_query(
    plates: list[str],
    car_type: str = "C",
    concurrency: int = 14,
    timeout: float = 12,
    on_result=None,
    on_progress=None,
    cities: list[tuple[str, str]] | None = None,
) -> tuple[list[ParkBossResult], dict]:
    """批次查詢多個車牌的路邊停車費（請求級別並行調度 + 跨輪共用 Keep-Alive 連線池）。

    控制在伺服器最佳甜蜜點（預設 14 車 × 7 城 ≈ 98 連線），實測可達 5.5~6.0 筆/秒且不觸發伺服器端排隊降速。
    """
    target_cities = cities or CITIES
    city_n = max(len(target_cities), 1)
    results: list[ParkBossResult] = []
    max_inflight_reqs = max(concurrency * city_n, 35)
    plate_sem = asyncio.Semaphore(max(concurrency + 3, 16))
    req_sem = asyncio.Semaphore(max_inflight_reqs)

    total = len(plates)
    done = 0
    total_bytes = 0
    error_count = 0
    start_time = time.time()

    client = get_shared_client(max_conn=max_inflight_reqs + 30, timeout=timeout)

    async def _do(plate: str):
        nonlocal done, total_bytes, error_count
        async with plate_sem:
            r = await query_plate_all_cities(
                plate,
                car_type=car_type,
                timeout=timeout,
                client=client,
                cities=target_cities,
                req_sem=req_sem,
            )
            results.append(r)
            done += 1
            total_bytes += r.bytes_transferred
            if not r.success:
                error_count += 1
            elapsed = max(time.time() - start_time, 0.01)
            qps = done / elapsed

            if on_result:
                try:
                    on_result(done, total, qps, r)
                except Exception:
                    pass
            if on_progress and (done % max(total // 20, 50) == 0 or done == total):
                try:
                    on_progress(done, total, qps)
                except Exception:
                    pass

    await asyncio.gather(*[_do(p) for p in plates])

    elapsed = time.time() - start_time
    stats = {
        "total": total,
        "elapsed": elapsed,
        "qps": total / max(elapsed, 0.01),
        "total_bytes": total_bytes,
        "errors": error_count,
        "found_total": sum(1 for r in results if r.bills),
        "found_active": sum(1 for r in results if r.active_bills),
    }
    return results, stats


def save_report(
    results: list[ParkBossResult],
    out_dir: Path | None = None,
    only_date: str | None = None,
) -> Path | None:
    """將有停車費紀錄的車牌匯出成 CSV（UTF-8 BOM，Excel 可直接開啟）。"""
    rows = []
    for r in results:
        bills = r.today_bills(only_date) if only_date else r.bills
        if not bills:
            continue
        rows.append((r, bills))

    if not rows:
        return None

    rows.sort(
        key=lambda item: (bool(item[0].active_bills), item[0].latest_parking_date, item[0].total_amount),
        reverse=True,
    )

    target_dir = out_dir or (Path(__file__).parent / "logs")
    target_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    csv_path = target_dir / f"parkboss_{ts}.csv"

    with csv_path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "車牌", "類型", "縣市", "單號", "停車日期",
            "停車時數", "金額", "繳費期限", "車牌總筆數", "車牌總金額",
        ])
        for r, bills in rows:
            for b in bills:
                writer.writerow([
                    r.plate,
                    "催繳" if b.is_reminder else "待繳",
                    b.city,
                    b.bill_no,
                    b.parking_date,
                    b.parking_hours,
                    b.pay_amount,
                    b.pay_limit_date,
                    r.total_count,
                    r.total_amount,
                ])

    return csv_path


def format_result(r: ParkBossResult) -> str:
    """格式化單一車牌的查詢結果為可讀字串。"""
    if not r.bills:
        return f"{r.plate}: 全台無欠費"

    lines = [f"{r.plate}: {r.total_count} 筆欠費，共 {r.total_amount} 元"]
    for b in r.bills:
        tag = "⚠催繳" if b.is_reminder else "待繳"
        lines.append(f"  [{tag}] {b.city} {b.bill_no} {b.parking_date} ${b.pay_amount} (期限 {b.pay_limit_date})")
    return "\n".join(lines)


# 測試用
if __name__ == "__main__":
    import sys

    plate = sys.argv[1] if len(sys.argv) > 1 else "ABC-1234"
    print(f"查詢 {plate} 全台停車費...")

    async def main():
        r = await query_plate_all_cities(plate)
        print(format_result(r))

    asyncio.run(main())
