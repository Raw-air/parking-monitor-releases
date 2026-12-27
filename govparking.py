"""
政府路邊停車費查詢模組（雙北）

交通部 TDX 統一格式 REST API：純 GET、免驗證、免代理、回傳 JSON。
只查台北市 + 新北市。只看 Bills（可繳帳單），不看 Reminders（催繳單）。
查到有未繳停車費的黑名單車輛就推 Discord 通知。
"""

from __future__ import annotations

import asyncio
import csv
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import httpx

logger = logging.getLogger(__name__)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

# 雙北 API
CITIES: dict[str, str] = {
    "台北市": "https://trafficapi.pma.gov.taipei/Parking/PayBill/CarID/{plate}/CarType/{car_type}",
    "新北市": "https://trafficapi.traffic.ntpc.gov.tw/Parking/PayBill/CarID/{plate}/CarType/{car_type}",
}

QUERY_TIMEOUT = 10.0
# 每筆查詢之間的間隔（秒），避免對政府 API 造成壓力
QUERY_INTERVAL = 1.0
REQUEST_CONCURRENCY = 4


def plate_key(plate: str) -> str:
    return str(plate or "").upper().replace("-", "").replace(" ", "")


@dataclass
class GovBill:
    bill_no: str
    parking_date: str
    pay_limit_date: str
    parking_hours: float
    amount: int
    pay_amount: int
    city: str


@dataclass
class GovParkingResult:
    plate: str
    bills: list[GovBill] = field(default_factory=list)
    success: bool = False
    error: str = ""
    bytes_transferred: int = 0

    @property
    def found(self) -> bool:
        return bool(self.bills)

    @property
    def total_amount(self) -> int:
        return sum(b.pay_amount for b in self.bills)

    @property
    def cities(self) -> list[str]:
        return sorted(set(b.city for b in self.bills))


# ── HTTP Client ───────────────────────────────────────────────

_HTTP: httpx.AsyncClient | None = None


def _get_client() -> httpx.AsyncClient:
    global _HTTP
    if _HTTP is None or _HTTP.is_closed:
        _HTTP = httpx.AsyncClient(
            timeout=QUERY_TIMEOUT,
            follow_redirects=True,
            verify=False,
            headers={
                "Accept": "application/json",
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            },
        )
    return _HTTP


async def close_shared_client():
    global _HTTP
    if _HTTP is not None and not _HTTP.is_closed:
        await _HTTP.aclose()
    _HTTP = None


# ── 單筆查詢 ──────────────────────────────────────────────────

async def _query_city(
    plate: str, city: str, url_tpl: str, client: httpx.AsyncClient, car_type: str = "C",
) -> tuple[list[GovBill], int, str]:
    """查單一縣市，回傳 (bills, bytes, error)。"""
    url = url_tpl.format(plate=plate, car_type=car_type)
    try:
        resp = await client.get(url, timeout=QUERY_TIMEOUT)
    except httpx.TimeoutException:
        return [], 0, "TIMEOUT"
    except httpx.HTTPError as e:
        return [], 0, f"連線失敗: {e}"

    nbytes = len(resp.content)
    if resp.status_code == 403:
        return [], nbytes, "403 Forbidden"
    if resp.status_code != 200:
        return [], nbytes, f"HTTP {resp.status_code}"

    try:
        data = resp.json()
    except ValueError:
        return [], nbytes, "回應不是 JSON"

    if data.get("Status") != "SUCCESS":
        return [], nbytes, data.get("Message", "查詢失敗")

    result = data.get("Result")
    if not result:
        return [], nbytes, ""

    bills = []
    for b in result.get("Bills") or []:
        bills.append(GovBill(
            bill_no=str(b.get("BillNo", "")),
            parking_date=str(b.get("ParkingDate", "")),
            pay_limit_date=str(b.get("PayLimitDate", "")),
            parking_hours=float(b.get("ParkingHours", 0)),
            amount=int(b.get("Amount", 0)),
            pay_amount=int(b.get("PayAmount", 0)),
            city=city,
        ))
    # 不要 Reminders（催繳單）
    return bills, nbytes, ""


def _today_match_dates() -> list[str]:
    """跟 ParkBoss 同規則：今天 + 昨天（21:00 之前查的話含前一天）。"""
    from datetime import timedelta
    now = datetime.now()
    dates = [now.strftime("%Y-%m-%d")]
    if now.hour < 21:
        dates.append((now - timedelta(days=1)).strftime("%Y-%m-%d"))
    return dates


async def query_plate(
    plate: str, car_type: str = "C", client: httpx.AsyncClient | None = None,
    match_dates: list[str] | None = None,
) -> GovParkingResult:
    """查詢單一車牌在雙北是否有可繳停車費（只看當天，跟 ParkBoss 同規則）。"""
    result = GovParkingResult(plate=plate)
    c = client or _get_client()
    dates = match_dates or _today_match_dates()

    all_bills: list[GovBill] = []
    total_bytes = 0
    errors = []

    for city, url_tpl in CITIES.items():
        bills, nbytes, err = await _query_city(plate, city, url_tpl, c, car_type)
        total_bytes += nbytes
        if err:
            errors.append(f"{city}: {err}")
        all_bills.extend(bills)

    # 只留當天（+昨天）的帳單，跟 ParkBoss 同規則
    result.bills = [b for b in all_bills if b.parking_date[:10] in dates]
    result.bytes_transferred = total_bytes
    if len(errors) == len(CITIES):
        result.error = "; ".join(errors)
    else:
        result.success = True
    return result


# ── 批次查詢 ──────────────────────────────────────────────────

async def batch_query(
    plates: list[str],
    car_type: str = "C",
    on_result=None,
    on_progress=None,
) -> tuple[list[GovParkingResult], dict]:
    """批次查詢多個車牌在雙北的未繳停車費。

    序列化查詢，每筆間隔 1 秒，不對政府 API 造成壓力。
    """
    results: list[GovParkingResult] = []
    total = len(plates)
    done = 0
    error_count = 0
    found_count = 0
    total_bytes = 0
    start_time = time.time()

    client = _get_client()
    last_query = 0.0

    for plate in plates:
        # 速率控制
        now = time.time()
        gap = QUERY_INTERVAL - (now - last_query)
        if gap > 0:
            await asyncio.sleep(gap)
        last_query = time.time()

        r = await query_plate(plate, car_type=car_type, client=client)
        results.append(r)
        done += 1
        total_bytes += r.bytes_transferred
        if not r.success:
            error_count += 1
        if r.found:
            found_count += 1

        elapsed = max(time.time() - start_time, 0.01)
        qps = done / elapsed

        if on_result:
            try:
                on_result(done, total, qps, r)
            except Exception:
                pass
        if on_progress and (done % max(total // 10, 5) == 0 or done == total):
            try:
                on_progress(done, total, qps)
            except Exception:
                pass

    elapsed = time.time() - start_time
    stats = {
        "total": total,
        "elapsed": elapsed,
        "qps": total / max(elapsed, 0.01),
        "total_bytes": total_bytes,
        "errors": error_count,
        "found": found_count,
    }
    return results, stats


# ── 報表 ──────────────────────────────────────────────────────

def save_report(results: list[GovParkingResult], out_dir: Path | None = None) -> Path | None:
    hits = [r for r in results if r.found]
    if not hits:
        return None

    target_dir = out_dir or (Path(__file__).parent / "logs")
    target_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    csv_path = target_dir / f"govparking_{ts}.csv"

    with csv_path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["車牌", "縣市", "停車日期", "繳費期限", "時數", "金額", "單號"])
        for r in hits:
            for b in r.bills:
                writer.writerow([
                    r.plate, b.city, b.parking_date, b.pay_limit_date,
                    b.parking_hours, b.pay_amount, b.bill_no,
                ])

    return csv_path


def format_result(r: GovParkingResult) -> str:
    if not r.found:
        if r.error:
            return f"{r.plate}: 查詢失敗 ({r.error})"
        return f"{r.plate}: 雙北今日無停車費"
    cities = "、".join(r.cities)
    return (
        f"{r.plate}: {len(r.bills)} 筆未繳 共 ${r.total_amount:,}（{cities}）"
    )


# ── CLI 測試 ──────────────────────────────────────────────────

if __name__ == "__main__":
    import sys
    plate = sys.argv[1] if len(sys.argv) > 1 else "ABC-1234"
    print(f"查詢 {plate} 在雙北的路邊停車費...")

    async def main():
        r = await query_plate(plate)
        print(format_result(r))
        if r.bills:
            for b in r.bills:
                print(f"  📍 {b.city} | {b.parking_date} | {b.parking_hours}h | ${b.pay_amount} | {b.bill_no}")
        await close_shared_client()

    asyncio.run(main())
