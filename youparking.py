"""
YouParking 俥亭停車 (9Parking) 查詢模組

API 端點：GET https://npcs.youparking.com.tw/psapi/parking/Data
純 query-string，不需驗證，直接 httpx 呼叫。

整合用途：
  查詢黑名單車牌是否停在俥亭旗下停車場中任何一個。
  每 30 分鐘針對名單（約 40 筆）掃描全部場站。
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

BASE_URL = "https://npcs.youparking.com.tw"
SEARCH_URL = f"{BASE_URL}/psapi/parking/Data"

REQUEST_CONCURRENCY = 10
LOT_TIMEOUT = 5.0

# 俥亭停車場站代碼與名稱：(site_code, name)
# siteCode 為整數，目前先列 1–30 作為掃描範圍，可視需要擴充。
LOTS: list[tuple[str, str]] = [
    ("1", "俥亭場站 1"),
    ("2", "俥亭場站 2"),
    ("3", "俥亭場站 3"),
    ("4", "俥亭場站 4"),
    ("5", "俥亭場站 5"),
    ("6", "俥亭場站 6"),
    ("7", "俥亭場站 7"),
    ("8", "俥亭場站 8"),
    ("9", "俥亭場站 9"),
    ("10", "俥亭場站 10"),
    ("11", "俥亭場站 11"),
    ("12", "俥亭場站 12"),
    ("13", "俥亭場站 13"),
    ("14", "俥亭場站 14"),
    ("15", "俥亭場站 15"),
    ("16", "俥亭場站 16"),
    ("17", "俥亭場站 17"),
    ("18", "俥亭場站 18"),
    ("19", "俥亭場站 19"),
    ("20", "俥亭場站 20"),
    ("21", "俥亭場站 21"),
    ("22", "俥亭場站 22"),
    ("23", "俥亭場站 23"),
    ("24", "俥亭場站 24"),
    ("25", "俥亭場站 25"),
    ("26", "俥亭場站 26"),
    ("27", "俥亭場站 27"),
    ("28", "俥亭場站 28"),
    ("29", "俥亭場站 29"),
    ("30", "俥亭場站 30"),
]

ALL_LOT_IDS: list[str] = [lid for lid, _ in LOTS]

_lot_name_map: dict[str, str] = {lid: name for lid, name in LOTS}


def set_lots(lots: list[tuple[str, str]]):
    """動態替換場站清單（例如使用者提供自訂 siteCode 列表）。"""
    global LOTS, ALL_LOT_IDS, _lot_name_map
    LOTS = list(lots)
    ALL_LOT_IDS = [lid for lid, _ in LOTS]
    _lot_name_map = {lid: name for lid, name in LOTS}


def lot_name(lid: str) -> str:
    return _lot_name_map.get(lid, f"俥亭場站 {lid}")


def plate_key(plate: str) -> str:
    return str(plate or "").upper().replace("-", "").replace(" ", "")


def plate_dash(plate: str) -> str:
    """確保車牌含有橫槓（API 需要帶橫槓的格式）。"""
    clean = plate_key(plate)
    if "-" in plate:
        return plate.upper()
    for i in range(1, len(clean)):
        if clean[i - 1].isalpha() and clean[i].isdigit():
            return clean[:i] + "-" + clean[i:]
        if clean[i - 1].isdigit() and clean[i].isalpha():
            return clean[:i] + "-" + clean[i:]
    return clean


# ── apiState 判斷 ─────────────────────────────────────────────

def _is_found(api_state: int) -> bool:
    """apiState == 0 表示有在場且有費用。"""
    return api_state == 0


def _is_free(api_state: int) -> bool:
    """apiState == 2014 表示在場但在免費時段內。"""
    return api_state == 2014


def _is_not_found(api_state: int) -> bool:
    """apiState 1013 或 2000–2999（排除 2014）= 未找到 / 無此車。"""
    if api_state == 1013:
        return True
    if 2000 <= api_state <= 2999 and api_state != 2014:
        return True
    return False


def _is_system_error(api_state: int) -> bool:
    """apiState 1000–1999（排除 1013）= 系統錯誤。"""
    return 1000 <= api_state <= 1999 and api_state != 1013


@dataclass
class YouParkingMatch:
    plate: str
    site_code: str
    site_name: str
    amount: int = 0
    in_time: str = ""
    out_time: str = ""
    is_free: bool = False


@dataclass
class YouParkingResult:
    plate: str
    matches: list[YouParkingMatch] = field(default_factory=list)
    success: bool = False
    error: str = ""
    bytes_transferred: int = 0
    failed_lots: list[str] = field(default_factory=list)

    @property
    def found(self) -> bool:
        return bool(self.matches)

    @property
    def locations(self) -> list[str]:
        return sorted(set(m.site_name for m in self.matches))

    @property
    def amount(self) -> int:
        return sum(m.amount for m in self.matches)

    @property
    def in_time(self) -> str:
        if not self.matches:
            return ""
        return self.matches[0].in_time


# ── 共用 HTTP Client ──────────────────────────────────────────

_SHARED_CLIENT: httpx.AsyncClient | None = None
_SHARED_LOOP: asyncio.AbstractEventLoop | None = None


def _build_client(max_conn: int = 20, timeout: float = LOT_TIMEOUT) -> httpx.AsyncClient:
    limits = httpx.Limits(
        max_connections=max(max_conn, 10),
        max_keepalive_connections=max(int(max_conn * 0.75), 8),
        keepalive_expiry=60.0,
    )
    headers = {
        "Accept": "application/json, text/plain, */*",
        "Accept-Encoding": "gzip, deflate",
        "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
        "Connection": "keep-alive",
        "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                       "AppleWebKit/537.36 (KHTML, like Gecko) "
                       "Chrome/131.0.0.0 Safari/537.36"),
    }
    return httpx.AsyncClient(
        limits=limits,
        timeout=timeout,
        follow_redirects=True,
        headers=headers,
    )


def get_shared_client(max_conn: int = 20, timeout: float = LOT_TIMEOUT) -> httpx.AsyncClient:
    global _SHARED_CLIENT, _SHARED_LOOP
    loop = asyncio.get_running_loop()
    if _SHARED_CLIENT is None or _SHARED_CLIENT.is_closed or _SHARED_LOOP is not loop:
        _SHARED_CLIENT = _build_client(max_conn, timeout)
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


# ── 單站查詢 ──────────────────────────────────────────────────

async def _query_lot(
    plate: str,
    site_code: str,
    client: httpx.AsyncClient,
    timeout: float = LOT_TIMEOUT,
    car_type: int = 1,
) -> tuple[list[YouParkingMatch], int, str]:
    """GET 查詢單一車牌在單一場站是否在場。回傳 (matches, bytes, error)。"""
    plate_dashed = plate_dash(plate)
    params = {
        "carNo": plate_dashed,
        "siteCode": site_code,
        "carType": str(car_type),
        "VI": "0",
        "enablePSDiscount": "false",
        "rt": "2",
    }
    try:
        resp = await client.get(SEARCH_URL, params=params, timeout=timeout)
    except httpx.TimeoutException:
        return [], 0, "TIMEOUT"
    except httpx.HTTPError as e:
        return [], 0, f"連線失敗: {e}"

    nbytes = len(resp.content)
    if resp.status_code != 200:
        return [], nbytes, f"HTTP {resp.status_code}"
    try:
        data = resp.json()
    except (ValueError, TypeError):
        return [], nbytes, "回應不是 JSON"

    if not isinstance(data, dict):
        return [], nbytes, ""

    api_state = data.get("apiState")
    if api_state is None:
        return [], nbytes, "回應缺少 apiState"

    api_state = int(api_state)

    if _is_not_found(api_state):
        return [], nbytes, ""

    if _is_system_error(api_state):
        return [], nbytes, f"系統錯誤 ({api_state})"

    if _is_found(api_state) or _is_free(api_state):
        amount = int(data.get("amount", 0))
        in_time = ""
        out_time = ""
        payment_infos = data.get("paymentInfos")
        if isinstance(payment_infos, list) and payment_infos:
            info = payment_infos[0]
            in_time = str(info.get("inTime", ""))
            out_time = str(info.get("outTime", ""))

        sname = lot_name(site_code)
        matches = [YouParkingMatch(
            plate=plate_dashed,
            site_code=site_code,
            site_name=sname,
            amount=amount,
            in_time=in_time,
            out_time=out_time,
            is_free=_is_free(api_state),
        )]
        return matches, nbytes, ""

    return [], nbytes, ""


# ── 全站查詢 ──────────────────────────────────────────────────

async def query_plate_all_lots(
    plate: str,
    client: httpx.AsyncClient | None = None,
    lot_ids: list[str] | None = None,
    retries: int = 1,
    req_sem: asyncio.Semaphore | None = None,
    car_type: int = 1,
) -> YouParkingResult:
    """查詢單一車牌在所有俥亭停車場的在場狀態（每個場站一個請求，失敗的場站重試一次）。"""
    result = YouParkingResult(plate=plate)
    lids = list(lot_ids or ALL_LOT_IDS)
    if not lids:
        result.success = True
        return result

    active_client = client or get_shared_client(max_conn=REQUEST_CONCURRENCY + 5)
    sem = req_sem or asyncio.Semaphore(REQUEST_CONCURRENCY)
    matches: list[YouParkingMatch] = []
    failed: list[str] = []
    last_err = ""

    async def _one(lid: str):
        nonlocal last_err
        for attempt in range(retries + 1):
            if attempt:
                await asyncio.sleep(0.5)
            async with sem:
                m, nbytes, err = await _query_lot(
                    plate, lid, active_client, car_type=car_type,
                )
            result.bytes_transferred += nbytes
            if not err:
                matches.extend(m)
                return
            last_err = err
        failed.append(lid)

    await asyncio.gather(*[_one(lid) for lid in lids])

    order = {lid: i for i, lid in enumerate(lids)}
    seen: set[str] = set()
    for m in sorted(matches, key=lambda x: order.get(x.site_code, len(order))):
        if m.site_code not in seen:
            seen.add(m.site_code)
            result.matches.append(m)
    result.failed_lots = sorted(failed, key=lambda c: order.get(c, 0))

    if failed and len(failed) == len(lids):
        result.error = f"全部 {len(failed)} 個場站查詢失敗（{last_err}）"
    else:
        result.success = True
        if failed:
            logger.debug("YouParking %s: %d 個場站重試後仍查不到", plate, len(failed))
    return result


# ── 批次查詢 ──────────────────────────────────────────────────

async def batch_query(
    plates: list[str],
    concurrency: int = 3,
    timeout: float = LOT_TIMEOUT,
    on_result=None,
    on_progress=None,
    car_type: int = 1,
) -> tuple[list[YouParkingResult], dict]:
    """批次查詢多個車牌是否停在俥亭停車場。

    concurrency = 同時查幾台車；對伺服器的總請求數由 REQUEST_CONCURRENCY 控制。
    car_type = 1 汽車, 2 機車。
    """
    results: list[YouParkingResult] = []
    plate_sem = asyncio.Semaphore(max(1, concurrency))
    req_sem = asyncio.Semaphore(REQUEST_CONCURRENCY)
    total = len(plates)
    done = 0
    total_bytes = 0
    error_count = 0
    start_time = time.time()

    client = get_shared_client(max_conn=REQUEST_CONCURRENCY + 5, timeout=timeout)

    async def _do(plate: str):
        nonlocal done, total_bytes, error_count
        async with plate_sem:
            r = await query_plate_all_lots(
                plate, client=client, req_sem=req_sem, car_type=car_type,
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
            if on_progress and (done % max(total // 10, 5) == 0 or done == total):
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
        "found": sum(1 for r in results if r.found),
    }
    return results, stats


# ── 報表 ──────────────────────────────────────────────────────

def save_report(
    results: list[YouParkingResult],
    out_dir: Path | None = None,
) -> Path | None:
    """將有命中紀錄的車牌匯出成 CSV。"""
    rows = [(r, r.matches) for r in results if r.matches]
    if not rows:
        return None

    target_dir = out_dir or (Path(__file__).parent / "logs")
    target_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    csv_path = target_dir / f"youparking_{ts}.csv"

    with csv_path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "車牌", "場站代碼", "場站名稱", "金額", "入場時間", "出場時間", "免費時段",
        ])
        for r, matches in rows:
            for m in matches:
                writer.writerow([
                    m.plate, m.site_code, m.site_name,
                    m.amount, m.in_time, m.out_time,
                    "是" if m.is_free else "",
                ])

    return csv_path


def format_result(r: YouParkingResult) -> str:
    if not r.matches:
        if r.error:
            return f"{r.plate}: 查詢失敗 ({r.error})"
        return f"{r.plate}: 未在俥亭停車場"

    lines = [f"{r.plate}: 在 {len(r.matches)} 個停車場"]
    for m in r.matches:
        status = "免費時段" if m.is_free else f"${m.amount}"
        detail = f"入場 {m.in_time}" if m.in_time else ""
        lines.append(f"  🅿️ {m.site_name} ({m.site_code}) {status} {detail}".rstrip())
    return "\n".join(lines)


# ── CLI 測試 ──────────────────────────────────────────────────

if __name__ == "__main__":
    import sys

    plate = sys.argv[1] if len(sys.argv) > 1 else "ABC-1234"
    print(f"查詢 {plate} 在俥亭全部場站...")

    async def main():
        r = await query_plate_all_lots(plate)
        print(format_result(r))
        await close_shared_client()

    asyncio.run(main())
