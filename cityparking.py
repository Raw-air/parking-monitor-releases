"""
城市車旅 CITY PARKING 查詢模組（RTD 睿太數位 PARKING ONLINE API）

API 端點：
  1. GET  https://api.rtd.com.tw/scan_to_pay/api/entrance/{siteVendorCode}
     → 取得場站 scanCode / siteVendorId（啟動時快取一次即可）
  2. POST https://api.rtd.com.tw/api/general/payment/search
     → 查詢車牌是否在場

不需驗證，直接 httpx 呼叫。

整合用途：
  查詢黑名單車牌是否停在城市車旅旗下停車場中任何一個。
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

BASE_URL = "https://api.rtd.com.tw"
ENTRANCE_URL = f"{BASE_URL}/scan_to_pay/api/entrance"
SEARCH_URL = f"{BASE_URL}/api/general/payment/search"

REQUEST_CONCURRENCY = 10
LOT_TIMEOUT = 5.0

# 已知場站代碼：(siteVendorCode, name_hint)
# name_hint 僅作為尚未從 API 取得名稱前的備用標籤；
# init_lots() 成功後會用 API 回傳的正式名稱覆蓋。
KNOWN_LOTS: list[tuple[str, str]] = [
    ("PSS_YA002", "城市車旅中華電信站"),
    ("PSS_YA009", "城市車旅新店民權站"),
    ("PSS_YA014", "城市車旅台大兒醫"),
    ("PSS_YA026", "新莊台北醫院"),
    ("PSS_YA033", "城市車旅國泰松仁站"),
    ("PSS_YA034", "城市車旅敦南站"),
    ("PSS_YA035", "城市車旅國泰信義營業處"),
    ("PSS_YA038", "城市車旅松德站"),
    ("PSS_YA042", "國泰潭美"),
    ("PSS_YA049", "台北建國站"),
    ("PSS_YA059", "城市車旅新莊副都心"),
    ("PSS_YA065", "城市車旅五股勞工活動中心站"),
    ("PSS_YA074", "城市車旅信義一站"),
    ("PSS_YA100", "城市車旅永康站"),
    ("PSS_YA104", "城市車旅新竹自由站"),
    ("PSS_YA111", "正光桃園廈門"),
    ("PSS_YA112", "城市車旅竹北暐順"),
    ("PSS_YA122", "赤土崎停車場"),
    ("PSS_YA132", "城市車旅信義威秀A16站"),
    ("PSS_YA133", "城市車旅信義威秀A17站"),
    ("PSS_YA135", "新竹青草湖立體停車場"),
    ("PSS_YA136", "新竹明湖公園平面停車場"),
    ("PSS_YA140", "樹林秀泰廣場停車場"),
    ("PSS_YA142", "桃園宏昌一站"),
    ("PSS_YA143", "桃園宏昌二站"),
    ("PSS_YA151", "台北馬偕停車場"),
    ("PSS_YA152", "嘉新大樓停車場"),
    ("PSS_YA153", "城市車旅福林"),
    ("PSS_YA155", "城市車旅陽明大學"),
    ("PSS_YA158", "城市車旅中壢自強站"),
    ("PSS_YA159", "城市車旅中壢忠孝黃昏站"),
    ("PSS_YA160", "城市車旅中壢復興站"),
    ("PSS_YA161", "城市車旅中壢忠孝平面站"),
    ("PSS_YA162", "城市車旅中壢復華站"),
    ("PSS_YA164", "城市車旅莊敬平面站"),
    ("PSS_YA167", "桃園醫院停車場"),
    ("PSS_YA173", "新竹台大醫院臨停區"),
    ("PSS_YA174", "城市車旅中壢龍平"),
    ("PSS_YA177", "城市車旅中壢貿東"),
    ("PSS_YA179", "城市車旅中壢龍崗"),
    ("PSS_YA180", "城市車旅國泰石牌站"),
    ("PSS_YA183", "置地廣場桃園"),
    ("PSS_YA188", "城市車旅桃園榮民總站"),
    ("PSS_YA189", "城市車旅國泰汐止宿舍"),
    ("PSS_YA193", "城市車旅龍潭佳瑪站"),
    ("PSS_YA194", "台北信基大樓站"),
    ("PSS_YA195", "城市車旅台北通化站"),
    ("PSS_YA197", "城市車旅新店合作站"),
    ("PSS_YA198", "城市車旅康達盛通重新站"),
    ("PSS_YA199", "城市車旅中壽北投站"),
]

ALL_LOT_CODES: list[str] = [code for code, _ in KNOWN_LOTS]

_lot_hint_map: dict[str, str] = {code: name for code, name in KNOWN_LOTS}


# ── 場站快取 ──────────────────────────────────────────────────

@dataclass
class _LotInfo:
    """從 entrance API 取得的場站資訊（查詢時必要）。"""
    site_vendor_code: str
    site_vendor_id: str
    scan_code: str
    name: str


_lot_cache: dict[str, _LotInfo] = {}
_cache_lock: asyncio.Lock | None = None


def _get_cache_lock() -> asyncio.Lock:
    global _cache_lock
    if _cache_lock is None:
        _cache_lock = asyncio.Lock()
    return _cache_lock


def lot_name(code: str) -> str:
    info = _lot_cache.get(code)
    if info:
        return info.name
    return _lot_hint_map.get(code, code)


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


@dataclass
class CityParkingMatch:
    plate: str
    lot_code: str
    lot_name: str
    record_id: str = ""


@dataclass
class CityParkingResult:
    plate: str
    matches: list[CityParkingMatch] = field(default_factory=list)
    success: bool = False
    error: str = ""
    bytes_transferred: int = 0
    failed_lots: list[str] = field(default_factory=list)

    @property
    def found(self) -> bool:
        return bool(self.matches)

    @property
    def locations(self) -> list[str]:
        return sorted(set(m.lot_name for m in self.matches))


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


# ── 場站初始化 ────────────────────────────────────────────────

async def _fetch_entrance(
    code: str,
    client: httpx.AsyncClient,
    timeout: float = LOT_TIMEOUT,
) -> _LotInfo | None:
    """GET entrance API 取得單一場站的 scanCode / siteVendorId。"""
    url = f"{ENTRANCE_URL}/{code}"
    try:
        resp = await client.get(url, timeout=timeout)
    except httpx.TimeoutException:
        logger.debug("CityParking entrance %s: TIMEOUT", code)
        return None
    except httpx.HTTPError as e:
        logger.debug("CityParking entrance %s: %s", code, e)
        return None

    if resp.status_code != 200:
        return None
    try:
        data = resp.json()
    except (ValueError, TypeError):
        return None

    if not isinstance(data, dict) or data.get("status") != "success":
        return None

    payload = data.get("payload", {})
    lot = payload.get("parkingLot", {})
    scan_code = lot.get("scanCode", "")
    vendor_id = lot.get("siteVendorId", "")
    name = lot.get("name", "") or _lot_hint_map.get(code, code)

    if not scan_code or not vendor_id:
        return None

    return _LotInfo(
        site_vendor_code=code,
        site_vendor_id=vendor_id,
        scan_code=scan_code,
        name=name,
    )


async def init_lots(
    codes: list[str] | None = None,
    client: httpx.AsyncClient | None = None,
    timeout: float = LOT_TIMEOUT,
) -> dict[str, _LotInfo]:
    """啟動時呼叫，向 entrance API 取得所有已知場站的 scanCode / siteVendorId 並快取。

    回傳成功取得的場站資訊 dict（code → _LotInfo）。
    """
    target_codes = codes or ALL_LOT_CODES
    active_client = client or get_shared_client(max_conn=REQUEST_CONCURRENCY + 5, timeout=timeout)

    sem = asyncio.Semaphore(REQUEST_CONCURRENCY)
    results: dict[str, _LotInfo] = {}

    async def _one(code: str):
        async with sem:
            info = await _fetch_entrance(code, active_client, timeout)
        if info:
            results[code] = info

    await asyncio.gather(*[_one(c) for c in target_codes])

    async with _get_cache_lock():
        _lot_cache.update(results)

    ok = len(results)
    fail = len(target_codes) - ok
    if fail:
        logger.warning("CityParking init_lots: %d 成功, %d 失敗", ok, fail)
    else:
        logger.info("CityParking init_lots: %d 個場站就緒", ok)
    return results


async def _ensure_cache(client: httpx.AsyncClient) -> None:
    """若快取為空，自動呼叫 init_lots()。"""
    if _lot_cache:
        return
    async with _get_cache_lock():
        if _lot_cache:
            return
        await init_lots(client=client)


# ── 場站探索 ──────────────────────────────────────────────────

async def discover_lots(
    codes: list[str],
    client: httpx.AsyncClient | None = None,
    timeout: float = LOT_TIMEOUT,
) -> list[_LotInfo]:
    """嘗試一組 siteVendorCode，回傳有效的場站列表。"""
    active_client = client or get_shared_client(max_conn=REQUEST_CONCURRENCY + 5, timeout=timeout)
    sem = asyncio.Semaphore(REQUEST_CONCURRENCY)
    found: list[_LotInfo] = []

    async def _try(code: str):
        async with sem:
            info = await _fetch_entrance(code, active_client, timeout)
        if info:
            found.append(info)

    await asyncio.gather(*[_try(c) for c in codes])
    found.sort(key=lambda x: x.site_vendor_code)
    return found


async def discover_lots_range(
    prefix: str = "PSS_YA",
    start: int = 1,
    end: int = 50,
    client: httpx.AsyncClient | None = None,
    timeout: float = LOT_TIMEOUT,
) -> list[_LotInfo]:
    """嘗試 prefix + 零補齊編號範圍（如 PSS_YA001 ~ PSS_YA050），回傳有效場站。

    找到的場站會自動加入快取。
    """
    width = len(str(end))
    codes = [f"{prefix}{i:0{width}d}" for i in range(start, end + 1)]
    results = await discover_lots(codes, client=client, timeout=timeout)

    if results:
        async with _get_cache_lock():
            for info in results:
                _lot_cache[info.site_vendor_code] = info
        logger.info(
            "CityParking discover: %s%03d~%03d 找到 %d 個場站",
            prefix, start, end, len(results),
        )
    return results


# ── 單站查詢 ──────────────────────────────────────────────────

async def _query_lot(
    plate: str,
    info: _LotInfo,
    client: httpx.AsyncClient,
    timeout: float = LOT_TIMEOUT,
) -> tuple[list[CityParkingMatch], int, str]:
    """POST 查詢單一車牌在單一場站是否在場。回傳 (matches, bytes, error)。"""
    plate_dashed = plate_dash(plate)
    body = {
        "siteVendorId": info.site_vendor_id,
        "plateNumber": plate_dashed,
        "vendorParams": {"scanCode": info.scan_code},
        "lang": "zh-TW",
    }
    try:
        resp = await client.post(SEARCH_URL, json=body, timeout=timeout)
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

    status = data.get("status", "")
    if status != "success":
        return [], nbytes, ""

    payload = data.get("payload", {})
    tasks = payload.get("paymentTasks", [])
    if not tasks:
        return [], nbytes, ""

    record_id = ""
    if isinstance(tasks, list) and tasks:
        first = tasks[0]
        if isinstance(first, dict):
            record_id = str(first.get("recordId", ""))

    matches = [CityParkingMatch(
        plate=plate_dashed,
        lot_code=info.site_vendor_code,
        lot_name=info.name,
        record_id=record_id,
    )]
    return matches, nbytes, ""


# ── 全站查詢 ──────────────────────────────────────────────────

async def query_plate_all_lots(
    plate: str,
    client: httpx.AsyncClient | None = None,
    lot_codes: list[str] | None = None,
    retries: int = 1,
    req_sem: asyncio.Semaphore | None = None,
) -> CityParkingResult:
    """查詢單一車牌在所有城市車旅停車場的在場狀態。"""
    result = CityParkingResult(plate=plate)
    active_client = client or get_shared_client(max_conn=REQUEST_CONCURRENCY + 5)

    await _ensure_cache(active_client)

    codes = list(lot_codes or _lot_cache.keys())
    if not codes:
        result.error = "無可用場站（快取為空，請先呼叫 init_lots）"
        return result

    sem = req_sem or asyncio.Semaphore(REQUEST_CONCURRENCY)
    matches: list[CityParkingMatch] = []
    failed: list[str] = []
    last_err = ""

    async def _one(code: str):
        nonlocal last_err
        info = _lot_cache.get(code)
        if not info:
            failed.append(code)
            last_err = f"場站 {code} 未初始化"
            return
        for attempt in range(retries + 1):
            if attempt:
                await asyncio.sleep(0.5)
            async with sem:
                m, nbytes, err = await _query_lot(plate, info, active_client)
            result.bytes_transferred += nbytes
            if not err:
                matches.extend(m)
                return
            last_err = err
        failed.append(code)

    await asyncio.gather(*[_one(c) for c in codes])

    order = {code: i for i, code in enumerate(codes)}
    seen: set[str] = set()
    for m in sorted(matches, key=lambda x: order.get(x.lot_code, len(order))):
        if m.lot_code not in seen:
            seen.add(m.lot_code)
            result.matches.append(m)
    result.failed_lots = sorted(failed, key=lambda c: order.get(c, 0))

    if failed and len(failed) == len(codes):
        result.error = f"全部 {len(failed)} 個場站查詢失敗（{last_err}）"
    else:
        result.success = True
        if failed:
            logger.debug("CityParking %s: %d 個場站重試後仍查不到", plate, len(failed))
    return result


# ── 批次查詢 ──────────────────────────────────────────────────

async def batch_query(
    plates: list[str],
    concurrency: int = 3,
    timeout: float = LOT_TIMEOUT,
    on_result=None,
    on_progress=None,
) -> tuple[list[CityParkingResult], dict]:
    """批次查詢多個車牌是否停在城市車旅停車場。

    concurrency = 同時查幾台車；對伺服器的總請求數由 REQUEST_CONCURRENCY 控制。
    """
    results: list[CityParkingResult] = []
    plate_sem = asyncio.Semaphore(max(1, concurrency))
    req_sem = asyncio.Semaphore(REQUEST_CONCURRENCY)
    total = len(plates)
    done = 0
    total_bytes = 0
    error_count = 0
    start_time = time.time()

    client = get_shared_client(max_conn=REQUEST_CONCURRENCY + 5, timeout=timeout)

    await _ensure_cache(client)

    async def _do(plate: str):
        nonlocal done, total_bytes, error_count
        async with plate_sem:
            r = await query_plate_all_lots(plate, client=client, req_sem=req_sem)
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
    results: list[CityParkingResult],
    out_dir: Path | None = None,
) -> Path | None:
    """將有命中紀錄的車牌匯出成 CSV。"""
    rows = [(r, r.matches) for r in results if r.matches]
    if not rows:
        return None

    target_dir = out_dir or (Path(__file__).parent / "logs")
    target_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    csv_path = target_dir / f"cityparking_{ts}.csv"

    with csv_path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "車牌", "場站代碼", "場站名稱", "recordId",
        ])
        for r, matches in rows:
            for m in matches:
                writer.writerow([
                    m.plate, m.lot_code, m.lot_name, m.record_id,
                ])

    return csv_path


def format_result(r: CityParkingResult) -> str:
    if not r.matches:
        if r.error:
            return f"{r.plate}: 查詢失敗 ({r.error})"
        return f"{r.plate}: 未在城市車旅停車場"

    lines = [f"{r.plate}: 在 {len(r.matches)} 個停車場"]
    for m in r.matches:
        lines.append(f"  🅿️ {m.lot_name} ({m.lot_code})")
    return "\n".join(lines)


# ── CLI 測試 ──────────────────────────────────────────────────

if __name__ == "__main__":
    import sys

    mode = sys.argv[1] if len(sys.argv) > 1 else "query"

    async def main():
        client = get_shared_client()

        if mode == "discover":
            prefix = sys.argv[2] if len(sys.argv) > 2 else "PSS_YA"
            start = int(sys.argv[3]) if len(sys.argv) > 3 else 1
            end = int(sys.argv[4]) if len(sys.argv) > 4 else 50
            print(f"探索 {prefix}{start:03d} ~ {prefix}{end:03d} ...")
            found = await discover_lots_range(prefix, start, end, client=client)
            if found:
                print(f"\n找到 {len(found)} 個場站：")
                for info in found:
                    print(f"  {info.site_vendor_code}: {info.name}"
                          f" (vendorId={info.site_vendor_id})")
            else:
                print("未找到任何有效場站。")

        elif mode == "init":
            print("初始化場站快取...")
            cached = await init_lots(client=client)
            for code, info in sorted(cached.items()):
                print(f"  {code}: {info.name}"
                      f" (vendorId={info.site_vendor_id}, scanCode={info.scan_code})")

        else:
            plate = mode if mode != "query" else (
                sys.argv[2] if len(sys.argv) > 2 else "ABC-1234"
            )
            print(f"初始化場站...")
            await init_lots(client=client)
            print(f"查詢 {plate} 在城市車旅全部場站...")
            r = await query_plate_all_lots(plate, client=client)
            print(format_result(r))

        await close_shared_client()

    asyncio.run(main())
