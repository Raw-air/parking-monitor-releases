"""
Altob 歐特儀 KDM 停車場查詢模組

API 端點：POST https://kdm.altob.com.tw/Home/CarSearch
純 form-encoded，不需驗證，直接 httpx 呼叫。

整合用途：
  查詢黑名單車牌是否停在歐特儀旗下停車場中任何一個。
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

BASE_URL = "https://kdm.altob.com.tw"
SEARCH_URL = f"{BASE_URL}/Home/CarSearch"
VIEW_URL = f"{BASE_URL}/Home/CarView"

REQUEST_CONCURRENCY = 10
LOT_TIMEOUT = 5.0

# 歐特儀旗下所有停車場代碼與名稱：(decimal_id, name)
LOTS: list[tuple[str, str]] = [
    ("12115", "新北市永和國小"),
    ("40701", "台中榮總"),
    ("40925", "高雄鼓山"),
    ("40709", "台中科博"),
    ("11201", "台北市兩廳院"),
    ("14110", "台中航空站"),
    ("40922", "台北市松壽"),
    ("40920", "高雄自強"),
    ("10301", "基隆信二"),
    ("10501", "高雄大東"),
    ("12118", "台北大學"),
    ("40935", "台北中山堂"),
    ("50035", "台北航空站第一"),
    ("50036", "台北航空站第二"),
    ("50037", "台北航空站第三"),
    ("70299", "台北臺大辛亥"),
    ("70300", "台大健康大樓"),
    ("40923", "台北市府前"),
    ("50033", "高雄文化中心"),
    ("50096", "鳳山火車站"),
    ("50116", "高雄榮民總醫院"),
    ("40808", "新北市民廣場"),
]

ALL_LOT_IDS: list[str] = [lid for lid, _ in LOTS]

_lot_name_map: dict[str, str] = {lid: name for lid, name in LOTS}


def lot_name(lid: str) -> str:
    return _lot_name_map.get(lid, lid)


def lot_hex(lid: str) -> str:
    """將十進位場站 ID 轉為十六進位字串（用於 CarView URL）。"""
    try:
        return format(int(lid), "X")
    except ValueError:
        return lid


def plate_key(plate: str) -> str:
    return str(plate or "").upper().replace("-", "").replace(" ", "")


def plate_dash(plate: str) -> str:
    """確保車牌含有橫槓（API 需要帶橫槓的格式）。"""
    clean = plate_key(plate)
    if "-" in plate:
        return plate.upper()
    # 嘗試在數字與字母交界處插入橫槓：ABC1234 → ABC-1234
    for i in range(1, len(clean)):
        if clean[i - 1].isalpha() and clean[i].isdigit():
            return clean[:i] + "-" + clean[i:]
        if clean[i - 1].isdigit() and clean[i].isalpha():
            return clean[:i] + "-" + clean[i:]
    return clean


@dataclass
class AltobMatch:
    plate: str
    lot_id: str
    lot_name: str
    view_url: str


@dataclass
class AltobResult:
    plate: str
    matches: list[AltobMatch] = field(default_factory=list)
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


# ── 單站查詢 ──────────────────────────────────────────────────

async def _query_lot(
    plate: str,
    lid: str,
    client: httpx.AsyncClient,
    timeout: float = LOT_TIMEOUT,
) -> tuple[list[AltobMatch], int, str]:
    """POST 查詢單一車牌在單一場站是否在場。回傳 (matches, bytes, error)。"""
    plate_dashed = plate_dash(plate)
    form_data = f"InputCarNo={plate_dashed}&InputSid={lid}"
    headers = {
        "Content-Type": "application/x-www-form-urlencoded",
        "Origin": BASE_URL,
        "Referer": f"{BASE_URL}/",
    }
    try:
        resp = await client.post(
            SEARCH_URL, content=form_data, headers=headers, timeout=timeout,
        )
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

    result_code = data.get("result_code", "")
    if result_code != "OK":
        return [], nbytes, ""

    lname = lot_name(lid)
    hex_sid = lot_hex(lid)
    url = f"{VIEW_URL}/{plate_dashed}&{hex_sid}"
    matches = [AltobMatch(
        plate=plate_dashed,
        lot_id=lid,
        lot_name=lname,
        view_url=url,
    )]
    return matches, nbytes, ""


# ── 全站查詢 ──────────────────────────────────────────────────

async def query_plate_all_lots(
    plate: str,
    client: httpx.AsyncClient | None = None,
    lot_ids: list[str] | None = None,
    retries: int = 1,
    req_sem: asyncio.Semaphore | None = None,
) -> AltobResult:
    """查詢單一車牌在所有歐特儀停車場的在場狀態（每個場站一個請求，失敗的場站重試一次）。"""
    result = AltobResult(plate=plate)
    lids = list(lot_ids or ALL_LOT_IDS)
    if not lids:
        result.success = True
        return result

    active_client = client or get_shared_client(max_conn=REQUEST_CONCURRENCY + 5)
    sem = req_sem or asyncio.Semaphore(REQUEST_CONCURRENCY)
    matches: list[AltobMatch] = []
    failed: list[str] = []
    last_err = ""

    async def _one(lid: str):
        nonlocal last_err
        for attempt in range(retries + 1):
            if attempt:
                await asyncio.sleep(0.5)
            async with sem:
                m, nbytes, err = await _query_lot(plate, lid, active_client)
            result.bytes_transferred += nbytes
            if not err:
                matches.extend(m)
                return
            last_err = err
        failed.append(lid)

    await asyncio.gather(*[_one(lid) for lid in lids])

    # 去重、排序
    order = {lid: i for i, lid in enumerate(lids)}
    seen: set[str] = set()
    for m in sorted(matches, key=lambda x: order.get(x.lot_id, len(order))):
        if m.lot_id not in seen:
            seen.add(m.lot_id)
            result.matches.append(m)
    result.failed_lots = sorted(failed, key=lambda c: order.get(c, 0))

    if failed and len(failed) == len(lids):
        result.error = f"全部 {len(failed)} 個場站查詢失敗（{last_err}）"
    else:
        result.success = True
        if failed:
            logger.debug("Altob %s: %d 個場站重試後仍查不到", plate, len(failed))
    return result


# ── 批次查詢 ──────────────────────────────────────────────────

async def batch_query(
    plates: list[str],
    concurrency: int = 3,
    timeout: float = LOT_TIMEOUT,
    on_result=None,
    on_progress=None,
) -> tuple[list[AltobResult], dict]:
    """批次查詢多個車牌是否停在歐特儀停車場。

    concurrency = 同時查幾台車；對伺服器的總請求數由 REQUEST_CONCURRENCY 控制。
    """
    results: list[AltobResult] = []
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
    results: list[AltobResult],
    out_dir: Path | None = None,
) -> Path | None:
    """將有命中紀錄的車牌匯出成 CSV。"""
    rows = [(r, r.matches) for r in results if r.matches]
    if not rows:
        return None

    target_dir = out_dir or (Path(__file__).parent / "logs")
    target_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    csv_path = target_dir / f"altob_{ts}.csv"

    with csv_path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "車牌", "場站代碼", "場站名稱", "詳情連結",
        ])
        for r, matches in rows:
            for m in matches:
                writer.writerow([
                    m.plate, m.lot_id, m.lot_name, m.view_url,
                ])

    return csv_path


def format_result(r: AltobResult) -> str:
    if not r.matches:
        if r.error:
            return f"{r.plate}: 查詢失敗 ({r.error})"
        return f"{r.plate}: 未在歐特儀停車場"

    lines = [f"{r.plate}: 在 {len(r.matches)} 個停車場"]
    for m in r.matches:
        lines.append(f"  🅿️ {m.lot_name} ({m.lot_id})")
    return "\n".join(lines)


# ── CLI 測試 ──────────────────────────────────────────────────

if __name__ == "__main__":
    import sys

    plate = sys.argv[1] if len(sys.argv) > 1 else "ABC-1234"
    print(f"查詢 {plate} 在歐特儀全部場站...")

    async def main():
        r = await query_plate_all_lots(plate)
        print(format_result(r))
        await close_shared_client()

    asyncio.run(main())
