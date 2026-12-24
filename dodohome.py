"""
DodoHome 嘟嘟房停車場查詢模組

API 端點：https://www.dodohome.com.tw/iwebpay/doSearchCar.aspx
ASP.NET WebForms，逐站查詢。

整合用途：
  查詢黑名單車牌是否停在嘟嘟房旗下停車場中任何一個。
  每 30 分鐘針對名單（約 40 筆）掃描全部站點。
"""

from __future__ import annotations

import asyncio
import csv
import logging
import re
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import httpx
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

BASE_URL = "https://www.dodohome.com.tw/iwebpay"
SEARCH_PATH = "doSearchCar.aspx"
SEARCH_URL = f"{BASE_URL}/{SEARCH_PATH}"

REQUEST_CONCURRENCY = 6
STATION_TIMEOUT = 20.0
DODOHOME_MAX_PLATES = 40

# 嘟嘟房旗下站點：(ptcl, station_code, station_name)
# ptcl 是加密參數，每個 ptcl 對應一個或多個站點。
# 新增站點時，只需要在此清單追加 tuple 即可。
STATIONS: list[tuple[str, str, str]] = [
    # (ptcl, station_code, station_name)
    ("pAx6jV1Q%2Fl0qOFhUt3HpGg", "TP541", "八德立體站"),
]

_station_name_map: dict[str, str] = {code: name for _, code, name in STATIONS}


def station_name(code: str) -> str:
    return _station_name_map.get(code, code)


def plate_key(plate: str) -> str:
    return str(plate or "").upper().replace("-", "").replace(" ", "")


# ── ASP.NET Form Token 快取 ───────────────────────────────────

@dataclass
class _FormTokens:
    viewstate: str = ""
    viewstate_generator: str = ""
    event_validation: str = ""
    hid_guid: str = ""
    csrftoken: str = ""
    available_stations: list[tuple[str, str]] = field(default_factory=list)
    fetched_at: float = 0.0
    ttl: float = 600.0  # 10 分鐘

    @property
    def valid(self) -> bool:
        return bool(self.viewstate) and (time.time() - self.fetched_at) < self.ttl


# 每個 ptcl 有獨立的 Token 快取
_token_cache: dict[str, _FormTokens] = {}
_TOKEN_LOCK: asyncio.Lock | None = None
_TOKEN_LOCK_LOOP: asyncio.AbstractEventLoop | None = None


@dataclass
class DodoHomeMatch:
    plate: str
    station_code: str
    station_name: str
    car_type: str       # "C" = 汽車, "M" = 機車
    pay_type: str       # 從 img paytype 屬性取得


@dataclass
class DodoHomeResult:
    plate: str
    matches: list[DodoHomeMatch] = field(default_factory=list)
    success: bool = False
    error: str = ""
    bytes_transferred: int = 0
    failed_stations: list[str] = field(default_factory=list)

    @property
    def found(self) -> bool:
        return bool(self.matches)

    @property
    def locations(self) -> list[str]:
        return sorted(set(m.station_name for m in self.matches))


# ── 共用 HTTP Client ──────────────────────────────────────────

_SHARED_CLIENT: httpx.AsyncClient | None = None
_SHARED_LOOP: asyncio.AbstractEventLoop | None = None


def _build_client(max_conn: int = 20, timeout: float = STATION_TIMEOUT) -> httpx.AsyncClient:
    limits = httpx.Limits(
        max_connections=max(max_conn, 10),
        max_keepalive_connections=max(int(max_conn * 0.75), 8),
        keepalive_expiry=60.0,
    )
    headers = {
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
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


def get_shared_client(max_conn: int = 20, timeout: float = STATION_TIMEOUT) -> httpx.AsyncClient:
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


# ── ASP.NET Form Token 取得 ───────────────────────────────────

async def _fetch_form_tokens(
    client: httpx.AsyncClient,
    ptcl: str,
    force: bool = False,
) -> _FormTokens:
    """GET doSearchCar.aspx?ptcl=... 取得 ASP.NET 表單 Token。

    每個 ptcl 獨立快取 10 分鐘，多個請求同時要 Token 時只會真的去抓一次。
    """
    global _TOKEN_LOCK, _TOKEN_LOCK_LOOP

    cached = _token_cache.get(ptcl)
    if not force and cached and cached.valid:
        return cached

    loop = asyncio.get_running_loop()
    if _TOKEN_LOCK is None or _TOKEN_LOCK_LOOP is not loop:
        _TOKEN_LOCK, _TOKEN_LOCK_LOOP = asyncio.Lock(), loop

    async with _TOKEN_LOCK:
        cached = _token_cache.get(ptcl)
        fresh = cached and cached.viewstate and time.time() - cached.fetched_at < 5
        if cached and cached.valid and (not force or fresh):
            return cached
        return await _download_form_tokens(client, ptcl)


async def _download_form_tokens(
    client: httpx.AsyncClient,
    ptcl: str,
) -> _FormTokens:
    url = f"{SEARCH_URL}?ptcl={ptcl}"
    try:
        resp = await client.get(url, timeout=15.0)
    except httpx.TimeoutException:
        raise RuntimeError(f"DodoHome 取得表單 Token 逾時 (ptcl={ptcl})")
    except httpx.HTTPError as e:
        raise RuntimeError(f"DodoHome 取得表單 Token 連線失敗: {e}")

    if resp.status_code != 200:
        raise RuntimeError(f"DodoHome 取得表單 Token HTTP {resp.status_code}")

    html = resp.text
    soup = BeautifulSoup(html, "html.parser")

    def _hidden(name: str) -> str:
        tag = soup.find("input", attrs={"name": name})
        if tag:
            return tag.get("value", "")
        return ""

    viewstate = _hidden("__VIEWSTATE")
    viewstate_generator = _hidden("__VIEWSTATEGENERATOR")
    event_validation = _hidden("__EVENTVALIDATION")
    hid_guid = _hidden("hidGUID")
    csrftoken = _hidden("csrftoken")

    if not viewstate:
        raise RuntimeError(f"DodoHome 頁面找不到 __VIEWSTATE (ptcl={ptcl})")

    # 解析 <select name="dropStation"> 中的站點列表
    available_stations: list[tuple[str, str]] = []
    select_tag = soup.find("select", attrs={"name": "dropStation"})
    if select_tag:
        for option in select_tag.find_all("option"):
            val = option.get("value", "")
            text = option.get_text(strip=True)
            if val:
                available_stations.append((val, text))

    tokens = _FormTokens(
        viewstate=viewstate,
        viewstate_generator=viewstate_generator,
        event_validation=event_validation,
        hid_guid=hid_guid,
        csrftoken=csrftoken,
        available_stations=available_stations,
        fetched_at=time.time(),
    )
    _token_cache[ptcl] = tokens
    logger.debug(
        "DodoHome Token 取得成功 (ptcl=%s, %d stations, %d bytes)",
        ptcl, len(available_stations), len(html),
    )
    return tokens


# ── 單站查詢 ──────────────────────────────────────────────────

async def _query_station(
    plate: str,
    ptcl: str,
    station_code: str,
    client: httpx.AsyncClient,
    tokens: _FormTokens,
    timeout: float = STATION_TIMEOUT,
) -> tuple[list[DodoHomeMatch], int, str]:
    """POST 查詢單一車牌在單一站點是否在場。回傳 (matches, bytes, error)。"""
    clean_plate = plate_key(plate)
    url = f"{SEARCH_URL}?ptcl={ptcl}"

    form_data = {
        "__EVENTTARGET": "",
        "__EVENTARGUMENT": "",
        "__LASTFOCUS": "",
        "__VIEWSTATE": tokens.viewstate,
        "__VIEWSTATEGENERATOR": tokens.viewstate_generator,
        "__EVENTVALIDATION": tokens.event_validation,
        "dropStation": station_code,
        "radCarType": "C",
        "txtCarnum": clean_plate,
        "btnSCar": "車號查詢",
        "hidGUID": tokens.hid_guid,
        "csrftoken": tokens.csrftoken,
    }

    headers = {
        "Content-Type": "application/x-www-form-urlencoded",
        "Origin": "https://www.dodohome.com.tw",
        "Referer": url,
    }

    try:
        resp = await client.post(url, data=form_data, headers=headers, timeout=timeout)
    except httpx.TimeoutException:
        return [], 0, "TIMEOUT"
    except httpx.HTTPError as e:
        return [], 0, f"連線失敗: {e}"

    nbytes = len(resp.content)
    if resp.status_code != 200:
        return [], nbytes, f"HTTP {resp.status_code}"

    html = resp.text
    sname = _station_name_map.get(station_code, station_code)

    # 解析回應：尋找帶有 carnum 屬性的 <img> 標籤
    matches: list[DodoHomeMatch] = []
    soup = BeautifulSoup(html, "html.parser")

    # 方法 1：找 <img carnum="..."> 標籤
    img_tags = soup.find_all("img", attrs={"carnum": True})
    for img in img_tags:
        carnum = str(img.get("carnum", ""))
        if plate_key(carnum) == clean_plate:
            pay_type = str(img.get("paytype", ""))
            matches.append(DodoHomeMatch(
                plate=carnum or clean_plate,
                station_code=station_code,
                station_name=sname,
                car_type="C",
                pay_type=pay_type,
            ))

    # 方法 2：如果沒有 img 標籤，檢查 tbcarpic 表格中是否有內容
    if not matches:
        tb = soup.find("table", attrs={"id": "tbcarpic"})
        if tb:
            # 表格存在且有 img 子元素（無 carnum 屬性的備用判斷）
            inner_imgs = tb.find_all("img")
            for img in inner_imgs:
                src = str(img.get("src", ""))
                if src and "nocar" not in src.lower():
                    # 有車輛圖片，視為命中
                    pay_type = str(img.get("paytype", ""))
                    matches.append(DodoHomeMatch(
                        plate=clean_plate,
                        station_code=station_code,
                        station_name=sname,
                        car_type="C",
                        pay_type=pay_type,
                    ))

    # 檢查是否有「查無資料」訊息
    divmsg = soup.find("div", attrs={"id": "divmsg"})
    if divmsg:
        msg_text = divmsg.get_text(strip=True)
        if "查無" in msg_text or "無資料" in msg_text:
            return [], nbytes, ""

    # 更新 Token（ASP.NET 表單送出後 __VIEWSTATE 等值會更新）
    new_vs = ""
    vs_tag = soup.find("input", attrs={"name": "__VIEWSTATE"})
    if vs_tag:
        new_vs = vs_tag.get("value", "")
    if new_vs and new_vs != tokens.viewstate:
        tokens.viewstate = new_vs
        ev_tag = soup.find("input", attrs={"name": "__EVENTVALIDATION"})
        if ev_tag:
            tokens.event_validation = ev_tag.get("value", "")
        vsg_tag = soup.find("input", attrs={"name": "__VIEWSTATEGENERATOR"})
        if vsg_tag:
            tokens.viewstate_generator = vsg_tag.get("value", "")
        guid_tag = soup.find("input", attrs={"name": "hidGUID"})
        if guid_tag:
            tokens.hid_guid = guid_tag.get("value", "")
        csrf_tag = soup.find("input", attrs={"name": "csrftoken"})
        if csrf_tag:
            tokens.csrftoken = csrf_tag.get("value", "")

    return matches, nbytes, ""


# ── 全站查詢 ──────────────────────────────────────────────────

async def query_plate_all_stations(
    plate: str,
    client: httpx.AsyncClient | None = None,
    retries: int = 1,
    req_sem: asyncio.Semaphore | None = None,
) -> DodoHomeResult:
    """查詢單一車牌在所有嘟嘟房站點的在場狀態。"""
    result = DodoHomeResult(plate=plate)
    if not STATIONS:
        result.success = True
        return result

    active_client = client or get_shared_client(max_conn=REQUEST_CONCURRENCY + 5)
    sem = req_sem or asyncio.Semaphore(REQUEST_CONCURRENCY)
    matches: list[DodoHomeMatch] = []
    failed: list[str] = []
    last_err = ""

    async def _one(ptcl: str, scode: str, sname: str):
        nonlocal last_err
        for attempt in range(retries + 1):
            if attempt:
                await asyncio.sleep(0.5)
            try:
                tokens = await _fetch_form_tokens(active_client, ptcl)
            except Exception as e:
                last_err = f"Token 取得失敗: {e}"
                continue
            async with sem:
                m, nbytes, err = await _query_station(
                    plate, ptcl, scode, active_client, tokens,
                )
            result.bytes_transferred += nbytes
            if not err:
                matches.extend(m)
                return
            last_err = err
            if err in ("TIMEOUT", "連線失敗"):
                # Token 可能仍有效，只重試請求
                pass
            else:
                # 其他錯誤（HTTP 500 等），嘗試重新取得 Token
                try:
                    await _fetch_form_tokens(active_client, ptcl, force=True)
                except Exception:
                    pass
        failed.append(scode)

    await asyncio.gather(*[_one(p, s, n) for p, s, n in STATIONS])

    # 去重、排序
    order = {s: i for i, (_, s, _) in enumerate(STATIONS)}
    seen: set[str] = set()
    for m in sorted(matches, key=lambda x: order.get(x.station_code, len(order))):
        k = f"{m.station_code}:{plate_key(m.plate)}"
        if k not in seen:
            seen.add(k)
            result.matches.append(m)
    result.failed_stations = sorted(failed, key=lambda c: order.get(c, 0))

    if failed and len(failed) == len(STATIONS):
        result.error = f"全部 {len(failed)} 個站點查詢失敗（{last_err}）"
    else:
        result.success = True
        if failed:
            logger.debug("DodoHome %s: %d 個站點重試後仍查不到", plate, len(failed))
    return result


# ── 批次查詢 ──────────────────────────────────────────────────

async def batch_query(
    plates: list[str],
    concurrency: int = 3,
    timeout: float = STATION_TIMEOUT,
    on_result=None,
    on_progress=None,
) -> tuple[list[DodoHomeResult], dict]:
    """批次查詢多個車牌是否停在嘟嘟房停車場。

    concurrency = 同時查幾台車；對伺服器的總請求數由 REQUEST_CONCURRENCY 控制。
    """
    results: list[DodoHomeResult] = []
    plate_sem = asyncio.Semaphore(max(1, concurrency))
    req_sem = asyncio.Semaphore(REQUEST_CONCURRENCY)
    total = len(plates)
    done = 0
    total_bytes = 0
    error_count = 0
    start_time = time.time()

    client = get_shared_client(max_conn=REQUEST_CONCURRENCY + 5, timeout=timeout)

    # 預取第一個 ptcl 的 Token
    if STATIONS:
        try:
            await _fetch_form_tokens(client, STATIONS[0][0])
        except Exception as e:
            logger.warning("DodoHome 預取 Token 失敗，查詢時逐筆重試: %s", e)

    async def _do(plate: str):
        nonlocal done, total_bytes, error_count
        async with plate_sem:
            r = await query_plate_all_stations(plate, client=client, req_sem=req_sem)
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
    results: list[DodoHomeResult],
    out_dir: Path | None = None,
) -> Path | None:
    """將有命中紀錄的車牌匯出成 CSV。"""
    rows = [(r, r.matches) for r in results if r.matches]
    if not rows:
        return None

    target_dir = out_dir or (Path(__file__).parent / "logs")
    target_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    csv_path = target_dir / f"dodohome_{ts}.csv"

    with csv_path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "車牌", "站點代碼", "站點名稱", "車種", "付費類型",
        ])
        for r, matches in rows:
            for m in matches:
                writer.writerow([
                    m.plate, m.station_code, m.station_name,
                    m.car_type, m.pay_type,
                ])

    return csv_path


def format_result(r: DodoHomeResult) -> str:
    if not r.matches:
        if r.error:
            return f"{r.plate}: 查詢失敗 ({r.error})"
        return f"{r.plate}: 未在嘟嘟房停車場"

    lines = [f"{r.plate}: 在 {len(r.matches)} 個停車場"]
    for m in r.matches:
        lines.append(f"  🅿️ {m.station_name} ({m.station_code})")
    return "\n".join(lines)


# ── CLI 測試 ──────────────────────────────────────────────────

if __name__ == "__main__":
    import sys

    plate = sys.argv[1] if len(sys.argv) > 1 else "ABC-1234"
    print(f"[DDH_PROG] 查詢 {plate} 在嘟嘟房全部站點...")
    print(f"[DDH_PLATES] {plate}")

    async def main():
        r = await query_plate_all_stations(plate)
        print(format_result(r))
        await close_shared_client()

    asyncio.run(main())
