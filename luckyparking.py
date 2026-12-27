"""
Lucky Parking 停車場查詢模組

API 端點：https://payment.rent-luckyparking.com/api/Parking/CarStatus
需要 Cloudflare Turnstile 人機驗證 Token，使用 patchright 瀏覽器自動取得。
查詢也在瀏覽器內用 fetch() 完成，省去 SSL 憑證問題。

整合用途：
  查詢黑名單車牌是否停在 Lucky Parking 旗下停車場（例如中和國小地下停車場）。
  僅查詢、不繳費。查到即推送 Discord 通知。
"""

from __future__ import annotations

import asyncio
import csv
import json
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

logger = logging.getLogger(__name__)

BASE_URL = "https://payment.rent-luckyparking.com"
CAR_STATUS_URL = f"{BASE_URL}/api/Parking/CarStatus"

PARKING_LOTS: dict[str, str] = {
    "dari030": "中和國小地下停車場",
}

DEFAULT_PARKING_ID = "dari030"

# 只開 1 頁，完全序列化查詢，模擬真人操作節奏
TOKEN_PAGES = 1
# 等待 Turnstile 自動解題的超時秒數
TURNSTILE_TIMEOUT = 20.0
# 每筆查詢之間的最小間隔（秒），模擬真人操作，避免 429
QUERY_MIN_INTERVAL = 8.0
# 收到 429 時最多重試幾次
MAX_429_RETRIES = 2

# 從 hidden input 或 JS 變數讀取 Turnstile token
JS_GET_TOKEN = """() => {
    if (typeof captchaToken !== 'undefined' && captchaToken) return captchaToken;
    const inp = document.querySelector('input[name="cf-turnstile-response"]');
    return inp ? inp.value : '';
}"""

# 重置 Turnstile（清掉 hidden input 讓下次重新解題）
JS_RESET = """() => {
    if (typeof captchaToken !== 'undefined') captchaToken = '';
    if (typeof resetTurnstile === 'function') { resetTurnstile(); return; }
    if (typeof turnstile !== 'undefined' && turnstileWidgetId !== null) {
        try { turnstile.reset(turnstileWidgetId); } catch(e) {}
        return;
    }
    const inp = document.querySelector('input[name="cf-turnstile-response"]');
    if (inp) inp.value = '';
}"""


def plate_key(plate: str) -> str:
    return str(plate or "").upper().replace("-", "").replace(" ", "")


@dataclass
class LuckyParkingMatch:
    plate: str
    parking_id: str
    parking_name: str
    check_in_date: str
    check_in_time: str
    accumulated_time: str
    price: str
    picture_link: str = ""


@dataclass
class LuckyParkingResult:
    plate: str
    parking_id: str = DEFAULT_PARKING_ID
    match: LuckyParkingMatch | None = None
    success: bool = False
    error: str = ""
    bytes_transferred: int = 0

    @property
    def found(self) -> bool:
        return self.match is not None


# ── 瀏覽器 Token 池 ──────────────────────────────────────────

class _BrowserPool:
    """管理多個瀏覽器分頁，各自獨立解 Turnstile 產生 Token。

    Token 用完就重載頁面（managed widget 的 reset 不可靠，重載最穩）。
    查詢也在瀏覽器內用 fetch() 完成。
    """

    def __init__(self, num_pages: int = TOKEN_PAGES, parking_id: str = DEFAULT_PARKING_ID):
        self.num_pages = num_pages
        self.parking_id = parking_id
        self._playwright = None
        self._browser = None
        self._pages: list = []
        self._page_locks: list[asyncio.Lock] = []
        self._started = False

    async def start(self):
        if self._started:
            return
        from patchright.async_api import async_playwright
        from batch_processor import find_browser_exe

        chrome_path = find_browser_exe()
        logger.info("Lucky Parking: 使用瀏覽器 %s", chrome_path)

        self._playwright = await async_playwright().start()
        self._browser = await self._playwright.chromium.launch(
            executable_path=chrome_path,
            headless=False,
            args=[
                "--no-first-run",
                "--no-default-browser-check",
                "--disable-gpu",
                "--window-position=-3000,-3000",
                "--window-size=480,720",
            ],
        )
        ctx = await self._browser.new_context(viewport={"width": 480, "height": 720})

        url = f"{BASE_URL}/?ParkingID={self.parking_id}"
        for i in range(self.num_pages):
            page = await ctx.new_page()
            await page.goto(url, wait_until="domcontentloaded", timeout=30000)
            await self._wait_token(page)
            self._pages.append(page)
            self._page_locks.append(asyncio.Lock())
            logger.debug("Lucky Parking Token 分頁 %d 就緒", i + 1)

        self._started = True
        logger.info("Lucky Parking 瀏覽器啟動完成（%d 頁）", self.num_pages)

    async def _wait_token(self, page, timeout: float = TURNSTILE_TIMEOUT) -> str:
        deadline = time.time() + timeout
        while time.time() < deadline:
            token = await page.evaluate(JS_GET_TOKEN)
            if token:
                return token
            await asyncio.sleep(0.4)
        raise TimeoutError(f"Turnstile 驗證超時（{timeout}s）")

    async def query_plate(self, plate: str, parking_id: str = "") -> dict:
        """在瀏覽器內取 Token + 呼叫 API，回傳 {status, body}。

        整個流程（等 Token → 查 API → 重載頁面 → 等新 Token）都在鎖內完成，
        確保不會被下一筆查詢中斷。
        """
        pid = parking_id or self.parking_id
        clean = plate_key(plate)

        # 搶一頁來用（哪頁空就用哪頁，所有頁面都在忙就等）
        while True:
            for idx in range(len(self._pages)):
                lock = self._page_locks[idx]
                if lock.locked():
                    continue
                async with lock:
                    page = self._pages[idx]
                    try:
                        await self._wait_token(page, timeout=TURNSTILE_TIMEOUT)
                    except TimeoutError:
                        try:
                            await page.goto(
                                f"{BASE_URL}/?ParkingID={self.parking_id}",
                                wait_until="domcontentloaded", timeout=30000,
                            )
                            await self._wait_token(page, timeout=TURNSTILE_TIMEOUT)
                        except Exception:
                            continue

                    # 在瀏覽器內用 fetch 查 API（同源，不受 CORS/SSL 影響）
                    result = await page.evaluate(f"""async () => {{
                        try {{
                            const token = (typeof captchaToken !== 'undefined' && captchaToken)
                                ? captchaToken
                                : (document.querySelector('input[name="cf-turnstile-response"]') || {{}}).value || '';
                            const resp = await fetch('/api/Parking/CarStatus', {{
                                method: 'POST',
                                headers: {{'Content-Type': 'application/json'}},
                                body: JSON.stringify({{
                                    ParkingID: '{pid}',
                                    plateNumber: '{clean}',
                                    captchaToken: token
                                }})
                            }});
                            const text = await resp.text();
                            return {{status: resp.status, body: text, ok: true}};
                        }} catch(e) {{
                            return {{status: 0, body: e.message, ok: false}};
                        }}
                    }}""")

                    # Token 一次性 → 查完重載頁面拿新 Token（在鎖內完成，不被中斷）
                    try:
                        await page.goto(
                            f"{BASE_URL}/?ParkingID={self.parking_id}",
                            wait_until="domcontentloaded", timeout=30000,
                        )
                    except Exception:
                        pass

                    return result

            # 所有頁面都在忙，等一下再試
            await asyncio.sleep(0.5)

    async def close(self):
        if self._browser:
            try:
                await self._browser.close()
            except Exception:
                pass
        if self._playwright:
            try:
                await self._playwright.stop()
            except Exception:
                pass
        self._pages.clear()
        self._page_locks.clear()
        self._started = False


_last_query_time = 0.0

_pool: _BrowserPool | None = None


async def _get_pool(parking_id: str = DEFAULT_PARKING_ID) -> _BrowserPool:
    global _pool
    if _pool is None or not _pool._started:
        _pool = _BrowserPool(parking_id=parking_id)
        await _pool.start()
    return _pool


async def close_pool():
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


async def close_http_client():
    """相容舊介面，不再需要獨立 HTTP client。"""
    pass


# ── 單筆查詢 ──────────────────────────────────────────────────

async def query_plate(
    plate: str,
    parking_id: str = DEFAULT_PARKING_ID,
    pool: _BrowserPool | None = None,
    **_kw,
) -> LuckyParkingResult:
    """查詢單一車牌是否停在指定 Lucky Parking 停車場。

    內建速率控制（每筆間隔 8 秒）與 429 自動等待重試，
    盡最大努力避免被伺服器限流。
    """
    import re
    global _last_query_time
    result = LuckyParkingResult(plate=plate, parking_id=parking_id)
    clean = plate_key(plate)
    if not clean:
        result.error = "車牌為空"
        return result

    active_pool = pool or await _get_pool(parking_id)

    for attempt in range(1 + MAX_429_RETRIES):
        # 速率控制：每筆至少隔 8 秒
        now = time.time()
        gap = QUERY_MIN_INTERVAL - (now - _last_query_time)
        if gap > 0:
            await asyncio.sleep(gap)
        _last_query_time = time.time()

        try:
            resp = await active_pool.query_plate(plate, parking_id)
        except Exception as e:
            result.error = f"查詢失敗: {e}"
            return result

        if not resp.get("ok"):
            result.error = resp.get("body", "未知錯誤")
            return result

        status = resp.get("status", 0)
        body = resp.get("body", "")
        result.bytes_transferred = len(body.encode("utf-8", errors="replace"))

        if status == 403:
            result.error = "人機驗證失敗（403）"
            return result

        if status == 429:
            wait_match = re.search(r"(\d+)\s*分鐘", body)
            if wait_match and attempt < MAX_429_RETRIES:
                wait_min = int(wait_match.group(1))
                wait_sec = wait_min * 60 + 10  # 多等 10 秒安全邊界
                logger.warning("Lucky Parking 被限流，等待 %d 分鐘後自動重試 (%s)...",
                               wait_min, plate)
                await asyncio.sleep(wait_sec)
                _last_query_time = time.time()
                continue
            wait_info = f"，需等 {wait_match.group(1)} 分鐘" if wait_match else ""
            result.error = f"查詢過於頻繁（429{wait_info}）"
            return result

        if status == 400 or status == 404:
            result.success = True
            return result
        if status != 200:
            result.success = True
            return result

        # status == 200，跳出重試迴圈
        break

    # 解析回應
    try:
        data = json.loads(body)
    except (ValueError, TypeError):
        # 非 JSON 回應（可能是 "查無車號" 純文字）
        result.success = True
        return result

    records = data.get("data") or []
    if not records:
        result.success = True
        return result

    # 有資料代表車在場！
    r = records[0]
    parking_name = PARKING_LOTS.get(parking_id, r.get("parkingSite", parking_id))
    acc = r.get("accumulatedTime", "0:0:0")
    acc_parts = acc.split(":")
    acc_str = ""
    if len(acc_parts) >= 3:
        d, h, m = int(acc_parts[0] or 0), int(acc_parts[1] or 0), int(acc_parts[2] or 0)
        if d > 0:
            acc_str += f"{d} 天 "
        if h > 0:
            acc_str += f"{h} 時 "
        if m > 0:
            acc_str += f"{m} 分"
        acc_str = acc_str.strip() or "剛入場"

    result.match = LuckyParkingMatch(
        plate=r.get("plateNumber", plate),
        parking_id=parking_id,
        parking_name=parking_name,
        check_in_date=r.get("checkInDate", ""),
        check_in_time=r.get("checkInTime", ""),
        accumulated_time=acc_str,
        price=str(r.get("price", "")),
        picture_link=r.get("pictureLink", ""),
    )
    result.success = True
    return result


# ── 批次查詢 ──────────────────────────────────────────────────

async def batch_query(
    plates: list[str],
    parking_id: str = DEFAULT_PARKING_ID,
    on_result=None,
    on_progress=None,
) -> tuple[list[LuckyParkingResult], dict]:
    """批次查詢多個車牌是否停在指定 Lucky Parking 停車場。

    完全序列化：一筆查完、等 8 秒、再查下一筆。
    模擬真人節奏，絕不觸發限流。
    """
    results: list[LuckyParkingResult] = []
    total = len(plates)
    done = 0
    error_count = 0
    found_count = 0
    total_bytes = 0
    start_time = time.time()

    pool = await _get_pool(parking_id)

    for plate in plates:
        r = await query_plate(plate, parking_id=parking_id, pool=pool)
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

def save_report(results: list[LuckyParkingResult], out_dir: Path | None = None) -> Path | None:
    hits = [r for r in results if r.found and r.match]
    if not hits:
        return None

    target_dir = out_dir or (Path(__file__).parent / "logs")
    target_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    csv_path = target_dir / f"luckyparking_{ts}.csv"

    with csv_path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["車牌", "停車場", "進場日期", "進場時間", "累計時間", "金額"])
        for r in hits:
            m = r.match
            writer.writerow([
                m.plate, m.parking_name, m.check_in_date,
                m.check_in_time, m.accumulated_time, m.price,
            ])

    return csv_path


def format_result(r: LuckyParkingResult) -> str:
    if not r.found or not r.match:
        if r.error:
            return f"{r.plate}: 查詢失敗 ({r.error})"
        return f"{r.plate}: 未在停車場"
    m = r.match
    return (
        f"{r.plate}: 在 {m.parking_name}\n"
        f"  🅿️ 進場 {m.check_in_date} {m.check_in_time} | "
        f"累計 {m.accumulated_time} | ${m.price}"
    )


if __name__ == "__main__":
    import sys

    plate = sys.argv[1] if len(sys.argv) > 1 else "ABC-1234"
    pid = sys.argv[2] if len(sys.argv) > 2 else DEFAULT_PARKING_ID
    print(f"查詢 {plate} 在 {PARKING_LOTS.get(pid, pid)}...")

    async def main():
        r = await query_plate(plate, parking_id=pid)
        print(format_result(r))
        await close_pool()

    asyncio.run(main())
