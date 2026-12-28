"""
批次查詢處理器 — 多 IP 並行版

策略：「每個 IP 慢慢查，靠數量堆速度」
  - 每個 Worker = 1 個 Chrome + 1 個獨立 Proxy session（= 1 個獨立 IP）
  - 每個 Worker 每 2-3 秒才查 1 筆 → 單一 IP 流量極低，不觸發限流
  - N 個 Worker 並行 → 總速度 = N × 0.3~0.5 筆/秒
  - 被限流的 Worker 自動換新 IP 重啟

速度數學（目標 2000 筆 / 30 分鐘 = 1.11 筆/秒）：
  - 每 Worker ≈ 0.4 筆/秒（每 2.5 秒 1 筆）
  - 需要 3 個 Worker → 1.2 筆/秒 → 約 25 分鐘完成 → 加啟動 < 30 分鐘
  - 開 5 個 Worker → 2.0 筆/秒 → 約 17 分鐘完成（有冗餘）
"""

from __future__ import annotations

import asyncio
import collections
import json as _json_mod
import shutil
import sys
import os
import html as html_mod
import time
import random
import logging
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

from bs4 import BeautifulSoup
from user_profiles import generate_profile
from proxy_manager import with_session

PYPASSER_SRC = str(Path(__file__).resolve().parent.parent / "PyPasser-master" / "src")
if PYPASSER_SRC not in sys.path:
    sys.path.insert(0, PYPASSER_SRC)

logger = logging.getLogger(__name__)

def find_browser_exe() -> str:
    """自動尋找 Chrome 或 Chromium Edge 路徑（完整相容 Windows 7 32/64 位元與使用者目錄安裝）。"""
    if os.name != "nt":
        return shutil.which("google-chrome") or shutil.which("chromium") or "/usr/bin/google-chrome"
    candidates = [
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
        os.path.expandvars(r"%LOCALAPPDATA%\Google\Chrome\Application\chrome.exe"),
        shutil.which("chrome") or "",
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
    ]
    for c in candidates:
        if c and os.path.exists(c):
            return c
    return candidates[0]


def detect_hardware_spec() -> dict:
    """偵測記憶體容量、CPU 執行緒與是否為 Windows 7／老電腦，自動給出最順暢的並行建議值。"""
    ram_gb = 8.0
    is_win7 = False
    cpu_threads = os.cpu_count() or 4
    if os.name == "nt":
        try:
            ver = sys.getwindowsversion()
            is_win7 = (ver.major < 6) or (ver.major == 6 and ver.minor <= 1)
        except Exception:
            pass
        try:
            import ctypes

            class MEMORYSTATUSEX(ctypes.Structure):
                _fields_ = [
                    ("dwLength", ctypes.c_ulong),
                    ("dwMemoryLoad", ctypes.c_ulong),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]

            stat = MEMORYSTATUSEX()
            stat.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat)):
                ram_gb = round(stat.ullTotalPhys / (1024 ** 3), 1)
        except Exception:
            pass

    low_spec = is_win7 or ram_gb <= 6.5 or cpu_threads <= 4
    if ram_gb <= 4.5 or (is_win7 and ram_gb <= 6.5):
        rec_users = 4
    elif ram_gb <= 8.5 or is_win7:
        rec_users = 6
    elif ram_gb <= 12.5:
        rec_users = 8
    else:
        rec_users = 10

    return {
        "ram_gb": ram_gb,
        "cpu_threads": cpu_threads,
        "is_win7": is_win7,
        "low_spec": low_spec,
        "recommended_users": rec_users,
    }


def trim_and_measure_process_trees(root_pids: list[int], *, do_trim: bool = True) -> dict[int, float]:
    """純 Win32 API（相容 Win7 ~ Win11，耗時 < 2ms）：
    計算每個 Chrome Worker 進程樹（含所有子進程）的真實實體記憶體 Working Set (MB)，
    並可呼叫 EmptyWorkingSet 將閒置記憶體立即壓縮釋放回作業系統（通常可省下 40%~65% 實體 RAM）。
    """
    if os.name != "nt" or not root_pids:
        return {pid: 0.0 for pid in root_pids}

    try:
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.windll.kernel32
        TH32CS_SNAPPROCESS = 0x00000002
        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        PROCESS_QUERY_INFORMATION = 0x0400
        PROCESS_SET_QUOTA = 0x0100
        PROCESS_VM_READ = 0x0010

        class PROCESSENTRY32(ctypes.Structure):
            _fields_ = [
                ("dwSize", wintypes.DWORD),
                ("cntUsage", wintypes.DWORD),
                ("th32ProcessID", wintypes.DWORD),
                ("th32DefaultHeapID", ctypes.POINTER(ctypes.c_ulong)),
                ("th32ModuleID", wintypes.DWORD),
                ("cntThreads", wintypes.DWORD),
                ("th32ParentProcessID", wintypes.DWORD),
                ("pcPriClassBase", ctypes.c_long),
                ("dwFlags", wintypes.DWORD),
                ("szExeFile", ctypes.c_char * 260),
            ]

        class PROCESS_MEMORY_COUNTERS(ctypes.Structure):
            _fields_ = [
                ("cb", wintypes.DWORD),
                ("PageFaultCount", wintypes.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        snap = kernel32.CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0)
        if snap == wintypes.HANDLE(-1).value:
            return {pid: 0.0 for pid in root_pids}

        children_map: dict[int, list[int]] = {}
        try:
            pe = PROCESSENTRY32()
            pe.dwSize = ctypes.sizeof(PROCESSENTRY32)
            if kernel32.Process32First(snap, ctypes.byref(pe)):
                while True:
                    children_map.setdefault(pe.th32ParentProcessID, []).append(pe.th32ProcessID)
                    if not kernel32.Process32Next(snap, ctypes.byref(pe)):
                        break
        finally:
            kernel32.CloseHandle(snap)

        # 相容 Win7 psapi.dll 與新版 kernel32 K32*
        psapi = ctypes.windll.psapi
        get_mem = getattr(kernel32, "K32GetProcessMemoryInfo", getattr(psapi, "GetProcessMemoryInfo", None))
        empty_ws = getattr(kernel32, "K32EmptyWorkingSet", getattr(psapi, "EmptyWorkingSet", None))

        result: dict[int, float] = {}
        access = PROCESS_QUERY_INFORMATION | PROCESS_VM_READ | (PROCESS_SET_QUOTA if do_trim else 0)
        fallback_access = PROCESS_QUERY_LIMITED_INFORMATION | (PROCESS_SET_QUOTA if do_trim else 0)

        for rpid in root_pids:
            if not rpid:
                continue
            tree_pids = [rpid]
            idx = 0
            while idx < len(tree_pids):
                cur = tree_pids[idx]
                idx += 1
                for ch in children_map.get(cur, ()):
                    if ch not in tree_pids:
                        tree_pids.append(ch)

            total_ws = 0
            for p in tree_pids:
                h = kernel32.OpenProcess(access, False, p) or kernel32.OpenProcess(fallback_access, False, p)
                if not h:
                    continue
                try:
                    if do_trim and empty_ws:
                        empty_ws(h)
                    if get_mem:
                        pmc = PROCESS_MEMORY_COUNTERS()
                        pmc.cb = ctypes.sizeof(PROCESS_MEMORY_COUNTERS)
                        if get_mem(h, ctypes.byref(pmc), pmc.cb):
                            total_ws += pmc.WorkingSetSize
                finally:
                    kernel32.CloseHandle(h)
            result[rpid] = round(total_ws / 1048576.0, 1)
        return result
    except Exception:
        return {pid: 0.0 for pid in root_pids}


CORE_STATE: dict[int, dict] = {}


def _emit_core_evt(
    slot_id: int,
    ip_name: str,
    state: str,
    *,
    queries: int = 0,
    errors: int = 0,
    plate: str = "",
    ram_mb: float = 0.0,
    msg: str = "",
    fault: bool = False,
    checking: bool = False,
) -> None:
    """輸出單行結構化 IP 核心狀態給面板（類似工作管理員多核心即時格 + 故障紀錄 + 車牌查詢中閃爍）。"""
    payload = {
        "id": slot_id,
        "ip": ip_name,
        "st": state,  # booting | online | throttled | dead
        "q": queries,
        "e": errors,
        "pl": plate,
        "ram": round(ram_mb, 1),
        "msg": msg,
        "fault": fault,
        "chk": checking,
        "ts": time.strftime("%H:%M:%S"),
    }
    CORE_STATE[slot_id] = payload
    print("  [CORE_EVT] " + _json_mod.dumps(payload, ensure_ascii=False), flush=True)


BASE_URL = "https://utaggoif.utaggo.com.tw"
SEARCH_URL = f"{BASE_URL}/payment/paybillpage?lprNumber="
CHROME_PATH = find_browser_exe()
TEMP_DIR = os.environ.get("TEMP", os.environ.get("LOCALAPPDATA", "."))

SESSION_STORAGE_JS = """() => {
    sessionStorage.setItem('lsAccountInfo', JSON.stringify({
        Plate: '', MethodMode: 'NotMember', Mobile: '',
        MgmCode: '', StartUrl: location.href, channel: '',
        Mode: 1, RememberMe: 0, MgmToken: '', UrlType: '1'
    }));
}"""

# --- 在瀏覽器內用 fetch() 逐筆查詢，並在 V8 內原生萃取 DOM 省去跨程序 50KB HTML 傳輸與 BeautifulSoup 開銷 ---
_FETCH_ONE_JS = """
async (plate) => {
    const BASE = "__SEARCH_URL__";
    try {
        const resp = await fetch(BASE + encodeURIComponent(plate), {
            method: 'GET',
            credentials: 'include',
            redirect: 'follow',
            headers: {
                'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                'Accept-Language': 'zh-TW,zh;q=0.9,en;q=0.8',
            },
        });
        const url = resp.url || '';
        const cfMitigated = resp.headers.get('cf-mitigated') || '';
        const text = await resp.text();
        const bodyLen = text.length;
        if (
            resp.status < 400 &&
            !cfMitigated &&
            !text.includes('Sorry, you have been blocked') &&
            !text.includes('You are unable to access') &&
            !text.includes('Attention Required') &&
            !text.includes('you have been blocked') &&
            (text.includes('欠費') || text.includes('paybillpage') || text.includes('AllparkArrearsCount')
             || text.includes('CarPicture') || text.includes('確認你的車'))
        ) {
            const records = [];
            const doc = new DOMParser().parseFromString(text, 'text/html');
            // paybillpage: 解析 .PayBackdetailInfo 裡的帳單資料
            const bills = doc.querySelectorAll('.PayBackdetailInfo');
            if (bills.length > 0) {
                for (const b of bills) {
                    const orderId = b.querySelector('[name="optionItem"]')?.value || '';
                    const getTextById = (prefix) => {
                        const el = doc.getElementById(prefix + orderId);
                        return el ? el.textContent.trim() : '';
                    };
                    records.push({
                        plate: plate,
                        channel_name: getTextById('channlName_'),
                        channel_id: getTextById('channelId_'),
                        arrive_time: getTextById('arriveTime_'),
                        order_id: orderId,
                        is_ev: false,
                        is_discount: false,
                        amount: getTextById('parkamt_'),
                    });
                }
            }
            // 舊格式 searchcarpicture 相容
            const carDivs = doc.querySelectorAll('div.CarPicture');
            for (const d of carDivs) {
                records.push({
                    plate: d.getAttribute('data-plate') || '',
                    channel_name: d.getAttribute('data-channelname') || '',
                    channel_id: d.getAttribute('data-channel') || '',
                    arrive_time: d.getAttribute('data-arrivetime') || '',
                    order_id: d.getAttribute('data-orderid') || '',
                    is_ev: d.getAttribute('data-isev') === 'True',
                    is_discount: d.getAttribute('data-isdiscount') === 'True',
                });
            }
            // 欠費筆數
            const countEl = doc.getElementById('AllparkArrearsCount');
            const arrearsCount = countEl ? parseInt(countEl.textContent) || 0 : 0;
            const amtEl = doc.getElementById('AllparkArrearsAmt');
            const arrearsAmt = amtEl ? parseInt(amtEl.textContent) || 0 : 0;
            return {
                plate, status: resp.status, url, body: '', bodyLen,
                records, pageOk: true, cfMitigated: '',
                arrearsCount, arrearsAmt, error: '',
            };
        }
        return {
            plate, status: resp.status, url, body: text, bodyLen,
            records: null, pageOk: false, cfMitigated, error: '',
        };
    } catch (e) {
        return {
            plate, status: 0, url: '', body: '', bodyLen: 0,
            records: null, pageOk: false, cfMitigated: '', error: e.message || String(e),
        };
    }
}
""".replace("__SEARCH_URL__", SEARCH_URL)


class IPBlockedError(RuntimeError):
    """IP 被 Cloudflare 硬封鎖，必須換 IP。"""
    pass


class FirewallBlockedError(RuntimeError):
    """企業防火牆（如 FortiGate）封鎖了 Proxy 連線。"""
    pass


async def _check_firewall_blocking(proxy_url: str, test_host: str = "utaggoif.utaggo.com.tw") -> dict:
    """輕量 Proxy 連線預檢：不開 Chrome，直接用 TCP 測試 CONNECT 隧道是否被防火牆攔截。
    回傳 {"http_ok": bool, "socks5_ok": bool, "firewall": str|None}。"""
    from urllib.parse import urlparse
    import base64 as _b64
    import struct

    parsed = urlparse(proxy_url)
    host = parsed.hostname
    port = parsed.port or 80
    username = parsed.username or ""
    password = parsed.password or ""

    result = {"http_ok": False, "socks5_ok": False, "firewall": None}

    # --- 測試 HTTP CONNECT ---
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=10)
        try:
            auth_header = ""
            if username:
                cred = f"{username}:{password}"
                encoded = _b64.b64encode(cred.encode()).decode()
                auth_header = f"Proxy-Authorization: Basic {encoded}\r\n"
            req = f"CONNECT {test_host}:443 HTTP/1.1\r\nHost: {test_host}:443\r\n{auth_header}\r\n"
            writer.write(req.encode("latin-1"))
            await writer.drain()
            resp_data = await asyncio.wait_for(reader.read(8192), timeout=10)
            resp_text = resp_data.decode("latin-1", errors="replace")

            firewall_markers = ["FortiGate", "Application Control", "Fortinet",
                                "Application Blocked", "Internet usage policy"]
            for marker in firewall_markers:
                if marker in resp_text:
                    result["firewall"] = marker
                    break
            if "200" in resp_text.split("\r\n", 1)[0]:
                result["http_ok"] = True
        finally:
            try:
                writer.close()
            except Exception:
                pass
    except Exception:
        pass

    # --- 測試 SOCKS5（同一個 host:port，Webshare 兩種協議共用） ---
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=10)
        try:
            # SOCKS5 握手：宣告支援帳密認證 (method 0x02)
            writer.write(b"\x05\x01\x02")
            await writer.drain()
            resp = await asyncio.wait_for(reader.readexactly(2), timeout=10)
            if resp[0] == 0x05 and resp[1] == 0x02:
                # 帳密認證
                u_bytes = username.encode("utf-8")
                p_bytes = password.encode("utf-8")
                auth_req = bytes([0x01, len(u_bytes)]) + u_bytes + bytes([len(p_bytes)]) + p_bytes
                writer.write(auth_req)
                await writer.drain()
                auth_resp = await asyncio.wait_for(reader.readexactly(2), timeout=10)
                if auth_resp[1] == 0x00:
                    # 認證成功，送 CONNECT 請求
                    domain = test_host.encode("utf-8")
                    connect_req = (b"\x05\x01\x00\x03" + bytes([len(domain)]) + domain
                                   + struct.pack("!H", 443))
                    writer.write(connect_req)
                    await writer.drain()
                    connect_resp = await asyncio.wait_for(reader.readexactly(10), timeout=10)
                    if connect_resp[1] == 0x00:
                        result["socks5_ok"] = True
        finally:
            try:
                writer.close()
            except Exception:
                pass
    except Exception:
        pass

    return result


@dataclass
class MatchResult:
    query_plate: str
    matched_plates: list[dict] = field(default_factory=list)
    exact_records: list[dict] = field(default_factory=list)
    has_exact: bool = False
    error: str = ""
    blocked: bool = False
    index: int = -1


_CHALLENGE_MARKERS = ("Just a moment", "cf-challenge", "請稍候")
_HARD_BLOCK_MARKERS = ("Sorry, you have been blocked", "You are unable to access",
                       "Attention Required", "you have been blocked")
_SEARCH_PAGE_MARKERS = ("CarPicture", "&#x78BA;&#x8A8D;&#x4F60;&#x7684;&#x8ECA;", "確認你的車",
                        "AllparkArrearsCount", "欠費明細", "paybillpage")
_PAGE_LOADED_MARKERS = ("CarPicture", "GOiF", "繳費", "確認你的車",
                        "AllparkArrearsCount", "欠費明細", "paybillpage")


def _looks_challenged(html_text: str) -> bool:
    if any(m in html_text for m in _PAGE_LOADED_MARKERS):
        return False
    return any(m in html_text for m in _CHALLENGE_MARKERS)


def _is_hard_blocked(html_text: str) -> bool:
    return any(m in html_text for m in _HARD_BLOCK_MARKERS)


def _is_blocked(status: int, cf_mitigated: str, body: str) -> bool:
    if cf_mitigated:
        return True
    if _is_hard_blocked(body):
        return True
    if status in (403, 429, 503) and _looks_challenged(body):
        return True
    return _looks_challenged(body)


_UNKNOWN_DUMP_DIR = Path(__file__).parent / "logs" / "unknown_pages"
_unknown_dumped = 0


def _dump_unknown_page(plate: str, status: int, url: str, body: str):
    global _unknown_dumped
    if _unknown_dumped >= 20:
        return
    _unknown_dumped += 1
    try:
        _UNKNOWN_DUMP_DIR.mkdir(parents=True, exist_ok=True)
        name = f"{time.strftime('%Y%m%d_%H%M%S')}_{plate}_HTTP{status}.html"
        (_UNKNOWN_DUMP_DIR / name).write_text(f"<!-- {url} -->\n{body}", encoding="utf-8")
    except Exception:
        pass


class RateLimiter:
    """每個 Worker 各自的智慧調速器：平時快速穩定，遇軟限流自動退避，連續成功後平滑恢復。"""

    def __init__(self, interval_min: float = 2.0, interval_max: float = 3.5):
        self._base_min = interval_min
        self._base_max = interval_max
        self.interval_min = interval_min
        self.interval_max = interval_max
        self.blocks = 0
        self._consecutive_blocks = 0
        self._clean_streak = 0

    @property
    def rate(self) -> float:
        avg = (self.interval_min + self.interval_max) / 2.0
        return 1.0 / max(avg, 0.1)

    async def wait(self):
        delay = random.uniform(self.interval_min, self.interval_max)
        await asyncio.sleep(delay)

    def on_success(self):
        self._consecutive_blocks = 0
        self._clean_streak += 1
        # 連續 15 筆順暢無阻後，逐步恢復至基準速度
        if self._clean_streak >= 15 and self.interval_min > self._base_min:
            self.interval_min = max(self._base_min, self.interval_min * 0.9)
            self.interval_max = max(self._base_max, self.interval_max * 0.9)
            self._clean_streak = 0

    def on_block(self) -> float:
        self.blocks += 1
        self._consecutive_blocks += 1
        self._clean_streak = 0
        # 遇軟限流時自動放慢該 IP 節奏（最高放慢至基準 2 倍），避免連續撞牆
        self.interval_min = min(self._base_min * 2.0, self.interval_min * 1.35)
        self.interval_max = min(self._base_max * 2.0, self.interval_max * 1.35)
        pause = min(15 * 2 ** (self._consecutive_blocks - 1), 120)
        return pause


def kill_own_chrome(marker: str = "utaggo_") -> None:
    """清理本系統啟動的背景 Chrome（同時相容 Windows 7 的 WMIC 與 Windows 10/11 的 PowerShell）。"""
    if os.name != "nt":
        return
    # 1. 優先嘗試 WMIC（Windows 7 ~ Windows 10 內建，速度極快 < 0.1s，不卡老電腦）
    try:
        res = subprocess.run(
            ["wmic", "process", "where", f"name='chrome.exe' and commandline like '%{marker}%'", "call", "terminate"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        if res.returncode == 0:
            return
    except Exception:
        pass

    # 2. Windows 11 24H2+ 無 WMIC 時退回 PowerShell（相容 PS 2.0 Get-WmiObject 與新版 Get-CimInstance）
    ps = (
        "if (Get-Command Get-CimInstance -ErrorAction SilentlyContinue) { "
        "  $procs = Get-CimInstance Win32_Process -Filter \"Name='chrome.exe'\" "
        "} else { "
        "  $procs = Get-WmiObject Win32_Process -Filter \"Name='chrome.exe'\" "
        "}; "
        f"$procs | Where-Object {{ $_.CommandLine -like '*{marker}*' }} | "
        "ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }"
    )
    try:
        subprocess.run(
            ["powershell", "-NoProfile", "-Command", ps],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=25,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
    except Exception as e:
        logger.warning("清理殘留 Chrome 失敗: %s", e)


def _clean_chrome_profiles(marker: str = "utaggo_user_") -> None:
    import shutil
    import glob
    pattern = os.path.join(TEMP_DIR, f"{marker}*")
    for d in glob.glob(pattern):
        try:
            if os.path.isdir(d):
                shutil.rmtree(d, ignore_errors=True)
        except Exception:
            pass


def _clean_single_profile(worker_id: int | str) -> None:
    """精確刪除單一 Worker 的設定檔資料夾（不使用萬用字元 *，避免刪除 user_1 時誤刪 user_10~19）。"""
    import shutil
    target = os.path.join(TEMP_DIR, f"utaggo_user_{worker_id}")
    try:
        if os.path.isdir(target):
            shutil.rmtree(target, ignore_errors=True)
    except Exception:
        pass


def _parse_search_html(html_text: str, query_plate: str) -> MatchResult:
    result = MatchResult(query_plate=query_plate)
    soup = BeautifulSoup(html_text, "html.parser")

    # paybillpage 格式：解析 .PayBackdetailInfo 帳單
    bills = soup.select(".PayBackdetailInfo")
    if bills:
        for bill in bills:
            radio = bill.select_one("[name='optionItem']")
            order_id = radio.get("value", "") if radio else ""
            channel_el = soup.find(id=f"channlName_{order_id}")
            channel_id_el = soup.find(id=f"channelId_{order_id}")
            arrive_el = soup.find(id=f"arriveTime_{order_id}")
            amt_el = soup.find(id=f"parkamt_{order_id}")
            rec = {
                "plate": query_plate,
                "channel_name": html_mod.unescape(channel_el.get_text(strip=True)) if channel_el else "",
                "channel_id": channel_id_el.get_text(strip=True) if channel_id_el else "",
                "arrive_time": arrive_el.get_text(strip=True) if arrive_el else "",
                "order_id": order_id,
                "is_ev": False,
                "is_discount": False,
                "amount": amt_el.get_text(strip=True) if amt_el else "",
            }
            result.matched_plates.append(rec)
            result.has_exact = True
            result.exact_records.append(rec)
        return result

    # paybillpage 無欠費（0 筆）
    arrears_el = soup.find(id="AllparkArrearsCount")
    if arrears_el is not None:
        return result

    # 舊格式 searchcarpicture
    car_divs = soup.select("div.CarPicture")
    if not car_divs:
        return result
    qn = query_plate.replace("-", "").upper()
    for div in car_divs:
        plate = div.get("data-plate", "")
        rec = {
            "plate": plate,
            "channel_name": html_mod.unescape(div.get("data-channelname", "")),
            "channel_id": div.get("data-channel", ""),
            "arrive_time": div.get("data-arrivetime", ""),
            "order_id": div.get("data-orderid", ""),
            "is_ev": div.get("data-isev", "False") == "True",
            "is_discount": div.get("data-isdiscount", "False") == "True",
        }
        result.matched_plates.append(rec)
        if plate.replace("-", "").upper() == qn:
            result.has_exact = True
            result.exact_records.append(rec)
    return result


def _parse_paypage_url(url: str, query_plate: str) -> MatchResult:
    import urllib.parse
    import json as json_mod

    result = MatchResult(query_plate=query_plate)
    try:
        parsed = urllib.parse.urlparse(url)
        params = urllib.parse.parse_qs(parsed.query)
        raw = params.get("searchCarPlatInfo", [None])[0]
        if not raw:
            return result
        info = json_mod.loads(raw)
        rec = {
            "plate": info.get("Plate", query_plate),
            "channel_name": info.get("ChannelName", ""),
            "channel_id": info.get("Channel", ""),
            "arrive_time": "",
            "order_id": info.get("OrderId", ""),
            "is_ev": info.get("IsEv", False),
            "is_discount": info.get("IsDiscount", False),
        }
        result.matched_plates.append(rec)
        result.exact_records.append(rec)
        result.has_exact = True
    except Exception as e:
        logger.debug("paypage URL parse failed: %s", e)
    return result


def _minimize_pid(pid: int) -> None:
    """把指定 Chrome 進程的視窗從工作列與 Alt+Tab 徹底隱藏，同時保留真實桌面視窗供 Cloudflare 運作。"""
    try:
        import ctypes
        import ctypes.wintypes
        user32 = ctypes.windll.user32
        EnumWindows = user32.EnumWindows
        GetWindowThreadProcessId = user32.GetWindowThreadProcessId
        ShowWindow = user32.ShowWindow
        SetWindowPos = user32.SetWindowPos

        GWL_EXSTYLE = -20
        WS_EX_TOOLWINDOW = 0x00000080
        WS_EX_APPWINDOW = 0x00040000
        WS_EX_NOACTIVATE = 0x08000000
        SW_HIDE = 0
        SW_SHOWNOACTIVATE = 4
        SWP_NOSIZE = 0x0001
        SWP_NOZORDER = 0x0004
        SWP_NOACTIVATE = 0x0010
        SWP_FRAMECHANGED = 0x0020

        # 64-bit Windows 優先使用 GetWindowLongPtrW / SetWindowLongPtrW
        GetWindowLong = getattr(user32, "GetWindowLongPtrW", user32.GetWindowLongW)
        SetWindowLong = getattr(user32, "SetWindowLongPtrW", user32.SetWindowLongW)
        GetWindowLong.argtypes = [ctypes.wintypes.HWND, ctypes.c_int]
        GetWindowLong.restype = ctypes.c_longlong if ctypes.sizeof(ctypes.c_void_p) == 8 else ctypes.c_long
        SetWindowLong.argtypes = [ctypes.wintypes.HWND, ctypes.c_int, GetWindowLong.restype]
        SetWindowLong.restype = GetWindowLong.restype

        @ctypes.WINFUNCTYPE(ctypes.wintypes.BOOL, ctypes.wintypes.HWND, ctypes.wintypes.LPARAM)
        def callback(hwnd, _):
            proc_id = ctypes.wintypes.DWORD()
            GetWindowThreadProcessId(hwnd, ctypes.byref(proc_id))
            if proc_id.value == pid:
                ex = GetWindowLong(hwnd, GWL_EXSTYLE)
                new_ex = (ex | WS_EX_TOOLWINDOW | WS_EX_NOACTIVATE) & (~WS_EX_APPWINDOW)
                # 必須先 HIDE 再改樣式再 SHOWNOACTIVATE，Windows 工作列圖示才會立刻消失
                ShowWindow(hwnd, SW_HIDE)
                SetWindowLong(hwnd, GWL_EXSTYLE, new_ex)
                SetWindowPos(hwnd, 0, -32000, -32000, 0, 0,
                             SWP_NOSIZE | SWP_NOZORDER | SWP_NOACTIVATE | SWP_FRAMECHANGED)
                ShowWindow(hwnd, SW_SHOWNOACTIVATE)
            return True
        EnumWindows(callback, 0)
    except Exception:
        pass


def _launch_chrome(port: int, profile: dict, *, headless: bool = False,
                   proxy_url: str | None = None) -> subprocess.Popen:
    profile_dir = os.path.join(TEMP_DIR, f"utaggo_user_{profile['id']}")
    vp = profile["viewport"]
    args = [
        CHROME_PATH,
        f"--remote-debugging-port={port}",
        f"--user-data-dir={profile_dir}",
        f"--window-size={vp['width']},{vp['height']}",
        "--no-first-run",
        "--no-default-browser-check",
        "--disable-default-apps",
        "--disable-extensions",
        "--disable-popup-blocking",
        "--disable-translate",
        "--metrics-recording-only",
        # 關閉 Chrome 背景更新與安全瀏覽下載，避免透過付費 Proxy 偷吃數百 MB 流量
        "--disable-background-networking",
        "--disable-component-update",
        "--disable-sync",
        "--disable-domain-reliability",
        "--disable-client-side-phishing-detection",
        "--dns-prefetch-disable",
        # 強制用 Google DNS-over-HTTPS，繞過 VPN/企業 DNS 殘留問題
        "--dns-over-https-templates=https://dns.google/dns-query",
        "--no-service-autorun",
        "--no-pings",
        # 原生 C++ 層級關閉圖片載入（省流量且 0 CDP 攔截延遲，不阻擋網站本身 JS/CSS 避免 Page.goto 卡死）
        "--blink-settings=imagesEnabled=false",
        # 極致省記憶體優化（合併 GPU 執行緒 + 關閉多餘子渲染程序 + 限制 V8 堆積 64MB，單顆 Chrome 省下一半以上 RAM）
        "--in-process-gpu",
        "--disable-site-isolation-trials",
        "--renderer-process-limit=1",
        "--js-flags=--max-old-space-size=64",
        "--disk-cache-size=8388608",
        "--media-cache-size=524288",
        "--disable-features=IsolateOrigins,site-per-process,BackForwardCache,Translate,MediaRouter,OptimizationHints,InterestFeedContentSuggestions,PaintHolding,AutofillServerCommunication",
        "--disable-breakpad",
        "--disable-crash-reporter",
        "--mute-audio",
        "--disable-notifications",
        "--disable-speech-api",
        "--disable-print-preview",
    ]
    if proxy_url:
        from urllib.parse import urlparse
        p = urlparse(proxy_url)
        args.append(f"--proxy-server={p.scheme}://{p.hostname}:{p.port}")
    startupinfo = None
    if headless:
        args.append("--window-position=-32000,-32000")
        if os.name == "nt":
            startupinfo = subprocess.STARTUPINFO()
            startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
            startupinfo.wShowWindow = 7  # SW_SHOWMINNOACTIVE：啟動瞬間即不搶焦點、不彈出桌面視窗
    else:
        args.append("--window-position=100,100")
    args.append("about:blank")
    return subprocess.Popen(
        args,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        startupinfo=startupinfo,
    )


def _parse_preextracted_records(records: list[dict], query_plate: str) -> MatchResult:
    result = MatchResult(query_plate=query_plate)
    if not records:
        return result
    qn = query_plate.replace("-", "").upper()
    for r in records:
        plate = r.get("plate", "")
        rec = {
            "plate": plate,
            "channel_name": html_mod.unescape(r.get("channel_name", "")),
            "channel_id": r.get("channel_id", ""),
            "arrive_time": r.get("arrive_time", ""),
            "order_id": r.get("order_id", ""),
            "is_ev": bool(r.get("is_ev", False)),
            "is_discount": bool(r.get("is_discount", False)),
        }
        result.matched_plates.append(rec)
        if plate.replace("-", "").upper() == qn:
            result.has_exact = True
            result.exact_records.append(rec)
    return result


def _parse_fetch_result(raw: dict, query_plate: str) -> MatchResult:
    status = raw.get("status", 0)
    url = raw.get("url", "")
    body = raw.get("body", "")
    cf_mitigated = raw.get("cfMitigated", "")
    error = raw.get("error", "")

    if error:
        return MatchResult(query_plate=query_plate, error=error[:80])
    if "paypage" in url and "searchCarPlatInfo" in url:
        return _parse_paypage_url(url, query_plate)
    if raw.get("pageOk") and raw.get("records") is not None:
        return _parse_preextracted_records(raw["records"], query_plate)
    if _is_hard_blocked(body):
        return MatchResult(query_plate=query_plate, blocked=True,
                           error=f"IP_HARD_BLOCK (HTTP {status})")
    if _is_blocked(status, cf_mitigated, body):
        return MatchResult(query_plate=query_plate, blocked=True,
                           error=f"Cloudflare 限流 (HTTP {status})")
    # FortiGate 防火牆 Application Control 攔截偵測
    if status in (403, 503) and ("FortiGate" in body or "Application Control" in body or "Fortinet" in body):
        return MatchResult(query_plate=query_plate, blocked=True,
                           error=f"FIREWALL_BLOCKED (HTTP {status})")
    if status >= 400:
        _dump_unknown_page(query_plate, status, url, body)
        return MatchResult(query_plate=query_plate, error=f"HTTP {status}")
    if any(m in body for m in _SEARCH_PAGE_MARKERS):
        return _parse_search_html(body, query_plate)
    _dump_unknown_page(query_plate, status, url, body)
    return MatchResult(query_plate=query_plate, error="無法辨識的頁面內容")


class FetchWorker:
    """
    一個獨立 IP 的查詢 Worker。

    1 Chrome + 1 Proxy session = 1 個獨立 IP
    通過 Cloudflare 後，用 fetch() 逐筆查詢（模擬真人，一筆查完再查下一筆）
    被限流 → page.goto() 重新通過驗證 → 繼續 fetch()
    被硬封鎖 → 換新 IP 重啟
    """

    def __init__(self, worker_id: int, port: int, *, headless: bool = False,
                 proxy_url: str | None = None, proxy_name: str = "direct",
                 force_socks5: bool = False):
        self.worker_id = worker_id
        self.port = port
        self.headless = headless
        self.proxy_url = proxy_url
        self.proxy_name = proxy_name
        self.force_socks5 = force_socks5
        self.profile = generate_profile(worker_id)
        self._process: subprocess.Popen | None = None
        self._browser = None
        self._context = None
        self._page = None
        self.query_count = 0
        self.error_count = 0
        self._cf_pass_count = 0
        self.pages: list = []

    @property
    def is_alive(self) -> bool:
        try:
            return (self._page is not None and self._browser is not None
                    and self._browser.is_connected())
        except Exception:
            return False

    async def start(self, playwright, timeout: float = 120):
        if self.proxy_url:
            await self._start_with_proxy(playwright)
        else:
            await self._start_with_cdp(playwright)
        await self._init_cloudflare(timeout)
        self.pages = [self._page]

    async def _connect_and_hide(self, playwright):
        """輪詢連接 Chrome CDP，並在視窗建立的第一時間持續隱藏工作列圖示，杜絕多開時彈出視窗。"""
        for _ in range(35):
            await asyncio.sleep(0.45)
            if self.headless and self._process and os.name == "nt":
                _minimize_pid(self._process.pid)
            try:
                self._browser = await playwright.chromium.connect_over_cdp(
                    f"http://127.0.0.1:{self.port}"
                )
                break
            except Exception:
                continue
        else:
            raise RuntimeError(f"Worker {self.worker_id}: 無法連接 Chrome")

        if self.headless and self._process and os.name == "nt":
            _minimize_pid(self._process.pid)

        if self.proxy_url:
            # 不用 ignore_https_errors（會改 TLS 指紋，Cloudflare 會擋）
            # Cloudflare 通過後再用 CDP 開 SSL 忽略
            self._context = await self._browser.new_context()
            self._page = await self._context.new_page()
        else:
            self._context = self._browser.contexts[0]
            self._page = (self._context.pages[0] if self._context.pages
                          else await self._context.new_page())

        if self.headless and self._process and os.name == "nt":
            _minimize_pid(self._process.pid)

    async def _start_with_cdp(self, playwright):
        self._process = _launch_chrome(self.port, self.profile, headless=self.headless)
        await self._connect_and_hide(playwright)

    async def _start_with_proxy(self, playwright):
        from proxy_relay import ProxyRelay
        self._relay = ProxyRelay(self.proxy_url, force_socks5=self.force_socks5)
        self._relay.start()
        self._process = _launch_chrome(
            self.port, self.profile, headless=self.headless,
            proxy_url=self._relay.local_url,
        )
        await self._connect_and_hide(playwright)
        logger.info(f"Worker {self.worker_id}: proxy {self.proxy_name} 啟動")

    async def _init_cloudflare(self, timeout: float = 120):
        # Step 1: 先在首頁通過 Cloudflare challenge（拿到 cf_clearance cookie）
        await self._page.goto(BASE_URL, wait_until="domcontentloaded", timeout=60000)
        await asyncio.sleep(random.uniform(2, 4))

        try:
            content = await self._page.content()
            if _is_hard_blocked(content):
                raise IPBlockedError(f"Worker {self.worker_id}: IP 被硬封鎖")
        except IPBlockedError:
            raise
        except Exception:
            pass

        # 在首頁等 Cloudflare challenge 通過（需要 cf_clearance cookie 才能訪問搜尋頁）
        logger.info(f"Worker {self.worker_id}: 等待 Cloudflare（首頁）...")
        homepage_cleared = False
        for i in range(int(timeout)):
            await asyncio.sleep(1)
            try:
                content = await self._page.content()
            except Exception:
                continue
            if _is_hard_blocked(content):
                raise IPBlockedError(f"Worker {self.worker_id}: IP 被硬封鎖")
            if not _looks_challenged(content):
                homepage_cleared = True
                break
            if i % 3 == 2:
                try:
                    await self._click_turnstile()
                except Exception:
                    pass

        if not homepage_cleared:
            raise RuntimeError(f"Worker {self.worker_id}: Cloudflare 首頁驗證逾時")

        logger.info(f"Worker {self.worker_id}: 首頁 Cloudflare 通過，前往搜尋頁...")

        # Step 2: 有了 cf_clearance cookie，現在去搜尋頁
        try:
            await self._page.evaluate(SESSION_STORAGE_JS)
        except Exception:
            pass
        await self._page.goto(SEARCH_URL + "INIT-0000",
                              wait_until="domcontentloaded", timeout=60000)

        # 搜尋頁可能還有二次 challenge
        cleared = False
        for i in range(60):
            await asyncio.sleep(1)
            try:
                content = await self._page.content()
            except Exception:
                continue
            if _is_hard_blocked(content):
                raise IPBlockedError(f"Worker {self.worker_id}: IP 被硬封鎖")
            if not _looks_challenged(content):
                cleared = True
                break
            if i % 3 == 2:
                try:
                    await self._click_turnstile()
                except Exception:
                    pass

        if not cleared:
            raise RuntimeError(f"Worker {self.worker_id}: Cloudflare 驗證逾時")

        # Cloudflare 通過後，用 CDP 開 SSL 忽略（代理 CONNECT 隧道的證書問題）
        if self.proxy_url:
            try:
                cdp = self._context.pages[0]
                client = await cdp.context.new_cdp_session(cdp)
                await client.send("Security.setIgnoreCertificateErrors", {"ignore": True})
            except Exception:
                pass

        # 省流量：攔截不需要的資源（analytics、支付SDK、字型、圖片）
        try:
            await self._page.route("**/*", self._route_handler)
        except Exception:
            pass

        tag = f" via {self.proxy_name}" if self.proxy_url else ""
        logger.info(f"Worker {self.worker_id}: Cloudflare 通過{tag}")

    async def refresh_cloudflare(self, timeout: float = 60) -> str:
        """重新通過 Cloudflare。回傳 "ok" / "hard_blocked" / "timeout"。"""
        logger.info(f"Worker {self.worker_id}: 重新通過 Cloudflare...")
        try:
            await self._page.goto(SEARCH_URL + "REFRESH-0000",
                                  wait_until="domcontentloaded", timeout=30000)
        except Exception:
            pass

        for i in range(int(timeout)):
            await asyncio.sleep(1)
            try:
                content = await self._page.content()
            except Exception:
                continue
            if _is_hard_blocked(content):
                return "hard_blocked"
            if not _looks_challenged(content):
                self._cf_pass_count += 1
                logger.info(f"Worker {self.worker_id}: Cloudflare 重新通過"
                            f"（第 {self._cf_pass_count} 次刷新）")
                return "ok"
            if i % 3 == 2:
                try:
                    await self._click_turnstile()
                except Exception:
                    pass
        return "timeout"

    async def wait_challenge(self, page=None, timeout: float = 45) -> bool:
        page = page or self._page
        for i in range(int(timeout)):
            await asyncio.sleep(1)
            try:
                content = await page.content()
            except Exception:
                continue
            if not _looks_challenged(content) and "utaggo" in page.url:
                return True
            if i % 4 == 3:
                try:
                    await self._click_turnstile(page)
                except Exception:
                    pass
        return False

    _BLOCKED_DOMAINS = (
        "googletagmanager.com", "google-analytics.com", "googleadservices.com",
        "doubleclick.net", "az416426.vo.msecnd.net", "pay.google.com",
        "js.tappaysdk.com", "fonts.googleapis.com", "fonts.gstatic.com",
        "www.google.com/recaptcha", "www.gstatic.com/recaptcha",
        "facebook.net", "connect.facebook.net",
    )

    async def _route_handler(self, route):
        url = route.request.url
        rtype = route.request.resource_type
        if rtype in ("image", "media", "font", "stylesheet"):
            await route.abort()
            return
        if any(d in url for d in self._BLOCKED_DOMAINS):
            await route.abort()
            return
        await route.continue_()

    async def _click_turnstile(self, page=None):
        page = page or self._page
        for frame in page.frames:
            if "challenges.cloudflare.com" in frame.url:
                for selector in [
                    "input[type='checkbox']",
                    "#challenge-stage input",
                    ".ctp-checkbox-label",
                    "label.ctp-checkbox-label",
                    "body",
                ]:
                    try:
                        el = frame.locator(selector).first
                        if await el.is_visible(timeout=500):
                            await el.click(timeout=2000)
                            await asyncio.sleep(3)
                            return
                    except Exception:
                        continue
                try:
                    box = await frame.locator("body").bounding_box()
                    if box:
                        await page.mouse.click(
                            box["x"] + box["width"] / 2,
                            box["y"] + box["height"] / 2,
                        )
                        await asyncio.sleep(3)
                        return
                except Exception:
                    pass

    async def fetch_one(self, plate: str, timeout: float = 28) -> dict:
        """在瀏覽器頁面內用 fetch() 查詢單筆車牌。"""
        try:
            result = await asyncio.wait_for(
                self._page.evaluate(_FETCH_ONE_JS, plate),
                timeout=timeout,
            )
            return result
        except asyncio.TimeoutError:
            return {"plate": plate, "status": 0, "url": "", "body": "",
                    "cfMitigated": "", "error": "fetch 逾時"}
        except Exception as e:
            return {"plate": plate, "status": 0, "url": "", "body": "",
                    "cfMitigated": "", "error": str(e)[:80]}

    async def query_plate(self, plate: str, page=None,
                          timeout: float = 20) -> MatchResult:
        """相容舊介面：用 page.goto() 查詢。"""
        page = page or self._page
        try:
            resp = await page.goto(SEARCH_URL + plate, wait_until="commit",
                                   timeout=int(timeout * 1000))
            if resp is None:
                raise RuntimeError("沒有收到回應")
            if "paypage" in resp.url and "searchCarPlatInfo" in resp.url:
                self.query_count += 1
                return _parse_paypage_url(resp.url, plate)
            try:
                body = await resp.text()
            except Exception:
                await page.wait_for_load_state("domcontentloaded",
                                               timeout=int(timeout * 1000))
                body = await page.content()
            headers = resp.headers
            if _is_blocked(resp.status, headers.get("cf-mitigated", ""), body):
                return MatchResult(query_plate=plate, blocked=True,
                                   error=f"Cloudflare 限流 (HTTP {resp.status})")
            if resp.status >= 400:
                raise RuntimeError(f"HTTP {resp.status}")
            if not any(m in body for m in _SEARCH_PAGE_MARKERS):
                _dump_unknown_page(plate, resp.status, resp.url, body)
                raise RuntimeError("無法辨識的頁面內容")
            self.query_count += 1
            return _parse_search_html(body, plate)
        except Exception as e:
            self.error_count += 1
            return MatchResult(query_plate=plate, error=str(e)[:80])

    async def close(self):
        try:
            if self._browser:
                await self._browser.close()
        except Exception:
            pass
        try:
            if self._process:
                self._process.kill()
                self._process.wait(timeout=5)
        except Exception:
            pass
        try:
            if hasattr(self, "_relay") and self._relay:
                self._relay.stop()
                self._relay = None
        except Exception:
            pass


# 相容性
UserWorker = FetchWorker


class BatchProcessor:
    """
    多 IP 並行批次處理器。

    每個 Worker 有自己的 Chrome + 獨立 Proxy IP + 獨立調速器。
    清單預先平均分配給各 Worker，各自獨立查詢互不干擾。
    任何 Worker 被封鎖不影響其他 Worker，被封的車牌重新分配給活著的 Worker。
    """

    MAX_BLOCK_RETRIES = 5

    def __init__(self, num_users: int = 5, base_port: int = 9300, *,
                 headless: bool = False, turbo: bool = False, slow: bool = False,
                 tabs: int = 1, target_per_30min: int = 2000,
                 proxies: list[dict] | None = None):
        self.num_users = num_users
        self.base_port = base_port
        self.headless = headless
        self.turbo = turbo
        self.slow = slow
        self.proxies = proxies or [{"name": "direct", "url": None}]

        # 每個 Worker 的查詢節奏（支援依負載自動最佳化，兼顧速度與防限流）
        if turbo:
            # 加速模式：盡量快，被 Cloudflare 擋時才由 RateLimiter 自動退避
            self._interval_min = 1.0
            self._interval_max = 2.0
        else:
            # 平滑配速：把目標筆數平均攤在 ~28 分鐘內跑完（留 2 分鐘給啟動與零星重試），
            # 讓每顆 IP 的瞬時速率壓到最低，最不容易觸發 Cloudflare 限流。
            #   每筆間隔 ≈ (IP 數 × 配速視窗秒) ÷ 目標筆數
            #   例：20 顆 IP × 1680 ÷ 2000 ≈ 16.8 秒/筆 → 總速 1.2 筆/秒 → 約 28 分鐘跑完
            pace_window = 1680
            center = (max(num_users, 1) * pace_window) / max(target_per_30min, 1)
            # slow 模式floor 再保守一點；上限避免 IP 很多時呆等過久
            lo, hi = (2.5, 24.0) if slow else (2.0, 20.0)
            center = min(max(center, lo), hi)
            self._interval_min = round(center * 0.85, 2)
            self._interval_max = round(center * 1.15, 2)

        # 用於全域統計（非調速用途）
        self.limiter = RateLimiter(self._interval_min, self._interval_max)
        self.fatal_error = ""
        self.challenges_cleared = 0
        self._stop = False
        self._workers: list[FetchWorker] = []
        self._playwright = None
        self._proxy_cursor = 0

    def stop(self):
        self._stop = True

    async def start(self, progress_callback=None):
        from patchright.async_api import async_playwright

        def _report(msg):
            if progress_callback:
                progress_callback(msg)
            else:
                logger.info(msg)

        kill_own_chrome("utaggo_user_")
        _clean_chrome_profiles()
        await asyncio.sleep(1.5)

        _report(f"正在一次啟動全部 {self.num_users} 個背景 Worker（同時冷啟動，最快熱機）...")

        # 僅在動態流量計費型代理（如 DataImpulse）啟動前預檢 407 流量耗盡，靜態 IP 直接省去此次外部請求與延遲
        proxy_base = self.proxies[0]
        p_url = proxy_base.get("url") or ""
        if p_url and "dataimpulse" in p_url.lower():
            import httpx
            test_url = with_session(p_url, f"chk_{random.randint(100000, 999999)}")
            if test_url.startswith("https://"):
                test_url = "http://" + test_url[len("https://"):]
            try:
                async with httpx.AsyncClient(proxy=test_url, timeout=10) as hc:
                    await hc.get("http://api.ipify.org?format=json")
            except Exception as e:
                err_str = str(e)
                if "TRAFFIC_EXHAUSTED" in err_str or "407" in err_str:
                    raise RuntimeError(
                        f"Proxy 代理無法連線（{err_str}）。\n"
                        "  → 這不是 IP 被封鎖，而是 DataImpulse 代理流量已用完或認證失敗\n"
                        "  → 請至 DataImpulse 後台確認剩餘流量／儲值，或改用「僅 停車我最大」模式（免 Proxy）"
                    )
                logger.warning(f"Proxy 預檢警告（仍繼續嘗試啟動）: {e}")

        # 防火牆預檢：用第一顆 proxy 測試 CONNECT 隧道，偵測企業防火牆（FortiGate 等）
        # 若 HTTP 被擋但 SOCKS5 可通，自動切換協議繼續跑，不中斷
        self._force_socks5 = False
        self._use_goto = False  # FortiGate 偵測到時自動切換成 page.goto() 模式
        if p_url and "dataimpulse" not in p_url.lower():
            fw_result = await _check_firewall_blocking(p_url)
            if fw_result["http_ok"]:
                _report("Proxy 連線正常（HTTP CONNECT）")
            elif fw_result["firewall"]:
                if fw_result["socks5_ok"]:
                    self._force_socks5 = True
                    _report(f"⚠️ 偵測到防火牆（{fw_result['firewall']}）封鎖 HTTP Proxy → 自動切換 SOCKS5 協議繞過")
                    logger.warning(f"防火牆預檢：HTTP CONNECT 被 {fw_result['firewall']} 攔截，SOCKS5 可通 → 自動切換")
                else:
                    _report(
                        f"⚠️ 偵測到防火牆（{fw_result['firewall']}）封鎖所有 Proxy 連線\n"
                        "  → 自動降級：改用直連模式（不經 Proxy，速度較慢但能查）"
                    )
                    logger.warning(f"防火牆預檢：{fw_result['firewall']} 封鎖所有 Proxy → 自動降級直連模式")
                    self.proxies = [{"name": "direct", "url": None}]
                    self.num_users = min(self.num_users, 2)
                    self._interval_min = 4.0
                    self._interval_max = 6.0
                    self.limiter = RateLimiter(self._interval_min, self._interval_max)
                    p_url = ""
            elif not fw_result["socks5_ok"]:
                _report("Proxy 預檢無法確認（網路可能不穩），繼續嘗試啟動...")
            else:
                _report("Proxy 連線正常（SOCKS5 可用）")

        self._playwright = await async_playwright().start()

        # 一次全開：所有 Worker 同時冷啟動，熱機最快（不再分批）
        from proxy_manager import assign_proxy
        startup_sem = asyncio.Semaphore(max(self.num_users, 1))
        timeout_failures = 0

        # 先將所有核心格子預先點亮為待啟動狀態，讓管理面板多核心畫面立即呈現完整陣列
        for idx_init in range(self.num_users):
            p_init = assign_proxy(idx_init, self.proxies)
            _emit_core_evt(idx_init, p_init["name"], "booting", msg="排隊等待啟動...")

        async def _launch_one(i: int):
            nonlocal timeout_failures
            async with startup_sem:
                port = self.base_port + i
                launched = False
                max_tries = 2 if len(self.proxies) > 1 else 1
                last_fail_msg = ""
                last_tag = ""
                for retry in range(max_tries):
                    p_idx = i + retry * self.num_users
                    proxy_base = assign_proxy(p_idx, self.proxies)
                    session_id = f"w{i}_r{retry}_{random.randint(100000, 999999)}"
                    proxy_url = with_session(proxy_base["url"], session_id)
                    tag = f"{proxy_base['name']}" if retry == 0 else f"{proxy_base['name']}-備援"
                    last_tag = tag
                    _emit_core_evt(i, tag, "booting", msg="啟動瀏覽器並驗證線路...")
                    worker = FetchWorker(i, port, headless=self.headless,
                                         proxy_url=proxy_url,
                                         proxy_name=tag,
                                         force_socks5=self._force_socks5)
                    try:
                        await worker.start(self._playwright)
                        ram_mb = 0.0
                        if worker._process and os.name == "nt":
                            if self.headless:
                                _minimize_pid(worker._process.pid)
                            # 啟動完立即壓縮釋放冷啟動暫存記憶體！
                            mem_map = trim_and_measure_process_trees([worker._process.pid], do_trim=True)
                            ram_mb = mem_map.get(worker._process.pid, 0.0)
                        self._workers.append(worker)
                        _emit_core_evt(i, worker.proxy_name, "online", ram_mb=ram_mb, msg="連線正常 · 就緒待命")
                        _report(f"  Worker {i+1}/{self.num_users} 就緒（{worker.proxy_name} · {ram_mb:.0f}MB）")
                        launched = True
                        break
                    except IPBlockedError:
                        last_fail_msg = "IP 被目標網站封鎖"
                        await worker.close()
                        _clean_single_profile(i)
                        _emit_core_evt(
                            i, tag, "throttled" if retry + 1 < max_tries else "dead",
                            msg=f"{tag} IP 被封鎖" + ("，切換備援 IP..." if retry + 1 < max_tries else "（已停用）"),
                            fault=True,
                        )
                        _report(f"  Worker {i+1} ({tag}) IP 被封鎖，換下一顆 IP...")
                        await asyncio.sleep(1)
                    except Exception as e:
                        err_short = str(e).splitlines()[0][:90]
                        last_fail_msg = err_short
                        is_to = "Timeout" in err_short or "逾時" in err_short
                        if is_to:
                            timeout_failures += 1
                        await worker.close()
                        _clean_single_profile(i)
                        if retry + 1 < max_tries:
                            _emit_core_evt(
                                i, tag, "throttled",
                                msg=f"{tag} 連線逾時，自動切換備援 IP 重試...",
                                fault=True,
                            )
                            _report(f"  Worker {i+1} ({tag}) 連線逾時，換備援 IP 重試...")
                            await asyncio.sleep(1)
                        else:
                            _emit_core_evt(
                                i, tag, "dead",
                                msg=f"啟動失敗：{err_short}",
                                fault=True,
                            )
                            _report(f"  Worker {i+1} ({tag}) 啟動失敗: {err_short}")

                if not launched:
                    _emit_core_evt(i, last_tag or f"CORE-{i+1}", "dead", msg=f"節點離線：{last_fail_msg or '無法連線'}", fault=False)
                    _report(f"  Worker {i+1} 放棄")

        await asyncio.gather(*[_launch_one(i) for i in range(self.num_users)])
        self._workers.sort(key=lambda w: w.worker_id)

        if not self._workers:
            has_proxy = any(p.get("url") for p in self.proxies)
            if has_proxy:
                _report("⚠️ 所有 Proxy Worker 啟動失敗 → 自動降級：改用直連模式重試")
                logger.warning("所有 Proxy Worker 失敗，自動降級直連模式")
                self.proxies = [{"name": "direct", "url": None}]
                self.num_users = 1
                self._interval_min = 4.0
                self._interval_max = 6.0
                self.limiter = RateLimiter(self._interval_min, self._interval_max)
                self._force_socks5 = False
                timeout_failures = 0
                worker = FetchWorker(0, self.base_port, headless=self.headless,
                                     proxy_url=None, proxy_name="direct")
                try:
                    await worker.start(self._playwright)
                    self._workers.append(worker)
                    _emit_core_evt(0, "direct", "online", msg="直連模式 · 就緒")
                    _report("  直連 Worker 啟動成功！（速度較慢，但能查）")
                except Exception as e2:
                    _report(f"  直連模式也失敗了：{e2}")
                    raise RuntimeError(
                        "所有 Worker 都啟動失敗（包含直連模式）。\n"
                        "  → 可能是 uTagGo 網站本身有問題，或網路完全不通"
                    )

        per_worker = 1.0 / ((self._interval_min + self._interval_max) / 2)
        total_qps = per_worker * len(self._workers)
        self._proxy_cursor = self.num_users
        _report(f"全部就緒！{len(self._workers)} 個 Worker × 獨立 IP 並行")
        _report(f"  每 Worker ≈ {per_worker:.2f} 筆/秒"
                f" → 總速度 ≈ {total_qps:.1f} 筆/秒"
                f"（≈ {total_qps * 1800:,.0f} 筆/30分鐘）")

    async def ensure_ready(self, progress_callback=None) -> bool:
        """跨輪次複用健康 Worker（第 2 輪起 0 秒啟動、0 啟動流量）；僅自動補齊斷線的 Worker。
        回傳 True 表示複用了既有瀏覽器群，False 表示首次冷啟動。"""
        def _report(msg):
            if progress_callback:
                progress_callback(msg)
            else:
                logger.info(msg)

        self._stop = False
        self.fatal_error = ""
        self.limiter.blocks = 0
        self.challenges_cleared = 0

        if self._playwright is None or not self._workers:
            await self.start(progress_callback=progress_callback)
            return False

        from proxy_manager import assign_proxy

        # 檢查既有 Worker，僅重啟斷線者，健康者直接原位保留（省流量又秒開）
        dead_slots = [idx for idx, w in enumerate(self._workers) if not w.is_alive]
        missing_count = max(0, self.num_users - len(self._workers))

        if not dead_slots and missing_count == 0:
            pids = [w._process.pid for w in self._workers if w._process]
            mem_map = trim_and_measure_process_trees(pids, do_trim=True)
            for w in self._workers:
                rm = mem_map.get(w._process.pid, 0.0) if w._process else 0.0
                _emit_core_evt(w.worker_id, w.proxy_name, "online", queries=w.query_count, errors=w.error_count, ram_mb=rm, msg="熱待命複用 · 連線正常")
            _report(f"複用 {len(self._workers)} 個熱待命 Worker（0 秒啟動 · 已自動壓縮記憶體）")
            return True

        _report(f"檢查 Worker 狀態：保留 {len(self._workers) - len(dead_slots)} 個健康連線，補齊 {len(dead_slots) + missing_count} 個...")

        async def _heal_slot(slot_idx: int, wid: int, port: int):
            if slot_idx < len(self._workers):
                try:
                    await self._workers[slot_idx].close()
                except Exception:
                    pass
                _clean_single_profile(wid)
            self._proxy_cursor += 1
            p_base = assign_proxy(self._proxy_cursor, self.proxies)
            sid = f"w{wid}_h_{random.randint(100000, 999999)}"
            p_url = with_session(p_base["url"], sid)
            nw = FetchWorker(wid, port, headless=self.headless,
                             proxy_url=p_url,
                             proxy_name=f"{p_base['name']}-h{wid+1}",
                             force_socks5=self._force_socks5)
            try:
                await nw.start(self._playwright)
                if slot_idx < len(self._workers):
                    self._workers[slot_idx] = nw
                else:
                    self._workers.append(nw)
            except Exception as e:
                logger.warning(f"Worker {wid} 補齊失敗: {e}")
                await nw.close()

        tasks = []
        for slot_idx in dead_slots:
            old_w = self._workers[slot_idx]
            tasks.append(_heal_slot(slot_idx, old_w.worker_id, old_w.port))
        used_ids = {w.worker_id for w in self._workers}
        next_wid = 0
        for k in range(missing_count):
            while next_wid in used_ids:
                next_wid += 1
            used_ids.add(next_wid)
            tasks.append(_heal_slot(len(self._workers) + k, next_wid, self.base_port + next_wid))

        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        self._workers = [w for w in self._workers if w.is_alive]
        if not self._workers:
            await self.close()
            await self.start(progress_callback=progress_callback)
            return False

        return True

    async def process_batch(
        self,
        plates: list[str],
        on_match=None,
        on_progress=None,
        on_result=None,
        on_blocked=None,
    ) -> list[MatchResult]:
        """
        批次查詢：共用佇列，每個 Worker 各自從佇列取車牌、逐筆查、各自調速。
        Worker 被封 → 自動換新 IP 重啟 → 繼續查。
        """
        if not self._workers:
            raise RuntimeError("請先呼叫 start()")

        total = len(plates)
        results: list[MatchResult] = [None] * total
        done_count = 0
        self.total_bytes = 0  # 本輪即時流量統計（位元組）
        self._closed_relay_bytes = 0
        self._direct_bytes = 0
        # 記錄本輪開始前各 Worker Relay 的基準流量，跨輪複用時才不會重複累加舊輪次流量
        relay_baseline: dict[int, int] = {
            id(w): getattr(getattr(w, "_relay", None), "bytes_forwarded", 0)
            for w in self._workers
        }
        start_time = time.time()
        queue = collections.deque((i, p, 0) for i, p in enumerate(plates))
        lock = asyncio.Lock()

        def _worker_cycle_relay_bytes(w: FetchWorker) -> int:
            cur = getattr(getattr(w, "_relay", None), "bytes_forwarded", 0)
            base = relay_baseline.get(id(w), 0)
            return max(0, cur - base)

        def _sync_real_bytes(body_len: int = 0):
            """優先使用 ProxyRelay 實際轉發位元組數，讓儀表板與代理商後台一致。"""
            self._direct_bytes += body_len + 800
            relay_now = sum(_worker_cycle_relay_bytes(w) for w in self._workers)
            if self._closed_relay_bytes + relay_now > 0:
                self.total_bytes = self._closed_relay_bytes + relay_now
            else:
                self.total_bytes = self._direct_bytes

        def _finish(result: MatchResult):
            nonlocal done_count
            results[result.index] = result
            done_count += 1
            qps = done_count / max(time.time() - start_time, 0.1)
            try:
                if on_result:
                    on_result(done_count, total, qps, result)
                if on_match and result.matched_plates:
                    on_match(result)
            except Exception:
                logger.exception("callback 錯誤")
            step = max(total // 10, 50)
            if on_progress and done_count % step == 0:
                on_progress(done_count, total, qps)

        async def _respawn_worker(slot_idx: int, worker: FetchWorker, reason: str = "異常重啟") -> FetchWorker | None:
            """關閉舊 Worker，換新 IP 重啟並同步更新 self._workers[slot_idx]，防止孤兒 Chrome 與流量漏算。"""
            wid = worker.worker_id
            port = worker.port
            old_q, old_e = worker.query_count, worker.error_count
            _emit_core_evt(wid, worker.proxy_name, "throttled", queries=old_q, errors=old_e, msg=f"{reason}，正在切換新 IP...", fault=True)
            self._closed_relay_bytes += _worker_cycle_relay_bytes(worker)
            relay_baseline.pop(id(worker), None)
            await worker.close()
            _clean_single_profile(wid)
            await asyncio.sleep(1.5)

            from proxy_manager import assign_proxy
            last_err = ""
            for retry in range(3):
                self._proxy_cursor += 1
                proxy_base = assign_proxy(self._proxy_cursor, self.proxies)
                sid = f"w{wid}_re{retry}_{random.randint(100000, 999999)}"
                new_url = with_session(proxy_base["url"], sid)
                new_name = f"{proxy_base['name']}-R{retry+1}"
                _emit_core_evt(wid, new_name, "booting", queries=old_q, errors=old_e, msg=f"嘗試啟動備援 {new_name}...")
                new_w = FetchWorker(wid, port, headless=self.headless,
                                    proxy_url=new_url,
                                    proxy_name=new_name,
                                    force_socks5=self._force_socks5)
                try:
                    await new_w.start(self._playwright)
                    new_w.query_count = old_q
                    new_w.error_count = old_e
                    ram_mb = 0.0
                    if new_w._process and os.name == "nt":
                        mem_map = trim_and_measure_process_trees([new_w._process.pid], do_trim=True)
                        ram_mb = mem_map.get(new_w._process.pid, 0.0)
                    relay_baseline[id(new_w)] = 0
                    self._workers[slot_idx] = new_w
                    _emit_core_evt(wid, new_w.proxy_name, "online", queries=old_q, errors=old_e, ram_mb=ram_mb, msg="已換新 IP 恢復運作")
                    logger.info(f"Worker {wid}: 換新 IP 重啟成功 → {new_w.proxy_name}")
                    return new_w
                except IPBlockedError:
                    last_err = "備援 IP 亦被封鎖"
                    self._closed_relay_bytes += getattr(getattr(new_w, "_relay", None), "bytes_forwarded", 0)
                    await new_w.close()
                    logger.warning(f"Worker {wid}: 新 IP 也被封，再換...")
                    _clean_single_profile(wid)
                    await asyncio.sleep(1.5)
                except Exception as e:
                    last_err = str(e).splitlines()[0][:80]
                    self._closed_relay_bytes += getattr(getattr(new_w, "_relay", None), "bytes_forwarded", 0)
                    logger.error(f"Worker {wid}: 重啟失敗: {e}")
                    await new_w.close()
                    _clean_single_profile(wid)
                    break
            _emit_core_evt(wid, worker.proxy_name, "dead", queries=old_q, errors=old_e, msg=f"核心停擺：{last_err or '重啟失敗'}", fault=True)
            return None

        async def _worker_loop(slot_idx: int):
            worker = self._workers[slot_idx]
            wid = worker.worker_id
            logger.info(f"Worker {wid} 開始查詢（佇列 {len(queue)} 筆）")
            limiter = RateLimiter(self._interval_min, self._interval_max)
            last_ram_mb = 0.0
            if worker._process and os.name == "nt":
                last_ram_mb = trim_and_measure_process_trees([worker._process.pid], do_trim=False).get(worker._process.pid, 0.0)
            _consecutive_refresh_fails = 0

            # 交錯啟動：讓 Worker 的查詢時間均勻分散，速度表不會忽快忽慢
            if len(self._workers) > 1:
                avg_interval = (self._interval_min + self._interval_max) / 2
                stagger = slot_idx * (avg_interval / len(self._workers))
                await asyncio.sleep(stagger)

            while not self._stop:
                async with lock:
                    if not queue:
                        break
                    idx, plate, attempt = queue.popleft()

                if not worker.is_alive:
                    async with lock:
                        queue.appendleft((idx, plate, attempt))
                    logger.warning(f"Worker {wid}: 瀏覽器已死，嘗試重啟...")
                    new_w = await _respawn_worker(slot_idx, worker, reason="瀏覽器意外斷線")
                    if new_w:
                        worker = new_w
                        continue
                    return

                # 一取出車牌立刻通知面板讓該車牌呈現「查詢中閃爍」並讓清單跟隨往下捲動
                _emit_core_evt(
                    wid, worker.proxy_name, "online",
                    queries=worker.query_count, errors=worker.error_count,
                    plate=plate, ram_mb=last_ram_mb,
                    msg=f"查詢中 · {plate}", checking=True,
                )

                await limiter.wait()
                if self._stop:
                    async with lock:
                        queue.appendleft((idx, plate, attempt))
                    break

                # FortiGate 防火牆環境：改用 page.goto() 全頁導航繞過 Application Control
                if self._use_goto:
                    parsed = await worker.query_plate(plate)
                    parsed.index = idx
                    _sync_real_bytes(0)
                else:
                    raw = await worker.fetch_one(plate)

                    # 累計實際流量（優先使用 ProxyRelay 真實轉發流量，並支援瀏覽器回傳的 bodyLen）
                    body_len = raw.get("bodyLen") or len(raw.get("body", ""))
                    _sync_real_bytes(body_len)

                    parsed = _parse_fetch_result(raw, plate)
                    parsed.index = idx

                    # 偵測到 FortiGate 防火牆 → 自動切換成 page.goto() 模式
                    if parsed.error and "FIREWALL_BLOCKED" in parsed.error:
                        logger.warning(f"Worker {wid}: 偵測到 FortiGate 防火牆封鎖 fetch()，自動切換成全頁導航模式")
                        self._use_goto = True
                        # 把這筆車牌放回佇列用 goto 模式重查
                        async with lock:
                            queue.appendleft((idx, plate, attempt))
                        continue

                if parsed.blocked:
                    self.limiter.blocks += 1
                    is_hard = _is_hard_blocked(raw.get("body", "") if not self._use_goto else "")
                    if on_blocked:
                        try:
                            on_blocked(idx, plate, 0)
                        except Exception:
                            pass

                    # 車牌放回佇列
                    async with lock:
                        if attempt + 1 < self.MAX_BLOCK_RETRIES:
                            queue.appendleft((idx, plate, attempt + 1))
                        else:
                            parsed.error = "Cloudflare 持續阻擋"
                            _finish(parsed)

                    if is_hard:
                        # 硬封鎖 → 自動換 IP 重啟
                        logger.error(f"Worker {wid}: IP 被硬封鎖，自動換新 IP...")
                        if on_blocked:
                            try:
                                on_blocked(-1, "IP_BLOCKED", 0)
                            except Exception:
                                pass
                        new_w = await _respawn_worker(slot_idx, worker, reason="IP 遭目標網站硬封鎖")
                        if new_w:
                            worker = new_w
                            limiter = RateLimiter(self._interval_min, self._interval_max)
                            continue
                        logger.error(f"Worker {wid}: 換 IP 失敗，退出")
                        return
                    else:
                        # 軟限流 → 嘗試刷新 Cloudflare（縮短等待，快速恢復）
                        _emit_core_evt(wid, worker.proxy_name, "throttled", queries=worker.query_count, errors=worker.error_count, plate=plate, ram_mb=last_ram_mb, msg="觸發限流，自動重新驗證中...", fault=True)
                        refresh = await worker.refresh_cloudflare(timeout=25)
                        if refresh == "ok":
                            self.challenges_cleared += 1
                            _consecutive_refresh_fails = 0
                            limiter.on_block()
                            _emit_core_evt(wid, worker.proxy_name, "online", queries=worker.query_count, errors=worker.error_count, ram_mb=last_ram_mb, msg="重驗通過 · 自動降速續查")
                            continue
                        elif refresh == "hard_blocked":
                            logger.error(f"Worker {wid}: 刷新發現硬封鎖，換新 IP...")
                            _consecutive_refresh_fails = 0
                            new_w = await _respawn_worker(slot_idx, worker, reason="重新驗證時發現 IP 硬封鎖")
                            if new_w:
                                worker = new_w
                                limiter = RateLimiter(self._interval_min, self._interval_max)
                                continue
                            return
                        else:
                            _consecutive_refresh_fails += 1
                            if _consecutive_refresh_fails >= 5:
                                logger.warning(f"Worker {wid}: 連續 {_consecutive_refresh_fails} 次重驗逾時，自動換 IP")
                                new_w = await _respawn_worker(slot_idx, worker, reason=f"連續 {_consecutive_refresh_fails} 次重新驗證逾時")
                                if new_w:
                                    worker = new_w
                                    limiter = RateLimiter(self._interval_min, self._interval_max)
                                    _consecutive_refresh_fails = 0
                                    continue
                                return
                            pause = min(10 * 2 ** (_consecutive_refresh_fails - 1), 30)
                            _emit_core_evt(wid, worker.proxy_name, "throttled", queries=worker.query_count, errors=worker.error_count, ram_mb=last_ram_mb, msg=f"驗證逾時({_consecutive_refresh_fails}/5)，冷卻 {pause:.0f}s", fault=True)
                            logger.warning(f"Worker {wid}: 重驗逾時 {_consecutive_refresh_fails}/5，暫停 {pause:.0f} 秒")
                            if on_blocked:
                                try:
                                    on_blocked(-1, f"W{wid}", pause)
                                except Exception:
                                    pass
                            await asyncio.sleep(pause)
                            continue

                elif parsed.error:
                    if "has been closed" in parsed.error or "Target page, context or browser has been closed" in parsed.error:
                        async with lock:
                            queue.appendleft((idx, plate, attempt))
                        new_w = await _respawn_worker(slot_idx, worker, reason="瀏覽器程序意外關閉")
                        if new_w:
                            worker = new_w
                            continue
                        return
                    # 偶發單次 fetch 逾時自動放回佇列給其他健康 IP 重試一次，避免直接顯示逾時失敗
                    if "逾時" in parsed.error and attempt < 1:
                        async with lock:
                            queue.append((idx, plate, attempt + 1))
                        continue
                    worker.error_count += 1
                    _emit_core_evt(wid, worker.proxy_name, "online", queries=worker.query_count, errors=worker.error_count, plate=plate, ram_mb=last_ram_mb, msg=f"單筆異常：{parsed.error[:36]}", fault=(worker.error_count % 3 == 1))
                    _finish(parsed)
                else:
                    worker.query_count += 1
                    limiter.on_success()
                    _consecutive_refresh_fails = 0
                    # 每 20 筆自動執行一次輕量記憶體回收，長期掛機也不會記憶體膨脹！
                    if worker._process and os.name == "nt" and worker.query_count % 20 == 0:
                        last_ram_mb = trim_and_measure_process_trees([worker._process.pid], do_trim=True).get(worker._process.pid, last_ram_mb)
                    _finish(parsed)

            if worker._process and os.name == "nt":
                last_ram_mb = trim_and_measure_process_trees([worker._process.pid], do_trim=True).get(worker._process.pid, last_ram_mb)
            _emit_core_evt(wid, worker.proxy_name, "online", queries=worker.query_count, errors=worker.error_count, ram_mb=last_ram_mb, msg="本輪完成 · 記憶體已壓縮待命")
            logger.info(f"Worker {wid} 結束（查了 {worker.query_count} 筆）")

        await asyncio.gather(
            *[_worker_loop(idx) for idx in range(len(self._workers))],
            return_exceptions=True,
        )
        _sync_real_bytes(0)
        return [r for r in results if r is not None]

    async def close(self):
        for w in self._workers:
            await w.close()
        self._workers.clear()
        if self._playwright:
            await self._playwright.stop()
            self._playwright = None

    @property
    def stats(self) -> list[dict]:
        return [
            {"id": w.worker_id, "queries": w.query_count, "errors": w.error_count,
             "name": w.proxy_name}
            for w in self._workers
        ]


async def run_batch_query(
    plates: list[str],
    num_users: int = 5,
    on_match=None,
    on_progress=None,
    progress_callback=None,
) -> list[MatchResult]:
    processor = BatchProcessor(num_users)
    try:
        await processor.start(progress_callback=progress_callback)
        return await processor.process_batch(
            plates, on_match=on_match, on_progress=on_progress
        )
    finally:
        await processor.close()
