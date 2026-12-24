"""
Firebase Firestore 雙機同步（Machine A / B）

做的事：
  - 兩台共用同一份「本輪車牌清單」：A 先查前半、B 先查後半。
  - 每 20 秒回報心跳、已查完的車牌、各核心狀態。
  - 一台關機／斷線超過 90 秒，另一台自動接手它沒查完的車牌。
  - 把另一台的核心狀態寫到 logs/hosts_status.json，給網頁面板畫 20 顆核心。

金鑰：firebase_sa.json（開發機明文）或 firebase_sa.enc（客戶機，proxy_crypto 加密）。
兩個都沒有就不啟用，程式照單機模式跑。
只需要 httpx、cryptography（requirements.txt 已有）。

Firestore 文件：
  machines/{A|B}   slot, active, cycle_key, claimed[], done[], cores[]
  cycles/{key}     plates[], by
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).parent
SA_PLAIN = BASE_DIR / "firebase_sa.json"
SA_ENC = BASE_DIR / "firebase_sa.enc"
SA_PAIR = BASE_DIR / "firebase_sa.pair"  # 用配對碼加密的金鑰（跟著更新包走，沒配對碼解不開）
HOSTS_STATUS = BASE_DIR / "logs" / "hosts_status.json"
HOST_ID_FILE = BASE_DIR / "host_id.txt"

HEARTBEAT_SECS = 60   # 每 1 分鐘同步一次（兩台 24 小時約 2,900 次寫入／天，免費額度 20,000）
DEAD_AFTER_SECS = 200  # 超過 200 秒（約 3 次心跳）沒消息才算對方斷線
SYNC_OFF_REASON = ""  # 沒辦法雙機分工時的原因（給面板顯示）


def machine_host_id() -> str:
    """這台電腦的固定身分碼：第一次產生後存進 host_id.txt，更新程式時保留，重開機也不變。"""
    try:
        saved = HOST_ID_FILE.read_text(encoding="utf-8").strip()
        if saved:
            return saved
    except Exception:
        pass
    import hashlib
    import socket
    import uuid
    # 用電腦名稱＋網卡編號算出來：同一台電腦就算重裝程式也是同一個身分碼，不會多佔配對名額
    hid = f"{socket.gethostname()}-{hashlib.sha256(str(uuid.getnode()).encode()).hexdigest()[:8]}"
    try:
        HOST_ID_FILE.write_text(hid, encoding="utf-8")
    except Exception:
        pass
    return hid


def unlock_pair_key(code: str) -> dict | None:
    """用配對碼解開 firebase_sa.pair。配對碼不對就回傳 None。"""
    if not code or not SA_PAIR.exists():
        return None
    try:
        from proxy_crypto import decrypt_bytes
        return json.loads(decrypt_bytes(SA_PAIR.read_bytes(), secret=code).decode("utf-8"))
    except Exception:
        return None


def load_sa_key() -> dict | None:
    global SYNC_OFF_REASON
    try:
        if SA_PLAIN.exists():
            return json.loads(SA_PLAIN.read_text(encoding="utf-8"))
        if SA_ENC.exists():
            from proxy_crypto import decrypt_bytes
            return json.loads(decrypt_bytes(SA_ENC.read_bytes()).decode("utf-8"))
    except Exception as e:
        logger.error(f"Firebase 金鑰讀取失敗: {e}")
    code = os.environ.get("PKM_PAIR_CODE", "").strip()
    if not SA_PAIR.exists():
        SYNC_OFF_REASON = "這台電腦沒有 Firebase 金鑰檔，無法和另一台分工"
    elif not code:
        SYNC_OFF_REASON = "還沒輸入配對碼（按上方「配對碼」輸入，兩台要一樣）"
    else:
        sa = unlock_pair_key(code)
        if sa:
            return sa
        SYNC_OFF_REASON = "配對碼不對，和另一台對不上"
    return None


def encrypt_sa_key(src: Path = SA_PLAIN, dst: Path = SA_ENC) -> Path:
    from proxy_crypto import encrypt_bytes
    dst.write_bytes(encrypt_bytes(src.read_bytes()))
    return dst


def _parse_ts(s: str) -> datetime:
    # Firestore 時間有 9 位小數，Python 只吃 6 位
    s = s.replace("Z", "+00:00")
    if "." in s:
        head, rest = s.split(".", 1)
        frac, tz = rest[:-6], rest[-6:]
        s = f"{head}.{frac[:6].ljust(6, '0')}{tz}"
    return datetime.fromisoformat(s)


def _jwt(sa: dict) -> str:
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding

    def b64(d: bytes) -> bytes:
        return base64.urlsafe_b64encode(d).rstrip(b"=")

    now = int(time.time())
    head = b64(json.dumps({"alg": "RS256", "typ": "JWT"}, separators=(",", ":")).encode())
    claim = b64(json.dumps({
        "iss": sa["client_email"],
        "scope": "https://www.googleapis.com/auth/datastore",
        "aud": "https://oauth2.googleapis.com/token",
        "iat": now,
        "exp": now + 3600,
    }, separators=(",", ":")).encode())
    key = serialization.load_pem_private_key(sa["private_key"].encode(), password=None)
    sig = key.sign(head + b"." + claim, padding.PKCS1v15(), hashes.SHA256())
    return (head + b"." + claim + b"." + b64(sig)).decode()


def _enc(v: Any) -> dict:
    if v is None:
        return {"nullValue": None}
    if isinstance(v, bool):
        return {"booleanValue": v}
    if isinstance(v, int):
        return {"integerValue": str(v)}
    if isinstance(v, float):
        return {"doubleValue": v}
    if isinstance(v, str):
        return {"stringValue": v}
    if isinstance(v, (list, tuple, set)):
        return {"arrayValue": {"values": [_enc(x) for x in v]}}
    if isinstance(v, dict):
        return {"mapValue": {"fields": {k: _enc(x) for k, x in v.items()}}}
    return {"stringValue": str(v)}


def _dec(v: dict) -> Any:
    if "nullValue" in v:
        return None
    if "booleanValue" in v:
        return v["booleanValue"]
    if "integerValue" in v:
        return int(v["integerValue"])
    if "doubleValue" in v:
        return float(v["doubleValue"])
    if "stringValue" in v:
        return v["stringValue"]
    if "timestampValue" in v:
        return v["timestampValue"]
    if "arrayValue" in v:
        return [_dec(x) for x in v["arrayValue"].get("values", [])]
    if "mapValue" in v:
        return {k: _dec(x) for k, x in v["mapValue"].get("fields", {}).items()}
    return None


class Firestore:
    def __init__(self, sa: dict):
        self.sa = sa
        self.project = sa["project_id"]
        self.base = f"https://firestore.googleapis.com/v1/projects/{self.project}/databases/(default)/documents"
        self._token = ""
        self._token_exp = 0.0
        self._client: httpx.AsyncClient | None = None
        self.server_now: datetime | None = None

    def _note_server_time(self, r: httpx.Response):
        from email.utils import parsedate_to_datetime
        try:
            self.server_now = parsedate_to_datetime(r.headers["date"])
        except Exception:
            pass

    async def _http(self) -> httpx.AsyncClient:
        if self._client is None:
            # 走本機網路直連 Google（不經住宅代理，不吃代理流量）
            self._client = httpx.AsyncClient(timeout=15, trust_env=False)
        return self._client

    async def _headers(self) -> dict:
        if not self._token or time.time() > self._token_exp - 120:
            c = await self._http()
            r = await c.post("https://oauth2.googleapis.com/token", data={
                "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
                "assertion": _jwt(self.sa),
            })
            r.raise_for_status()
            d = r.json()
            self._token = d["access_token"]
            self._token_exp = time.time() + d.get("expires_in", 3600)
        return {"Authorization": f"Bearer {self._token}"}

    async def get(self, path: str) -> tuple[dict | None, str | None]:
        c = await self._http()
        r = await c.get(f"{self.base}/{path}", headers=await self._headers())
        self._note_server_time(r)
        if r.status_code == 404:
            return None, None
        r.raise_for_status()
        d = r.json()
        return {k: _dec(v) for k, v in d.get("fields", {}).items()}, d.get("updateTime")

    async def put(self, path: str, data: dict) -> str:
        """整份覆寫文件，回傳伺服器時間。"""
        c = await self._http()
        r = await c.patch(f"{self.base}/{path}", headers=await self._headers(),
                          json={"fields": {k: _enc(v) for k, v in data.items()}})
        r.raise_for_status()
        return r.json()["updateTime"]

    async def put_if(self, path: str, data: dict, update_time: str | None) -> bool:
        """原子寫入：文件從讀取到現在都沒被別人改過才寫得進去（兩台同時搶同一個位置只會有一台成功）。"""
        c = await self._http()
        cond = ({"currentDocument.updateTime": update_time} if update_time
                else {"currentDocument.exists": "false"})
        r = await c.patch(f"{self.base}/{path}", params=cond, headers=await self._headers(),
                          json={"fields": {k: _enc(v) for k, v in data.items()}})
        if r.status_code in (400, 409, 412):
            return False
        r.raise_for_status()
        return True

    async def create(self, collection: str, doc_id: str, data: dict) -> bool:
        """建立新文件；已存在回傳 False（用來搶「誰建立本輪清單」）。"""
        c = await self._http()
        r = await c.post(f"{self.base}/{collection}", params={"documentId": doc_id},
                         headers=await self._headers(),
                         json={"fields": {k: _enc(v) for k, v in data.items()}})
        if r.status_code == 409:
            return False
        r.raise_for_status()
        return True

    async def close(self):
        if self._client is not None:
            await self._client.aclose()
            self._client = None


class HostSync:
    def __init__(self, fs: Firestore, slot: str, host_id: str = ""):
        self.fs = fs
        self.slot = slot
        self.host_id = host_id
        self.other_slot = "B" if slot == "A" else "A"
        self.cycle_key = ""
        self.interval_min = 30
        self.plates_all: list[str] = []
        self.claimed: set[str] = set()
        self.done: set[str] = set()
        self.other: dict | None = None
        self._other_ut: datetime | None = None
        self._server_now: datetime | None = None
        self._clock_offset = 0.0  # 伺服器時間 - 本機時間（秒）
        self._task: asyncio.Task | None = None
        self._local_qps = 0.0
        self._ip_count = 0
        self._ip_cycle = ""
        self.found: dict[str, str] = {}  # 本輪查到的黑名單車 → 地點

    def set_qps(self, qps: float):
        self._local_qps = qps

    def set_ip_count(self, n: int):
        self._ip_count = n
        self._ip_cycle = self.cycle_key

    def mark_found(self, plate: str, where: str):
        if plate:
            self.found[plate] = (where or "")[:60]

    def other_uses_all_ips(self, total_ips: int) -> bool:
        """另一台這一輪已經在用全部 IP（它先開、本機半路加入）→ 本機這輪別再用同一批 IP。"""
        if total_ips <= 1 or not self.other_alive() or not self._other_same_cycle():
            return False
        o = self.other or {}
        return o.get("ip_cycle") == self.cycle_key and int(o.get("ip_count", 0)) >= total_ips

    async def standby_until(self, deadline_local: float) -> list[str]:
        """本輪待命：只同步畫面。另一台中途斷線就接手它沒查完的車牌。"""
        while time.time() < deadline_local:
            await asyncio.sleep(HEARTBEAT_SECS)
            try:
                await self.pull()
            except Exception:
                continue
            if not self.other_alive():
                logger.info(f"  [多主機] {self.other_slot} 機斷線了，本機接手剩下的車牌")
                return await self.claim_next()
        return []

    # ── 時間 ──
    def server_epoch(self) -> float:
        return time.time() + self._clock_offset

    def _cycle_start_epoch(self) -> int:
        step = self.interval_min * 60
        now = int(self.server_epoch())
        return now - now % step

    def slot_end_local(self) -> float:
        """本輪時段結束的本機時間（兩台都在同一個整點／半點開下一輪）。"""
        return self._cycle_start_epoch() + self.interval_min * 60 - self._clock_offset

    # ── 讀寫 ──
    def _cores(self) -> list[dict]:
        try:
            from batch_processor import CORE_STATE
            return [{"id": c["id"], "ip": c.get("ip", ""), "st": c.get("st", ""),
                     "q": int(c.get("q", 0)), "e": int(c.get("e", 0))}
                    for c in sorted(CORE_STATE.values(), key=lambda x: x["id"])]
        except Exception:
            return []

    async def push(self, active: bool = True):
        ut = await self.fs.put(f"machines/{self.slot}", {
            "slot": self.slot,
            "host_id": self.host_id,
            "active": active,
            "cycle_key": self.cycle_key,
            "total": len(self.plates_all),
            "claimed": sorted(self.claimed),
            "done": sorted(self.done),
            "cores": self._cores() if active else [],
            "qps": round(self._local_qps, 2),
            "ip_count": self._ip_count,
            "ip_cycle": self._ip_cycle,
            "found": [{"p": p, "w": w} for p, w in self.found.items()],
        })
        self._server_now = _parse_ts(ut)
        self._clock_offset = self._server_now.timestamp() - time.time()

    async def pull(self):
        self.other, ut = await self.fs.get(f"machines/{self.other_slot}")
        self._other_ut = _parse_ts(ut) if ut else None

    def other_alive(self) -> bool:
        if not self.other or not self.other.get("active") or not self._other_ut:
            return False
        ref = self._server_now or datetime.now(timezone.utc)
        return (ref - self._other_ut).total_seconds() < DEAD_AFTER_SECS

    def _other_same_cycle(self) -> bool:
        return bool(self.other) and self.other.get("cycle_key") == self.cycle_key and bool(self.cycle_key)

    def _other_done(self) -> set[str]:
        return set(self.other.get("done", [])) if self._other_same_cycle() else set()

    def _other_claimed(self) -> set[str]:
        if self.other_alive() and self._other_same_cycle():
            return set(self.other.get("claimed", []))
        return set()

    def _write_status_file(self):
        alive = self.other_alive()
        o = self.other or {}
        same = self._other_same_cycle()
        data = {
            "updated": time.time(),
            "local_slot": self.slot,
            "cycle_key": self.cycle_key,
            "total": len(self.plates_all),
            "local_done": len(self.done),
            "all_plates": self.plates_all,  # 本輪兩台共用的完整清單（面板用來顯示對方那半）
            "remote": {
                "slot": self.other_slot,
                "alive": alive,
                "same_cycle": same,
                "done_list": sorted(self._other_done()),
                "found": list(o.get("found") or []) if same else [],
                "done": len(o.get("done", [])) if alive else 0,
                "cores": o.get("cores", []) if alive else [],
                "qps": float(o.get("qps", 0)) if alive else 0,
                "ip_count": int(o.get("ip_count", 0)) if alive else 0,
            },
        }
        try:
            HOSTS_STATUS.parent.mkdir(parents=True, exist_ok=True)
            tmp = HOSTS_STATUS.with_suffix(".tmp")
            tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
            tmp.replace(HOSTS_STATUS)
        except Exception:
            pass

    async def tick(self):
        await self.push()
        await self.pull()
        self._write_status_file()

    def start_loop(self):
        async def _loop():
            while True:
                try:
                    await self.tick()
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.warning(f"Firebase 心跳失敗: {e}")
                await asyncio.sleep(HEARTBEAT_SECS)
        self._task = asyncio.ensure_future(_loop())

    # ── 分工 ──
    def _half(self, which: str) -> list[str]:
        mid = (len(self.plates_all) + 1) // 2
        return self.plates_all[:mid] if which == "A" else self.plates_all[mid:]

    def _remaining(self, which: str) -> list[str]:
        skip = self.done | self._other_done()
        return [p for p in self._half(which) if p not in skip]

    async def join_cycle(self, interval_min: int, local_plates: list[str]) -> str:
        """加入（或建立）目前時段的共用清單。回傳 cycle_key。"""
        self.interval_min = max(1, int(interval_min))
        await self.tick()
        key = datetime.fromtimestamp(self._cycle_start_epoch(), timezone.utc).strftime("%Y%m%d_%H%M")
        if key != self.cycle_key:
            self.cycle_key = key
            self.done = set()
            self.claimed = set()
            self.found = {}
        if await self.fs.create("cycles", key, {"plates": local_plates, "by": self.slot}):
            self.plates_all = list(local_plates)
            logger.info(f"  [多主機] 本時段 {key} 由本機建立共用清單（{len(local_plates)} 筆）")
        else:
            fields, _ = await self.fs.get(f"cycles/{key}")
            self.plates_all = list((fields or {}).get("plates") or local_plates)
            logger.info(f"  [多主機] 加入另一台建立的本時段清單 {key}（{len(self.plates_all)} 筆）")
        await self.tick()
        return key

    async def claim_next(self) -> list[str]:
        """拿下一批本機該查的車牌；沒有就回傳 []。先查自己那半，再接手另一台沒查完的。"""
        await self.tick()
        for half in (self.slot, self.other_slot):
            if half in self._other_claimed():
                continue  # 另一台活著而且正在查這半
            rem = self._remaining(half)
            if not rem:
                continue
            self.claimed.add(half)
            await self.push()
            if half == self.other_slot:
                logger.info(f"  [多主機] 🔄 {self.other_slot} 機沒在跑這段，本機接手剩下 {len(rem)} 筆")
            return rem
        return []

    def _other_still_working(self) -> bool:
        if not self.other_alive():
            return False
        return any(self._remaining(h) for h in self._other_claimed())

    async def wait_or_takeover(self, deadline_local: float) -> list[str]:
        """本機做完後：另一台還在查就等它；它中途斷線就把剩下的接過來。"""
        announced = False
        while time.time() < deadline_local:
            nxt = await self.claim_next()
            if nxt:
                return nxt
            if not self._other_still_working():
                return []
            if not announced:
                announced = True
                left = sum(len(self._remaining(h)) for h in self._other_claimed())
                logger.info(f"  [多主機] 本機這段查完了，{self.other_slot} 機還剩 {left} 筆；它若中途斷線本機會自動接手")
            await asyncio.sleep(HEARTBEAT_SECS)
        return []

    def mark_done(self, plate: str):
        if plate:
            self.done.add(plate)

    async def finish_cycle(self):
        self.claimed = set()
        try:
            await self.tick()
        except Exception:
            pass

    async def shutdown(self):
        if self._task:
            self._task.cancel()
            self._task = None
        try:
            await self.push(active=False)
        except Exception:
            pass
        await self.fs.close()


_sync: HostSync | None = None


def _held_by_other(doc: dict | None, ut: str | None, host_id: str, now: datetime | None) -> bool:
    """這個位置現在是不是「別台電腦」在用（有在跑、90 秒內有心跳、身分碼不是我）。"""
    if not doc or not doc.get("active") or not ut:
        return False
    if doc.get("host_id") == host_id:
        return False  # 是我自己上次留下的（例如當機重開），可以直接拿回來
    ref = now or datetime.now(timezone.utc)
    return (ref - _parse_ts(ut)).total_seconds() < DEAD_AFTER_SECS


MAX_DEVICES = 2  # 同一組配對碼最多幾台電腦能用


async def register_device(fs: Firestore, host_id: str) -> bool:
    """把這台電腦登記到 pairing/devices。已登記過 → 通過；名額滿了（第三台）→ 拒絕。"""
    for _ in range(5):
        doc, ut = await fs.get("pairing/devices")
        hosts = list((doc or {}).get("hosts") or [])
        if host_id in hosts:
            return True
        if len(hosts) >= MAX_DEVICES:
            return False
        if await fs.put_if("pairing/devices", {"hosts": hosts + [host_id]}, ut):
            logger.info(f"[多主機] 本機已登記配對（第 {len(hosts) + 1}/{MAX_DEVICES} 台）")
            return True
        await asyncio.sleep(1.0)  # 兩台同時登記，晚一步的重讀再試
    return False


async def claim_slot(fs: Firestore, host_id: str, fallback: str = "A") -> str:
    """自動決定本機是 A 還是 B：先開的當 A，A 有別台在跑就當 B。
    用原子寫入搶位置，兩台同時開也只有一台搶得到 A。"""
    for _ in range(3):
        for slot in ("A", "B"):
            doc, ut = await fs.get(f"machines/{slot}")
            if _held_by_other(doc, ut, host_id, fs.server_now):
                continue
            ok = await fs.put_if(f"machines/{slot}", {
                "slot": slot, "host_id": host_id, "active": True, "cycle_key": "",
                "total": 0, "claimed": [], "done": [], "cores": [], "qps": 0.0, "ip_count": 0,
            }, ut)
            if ok:
                return slot
        await asyncio.sleep(1.5)
    logger.warning(f"[多主機] A、B 兩個位置都有別台電腦在跑，本機先用 {fallback} 機")
    return fallback


async def init_sync(machine_slot: str) -> HostSync | None:
    global _sync, SYNC_OFF_REASON
    if _sync is not None:
        return _sync
    sa = load_sa_key()
    if not sa:
        SYNC_OFF_REASON = SYNC_OFF_REASON or "這台電腦沒有 Firebase 金鑰檔，無法和另一台分工"
        return None
    fallback = "B" if (machine_slot or "A").strip().upper() == "B" else "A"
    fs = Firestore(sa)
    host_id = machine_host_id()
    try:
        if not await register_device(fs, host_id):
            SYNC_OFF_REASON = f"這組配對碼已經有 {MAX_DEVICES} 台電腦在用，第三台不能加入"
            logger.warning(f"[多主機] {SYNC_OFF_REASON}")
            await fs.close()
            return None
        slot = await claim_slot(fs, host_id, fallback)
        s = HostSync(fs, slot, host_id)
        await s.tick()
    except Exception as e:
        logger.error(f"Firebase 連線失敗，改用單機模式: {e}")
        SYNC_OFF_REASON = f"連不上 Firebase（{str(e)[:60]}），無法和另一台分工"
        await fs.close()
        return None
    s.start_loop()
    _sync = s
    return s


def get_sync() -> HostSync | None:
    return _sync


async def shutdown_sync():
    global _sync
    if _sync:
        await _sync.shutdown()
        _sync = None


if __name__ == "__main__":
    out = encrypt_sa_key()
    print(f"已加密 Firebase 金鑰 → {out}")
