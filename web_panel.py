"""
黑名單停車監控系統 — Apple 質感擬物化網頁控制面板後端
純 Python 標準庫（免裝額外套件），啟動後自動開啟現代化 HTML 網頁介面。

用法:
    python -X utf8 web_panel.py
"""

from __future__ import annotations

import atexit
import collections
import csv
import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import webbrowser
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, quote, unquote, urlparse

# 防護 pythonw.exe（無 console 視窗）環境下 sys.stdout / sys.stderr 為 None 導致 print 或 HTTP 錯誤輸出崩潰
if sys.stdout is None:
    sys.stdout = open(os.devnull, "w", encoding="utf-8")
if sys.stderr is None:
    sys.stderr = open(os.devnull, "w", encoding="utf-8")

BASE_DIR = Path(__file__).parent
sys.path.insert(0, str(BASE_DIR))
from traffic_tracker import tracker as traffic_tracker

UI_FILE = BASE_DIR / "web_ui" / "index.html"
SAVE_FILE = BASE_DIR / "progress_save.json"
MACHINE_CFG_FILE = BASE_DIR / "machine_config.json"
STABILITY_CSV = BASE_DIR / "logs" / "stability_history.csv"
CURRENT_PLATES_FILE = BASE_DIR / "logs" / "current_plates.json"
STOP_AFTER_CYCLE_FLAG = BASE_DIR / "logs" / "stop_after_cycle.flag"
STOP_AFTER_CYCLE_FLAG_PB = BASE_DIR / "logs" / "stop_after_cycle_pb.flag"
PB_PLATES_FILE = BASE_DIR / "logs" / "pb_plates.json"
HOSTS_STATUS_FILE = BASE_DIR / "logs" / "hosts_status.json"


def _find_port(preferred: int = 8765) -> int:
    for p in (preferred, 8766, 8767, 0):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            try:
                s.bind(("127.0.0.1", p))
                return s.getsockname()[1]
            except OSError:
                continue
    return preferred


class MonitorController:
    """管理 run_batch.py 子行程、即時進度解析與穩定度報告。"""

    _RE_PROG = re.compile(r"\[(\d+)/(\d+)\s+\d+%\]")
    _RE_PLATE_LINE = re.compile(r"\[\d+/\d+\s+\d+%\]\s+([A-Z0-9-]+)\s+(>>> FOUND!.*|-- not found|X FAIL:.*)")
    _RE_SUM = re.compile(r"found=(\d+).*err=(\d+).*blocked=(\d+)")
    _RE_BYTES = re.compile(r"bytes=(\d+)")
    _RE_CYCLE = re.compile(r"第\s+(\d+)\s+輪查詢")
    _RE_STARTUP = re.compile(r"Chrome 啟動:\s*(\d+)\s*秒")
    _RE_NEXT_WAIT = re.compile(r"下一輪將於.*（([\d.]+)\s*分鐘後）")
    WINDOW = 15.0
    MAX_LOGS = 1500

    def __init__(self):
        self._lock = threading.Lock()
        self._process: subprocess.Popen | None = None
        self.ui_proc: subprocess.Popen | None = None
        self.running = False
        self.done = 0
        self.total = 0
        self.found = 0
        self.errors = 0
        self.blocks = 0
        self.cycle_num = 0
        self.startup_secs: int | None = None
        self.next_cycle_ts = 0.0
        self.start_time = 0.0
        self.query_start_time = 0.0
        self.eta_smooth: float | None = None
        self.real_bytes = 0
        self.last_rc: int | None = None
        self.interval_min = 30
        self.active_mode = "both"

        self._tick_log: collections.deque[float] = collections.deque()
        self._last_done = 0

        # 路邊停車（ParkBoss）是獨立的程式，可以單獨啟動／停止
        self._pb_process: subprocess.Popen | None = None
        self.pb_running = False

        # 台灣聯通（Fortune88）也是獨立程式
        self._f88_process: subprocess.Popen | None = None
        self.f88_running = False
        self.f88_done = 0
        self.f88_total = 0
        self.f88_errors = 0
        self.f88_found = 0
        self.f88_qps = 0.0
        self.f88_cycle = 0
        self.f88_next_cycle_ts = 0.0
        self._f88_plates: list[str] = []
        self._f88_status: dict[str, dict] = {}
        self._f88_ver = 0
        self._f88_reset_ver = 0
        self._f88_updates: collections.deque[tuple[int, str, str, str]] = collections.deque(maxlen=2000)
        # Lucky Parking 也是獨立程式
        self._lp_process: subprocess.Popen | None = None
        self.lp_running = False
        self.lp_done = 0
        self.lp_total = 0
        self.lp_errors = 0
        self.lp_found = 0
        self.lp_qps = 0.0
        self.lp_cycle = 0
        self.lp_next_cycle_ts = 0.0
        self._lp_plates: list[str] = []
        self._lp_status: dict[str, dict] = {}
        self._lp_ver = 0
        self._lp_reset_ver = 0
        self._lp_updates: collections.deque[tuple[int, str, str, str]] = collections.deque(maxlen=2000)
        # 雙北停車費也是獨立程式
        self._gp_process: subprocess.Popen | None = None
        self.gp_running = False
        self.gp_done = 0
        self.gp_total = 0
        self.gp_errors = 0
        self.gp_found = 0
        self.gp_qps = 0.0
        self.gp_cycle = 0
        self.gp_next_cycle_ts = 0.0
        self._gp_plates: list[str] = []
        self._gp_status: dict[str, dict] = {}
        self._gp_ver = 0
        self._gp_reset_ver = 0
        self._gp_updates: collections.deque[tuple[int, str, str, str]] = collections.deque(maxlen=2000)
        self.pb_next_cycle_ts = 0.0
        self._pb_plates: list[str] = []
        self._pb_status: dict[str, dict] = {}
        self._pb_ver = 0
        self._pb_reset_ver = 0
        self._pb_updates: collections.deque[tuple[int, str, str, str]] = collections.deque(maxlen=6000)
        self._pb_plates_window = ""
        self.pb_done = 0
        self.pb_total = 0
        self.pb_errors = 0
        self.pb_found = 0
        self.pb_qps_reported = 0.0
        self._pb_tick_log: collections.deque[float] = collections.deque()
        self._pb_last_done = 0
        # 路邊資料一天只刷新兩次：這次刷新的車牌都查完就待機，畫面顯示倒數
        self.pb_idle = False
        self.pb_next_scan_ts = 0.0
        self.pb_window_checked = 0
        self.pb_window_total = 0
        self._logs: collections.deque[dict] = collections.deque(maxlen=self.MAX_LOGS)
        self._log_seq = 0

        # 2,000 筆即時車牌清單與狀態追蹤（供左側展開面板 O(1) 增量更新）
        self._plates: list[str] = []
        self._plate_status: dict[str, dict] = {}
        self._plate_ver = 0
        self._plate_updates: collections.deque[tuple[int, str, str, str]] = collections.deque(maxlen=5000)
        self._plates_cycle = 0
        self._plate_reset_ver = 0   # 清單整份換掉（或加入另一台的車牌）時的版本，網頁要整份重抓
        self._remote_seen = 0.0     # 上次合併另一台資料的時間戳
        self._list_cycle_key = None  # 目前清單屬於哪一輪（None = 剛載入，跟著下一份同步資料走）

        # 工作管理員風格：每顆 IP 核心狀態 + 專屬故障診斷紀錄
        self._cores: dict[int, dict] = {}
        self._fault_logs: collections.deque[dict] = collections.deque(maxlen=120)
        self._fault_seq = 0
        self._ram_mb = 0.0
        self._last_ram_check = 0.0
        self.stop_after_cycle = False
        self._qps_hist_a: collections.deque[float] = collections.deque(maxlen=120)
        self._qps_hist_b: collections.deque[float] = collections.deque(maxlen=120)

        # 硬體自動偵測（老電腦 / Win7 自動啟用省記憶體設定與安全並行數）
        try:
            from batch_processor import detect_hardware_spec
            self.hw_spec = detect_hardware_spec()
        except Exception:
            self.hw_spec = {"ram_gb": 8.0, "cpu_threads": 4, "is_win7": False, "low_spec": False, "recommended_users": 8}

        self.machine_slot = "A"
        self.low_ram_idle = bool(self.hw_spec.get("low_spec", False) or self.hw_spec.get("ram_gb", 8) <= 8.5)
        self.preferred_users = int(self.hw_spec.get("recommended_users", 8))
        self.custom_dbf_label = ""
        self.sync_off_reason = ""
        self.pair_code = ""  # 雙機配對碼（只存在這台的 machine_config.json，不會顯示在畫面上）
        self.proxy_quota_gb = 0.0   # 每月代理流量配額（GB），0 = 未設定
        self.quota_reset_day = 1    # 每月幾號重置
        self.quota_cycle_start = "" # 本計費週期起始日 (ISO date)
        self.quota_base_bytes = 0   # 週期起始時的 total_bytes 基準值
        self._load_machine_cfg()

        self.saved_queries = 0
        self.saved_found = 0
        self.saved_bytes = 0
        self._cycle_settled = False
        self._load_progress()

        self.dbf_total = 0
        self.dbf_unique = 0
        self.dbf_name = "CAR2.DBF"
        self.list_counts = {"utaggo": 0, "parkboss": 0, "fortune88": 0, "luckyparking": 0, "govparking": 0}  # 每份名單各幾筆
        self.has_proxy = False
        self.proxy_name = "偵測中..."
        threading.Thread(target=self._bg_load_info, daemon=True).start()

    def _load_machine_cfg(self):
        if MACHINE_CFG_FILE.exists():
            try:
                d = json.loads(MACHINE_CFG_FILE.read_text(encoding="utf-8"))
                if d.get("machine_slot") in ("A", "B"):
                    self.machine_slot = d["machine_slot"]
                if "low_ram_idle" in d:
                    self.low_ram_idle = bool(d["low_ram_idle"])
                if "preferred_users" in d:
                    self.preferred_users = max(1, min(20, int(d["preferred_users"])))
                if d.get("custom_dbf_label"):
                    self.custom_dbf_label = str(d["custom_dbf_label"])
                if d.get("pair_code"):
                    self.pair_code = str(d["pair_code"])
                if "proxy_quota_gb" in d:
                    self.proxy_quota_gb = float(d["proxy_quota_gb"])
                if "quota_reset_day" in d:
                    self.quota_reset_day = max(1, min(28, int(d["quota_reset_day"])))
                if d.get("quota_cycle_start"):
                    self.quota_cycle_start = str(d["quota_cycle_start"])
                if "quota_base_bytes" in d:
                    self.quota_base_bytes = int(d["quota_base_bytes"])
            except Exception:
                pass

    def _save_machine_cfg(self):
        try:
            d = {}
            if MACHINE_CFG_FILE.exists():
                try:
                    d = json.loads(MACHINE_CFG_FILE.read_text(encoding="utf-8"))
                except Exception:
                    d = {}
            d.update({
                "machine_slot": self.machine_slot,
                "low_ram_idle": self.low_ram_idle,
                "preferred_users": self.preferred_users,
                "custom_dbf_label": self.custom_dbf_label,
                "pair_code": self.pair_code,
                "proxy_quota_gb": self.proxy_quota_gb,
                "quota_reset_day": self.quota_reset_day,
                "quota_cycle_start": self.quota_cycle_start,
                "quota_base_bytes": self.quota_base_bytes,
            })
            MACHINE_CFG_FILE.write_text(json.dumps(d, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception:
            pass

    def _hosts_locked(self) -> dict:
        """讀 run_batch 寫的 logs/hosts_status.json，給網頁畫另一台的核心。"""
        out = {"local_slot": self.machine_slot, "remote_slot": "B" if self.machine_slot == "A" else "A",
               "remote_alive": False, "remote_cores": [], "multi_host": False,
               "sync_on": False, "remote_done": 0, "local_done": 0, "cycle_total": 0,
               "sync_off": self.sync_off_reason if self.running else ""}
        if not self.running or not HOSTS_STATUS_FILE.exists():
            return out
        try:
            d = json.loads(HOSTS_STATUS_FILE.read_text(encoding="utf-8"))
        except Exception:
            return out
        if time.time() - float(d.get("updated", 0)) > 150:  # 每 60 秒更新一次，超過 150 秒算舊資料
            return out
        try:
            self._merge_remote_plates_locked(d)
        except Exception:
            pass
        # 機台代號由查詢程式向 Firebase 自動判斷（先開的 A、後開的 B），面板跟著它走並記住
        auto_slot = d.get("local_slot")
        if auto_slot in ("A", "B"):
            if auto_slot != self.machine_slot:
                self.machine_slot = auto_slot
                self._save_machine_cfg()
            out["local_slot"] = auto_slot
            out["remote_slot"] = "B" if auto_slot == "A" else "A"
        r = d.get("remote") or {}
        alive = bool(r.get("alive"))
        out.update({
            "sync_on": True,
            "remote_slot": r.get("slot", out["remote_slot"]),
            "remote_alive": alive,
            "remote_cores": r.get("cores", []) if alive else [],
            "multi_host": alive,
            "remote_done": int(r.get("done", 0)),
            "local_done": int(d.get("local_done", 0)),
            "cycle_total": int(d.get("total", 0)),
            "remote_qps": float(r.get("qps", 0)) if alive else 0,
            "remote_ip_count": int(r.get("ip_count", 0)) if alive else 0,
        })
        return out

    def _active_dbf(self) -> Path:
        local = BASE_DIR / "CAR2.DBF"
        if local.exists():
            return local
        from plate_reader import _find_default_dbf
        return _find_default_dbf()

    def _refresh_counts(self) -> dict:
        """重算兩份名單各幾筆，存起來給畫面用。"""
        from plate_reader import lists_summary
        summary = lists_summary(self._active_dbf())
        with self._lock:
            self.list_counts = {t: v["total"] for t, v in summary.items()}
            self.dbf_unique = self.list_counts["utaggo"]
        return summary

    @staticmethod
    def _targets(name: str) -> list[str] | None:
        return {"both": ["utaggo", "parkboss"], "utaggo": ["utaggo"], "parkboss": ["parkboss"],
                "fortune88": ["fortune88"], "luckyparking": ["luckyparking"], "govparking": ["govparking"]}.get(name)

    def import_plates(self, filename: str, raw: bytes, target: str = "both", mode: str = "add") -> dict:
        """把車牌加入或整份取代 uTagGo／路邊停車的名單（Excel/CSV/TXT/DBF 或貼上的文字）。"""
        from plate_reader import extract_plates_from_upload, import_to_lists
        targets = self._targets(target)
        if not targets or mode not in ("add", "replace"):
            return {"ok": False, "error": "匯入選項不對，請重新整理網頁再試"}
        try:
            plates = extract_plates_from_upload(filename, raw)
        except Exception as e:
            return {"ok": False, "error": f"讀不懂這個檔案：{e}"}
        if not plates:
            return {"ok": False, "error": "裡面找不到車牌（車牌要像 ABC-1234 這種格式），名單沒有變動"}
        try:
            res = import_to_lists(plates, targets, mode == "replace", self._active_dbf())
        except Exception as e:
            return {"ok": False, "error": f"存檔失敗：{e}"}
        self._refresh_counts()
        next_at = ""
        next_ts = {"parkboss": self.pb_next_cycle_ts, "fortune88": self.f88_next_cycle_ts, "luckyparking": self.lp_next_cycle_ts, "govparking": self.gp_next_cycle_ts}.get(target, self.next_cycle_ts)
        if next_ts > time.time():
            next_at = datetime.fromtimestamp(next_ts).strftime("%H:%M")
        running = {"utaggo": self.running, "parkboss": self.pb_running, "fortune88": self.f88_running, "luckyparking": self.lp_running, "govparking": self.gp_running}
        return {"ok": True, "found": len(plates), "mode": mode, "lists": res,
                "running": any(running[t] for t in targets),
                "next_at": next_at}

    def imported_summary(self) -> dict:
        from plate_reader import load_imported, load_priority, LISTS_PREV_FILE, TARGETS
        recent: dict[str, dict] = {}
        for t in TARGETS:
            for x in load_imported(t)[-50:]:
                row = recent.setdefault(x["plate"], {"plate": x["plate"], "added": x.get("added", ""), "in": []})
                row["in"].append(t)
        rows = sorted(reversed(list(recent.values())), key=lambda x: x["added"], reverse=True)
        return {
            "lists": self._refresh_counts(),
            "priority_pending": len(load_priority()),
            "can_undo": LISTS_PREV_FILE.exists(),
            "recent": rows[:50],
        }

    def reset_plate_lists(self, target: str) -> dict:
        from plate_reader import reset_lists
        targets = self._targets(target)
        if not targets:
            return {"ok": False, "error": "匯入選項不對，請重新整理網頁再試"}
        try:
            reset_lists(targets, self._active_dbf())
        except Exception as e:
            return {"ok": False, "error": str(e)}
        return {"ok": True, "lists": self._refresh_counts()}

    def undo_plate_lists(self) -> dict:
        from plate_reader import undo_lists
        try:
            if not undo_lists(self._active_dbf()):
                return {"ok": False, "error": "沒有可以復原的動作"}
        except Exception as e:
            return {"ok": False, "error": str(e)}
        return {"ok": True, "lists": self._refresh_counts()}

    def export_plates_csv(self, which: str = "") -> bytes:
        """匯出成 Excel 打得開的 CSV。指定 which 時只匯出那個平台的名單。"""
        import io
        from plate_reader import load_pool, load_imported, load_priority, plate_key, TARGETS
        dbf = self._active_dbf()
        targets = [which] if which in TARGETS else list(TARGETS)
        pools = {t: load_pool(dbf, t) for t in targets}
        added = {plate_key(x["plate"]): x.get("added", "") for t in pools for x in load_imported(t)}
        prio = {plate_key(p) for p in load_priority()}
        with self._lock:
            status_by = {
                "utaggo": {p: dict(v) for p, v in self._plate_status.items()},
                "parkboss": {p: dict(v) for p, v in self._pb_status.items()},
                "fortune88": {p: dict(v) for p, v in self._f88_status.items()},
                "luckyparking": {p: dict(v) for p, v in self._lp_status.items()},
                "govparking": {p: dict(v) for p, v in self._gp_status.items()},
            }
        names = {"utaggo": "uTagGo 名單", "parkboss": "路邊停車名單", "fortune88": "台灣聯通名單", "luckyparking": "Lucky Parking 名單", "govparking": "雙北停車費名單"}
        label = {"hit": "命中", "clean": "未在場", "fail": "查詢失敗", "checking": "查詢中", "pending": "等待查詢"}
        keys = {t: {plate_key(p) for p in v} for t, v in pools.items()}
        buf = io.StringIO()
        w = csv.writer(buf)
        if len(targets) == 1:
            t = targets[0]
            w.writerow(["車牌", "來源", "匯入時間"] + (["等待優先查詢"] if t == "utaggo" else []) + ["本輪狀態", "本輪說明"])
            for plate in pools[t]:
                k = plate_key(plate)
                st = status_by[t].get(plate) or {}
                w.writerow([plate, "網頁匯入" if k in added else dbf.name, added.get(k, "")]
                           + (["是" if k in prio else ""] if t == "utaggo" else [])
                           + [label.get(st.get("s", ""), ""), st.get("d", "")])
            return buf.getvalue().encode("utf-8-sig")
        w.writerow(["車牌"] + [names[t] for t in targets] + ["來源", "匯入時間"])
        seen: set[str] = set()
        for t in targets:
            for plate in pools[t]:
                k = plate_key(plate)
                if k in seen:
                    continue
                seen.add(k)
                w.writerow([plate] + ["是" if k in keys[x] else "" for x in targets]
                           + ["網頁匯入" if k in added else dbf.name, added.get(k, "")])
        return buf.getvalue().encode("utf-8-sig")

    def import_dbf_bytes(self, orig_filename: str, raw_bytes: bytes) -> dict:
        """匯入使用者選擇的 .DBF 車牌檔案：先驗證格式與 CARNO 欄位，成功後存入本目錄 CAR2.DBF（跨更新自動保留）。"""
        if not raw_bytes or len(raw_bytes) < 64:
            return {"ok": False, "error": "檔案內容為空或過小，非有效的 DBF 檔案"}

        tmp_fd, tmp_str = tempfile.mkstemp(suffix=".dbf", prefix="pkm_imp_")
        os.close(tmp_fd)
        tmp_path = Path(tmp_str)
        try:
            tmp_path.write_bytes(raw_bytes)
            from plate_reader import dbf_info, load_plates_from_dbf
            info = dbf_info(tmp_path)
            plates = load_plates_from_dbf(tmp_path)
            if not plates:
                return {"ok": False, "error": "此 DBF 檔案內查無有效車牌（CARNO 為空）"}

            dest_path = BASE_DIR / "CAR2.DBF"
            dest_path.write_bytes(raw_bytes)
            clean_name = Path(orig_filename or "CAR2.DBF").name
            with self._lock:
                self.dbf_total = info["num_records"]
                self.custom_dbf_label = clean_name
                self.dbf_name = clean_name
                self._save_machine_cfg()
            self._refresh_counts()
            return {
                "ok": True,
                "dbf_name": clean_name,
                "dbf_total": info["num_records"],
                "dbf_unique": len(plates),
            }
        except Exception as e:
            return {"ok": False, "error": f"解析 DBF 失敗（請確認含有 CARNO 車牌欄位）：{e}"}
        finally:
            try:
                tmp_path.unlink()
            except Exception:
                pass

    def update_machine_settings(self, cfg: dict) -> dict:
        if "pair_code" in cfg:
            code = str(cfg.get("pair_code") or "").strip()
            if code:
                from firebase_sync import unlock_pair_key, SA_PAIR
                if not SA_PAIR.exists():
                    return {"ok": False, "error": "這台還沒有配對用的金鑰檔，請先更新到最新版"}
                if not unlock_pair_key(code):
                    return {"ok": False, "error": "配對碼不對，請再確認一次"}
            with self._lock:
                self.pair_code = code
                self._save_machine_cfg()
            return {"ok": True, "pair_set": bool(code)}
        with self._lock:
            if cfg.get("machine_slot") in ("A", "B"):
                self.machine_slot = cfg["machine_slot"]
            if "low_ram_idle" in cfg:
                self.low_ram_idle = bool(cfg["low_ram_idle"])
            if "preferred_users" in cfg:
                self.preferred_users = max(1, min(20, int(cfg["preferred_users"])))
            if "stop_after_cycle" in cfg:
                self.stop_after_cycle = bool(cfg["stop_after_cycle"])
                try:
                    STOP_AFTER_CYCLE_FLAG.parent.mkdir(parents=True, exist_ok=True)
                    for flag in (STOP_AFTER_CYCLE_FLAG, STOP_AFTER_CYCLE_FLAG_PB):
                        if self.stop_after_cycle:
                            flag.write_text("1", encoding="utf-8")
                        elif flag.exists():
                            flag.unlink()
                except Exception:
                    pass
            self._save_machine_cfg()
            return {
                "ok": True,
                "machine_slot": self.machine_slot,
                "low_ram_idle": self.low_ram_idle,
                "preferred_users": self.preferred_users,
                "stop_after_cycle": self.stop_after_cycle,
            }

    def trim_ram_now(self) -> dict:
        try:
            from batch_processor import trim_and_measure_process_trees
            pids = [os.getpid()]
            with self._lock:
                if self._process and self.running:
                    pids.append(self._process.pid)
                if self._pb_process and self.pb_running:
                    pids.append(self._pb_process.pid)
                if self._f88_process and self.f88_running:
                    pids.append(self._f88_process.pid)
                if self._lp_process and self.lp_running:
                    pids.append(self._lp_process.pid)
                if self._gp_process and self.gp_running:
                    pids.append(self._gp_process.pid)
            mem_map = trim_and_measure_process_trees(pids, do_trim=True)
            total_mb = round(sum(mem_map.values()), 1)
            with self._lock:
                self._ram_mb = total_mb
                self._last_ram_check = time.time()
            return {"ok": True, "ram_mb": total_mb}
        except Exception as e:
            return {"ok": False, "error": str(e)}

    def _load_progress(self):
        if SAVE_FILE.exists():
            try:
                d = json.loads(SAVE_FILE.read_text(encoding="utf-8"))
                self.saved_queries = int(d.get("total_queries", 0))
                self.saved_found = int(d.get("total_found", 0))
                self.saved_bytes = int(d.get("total_bytes", 0))
            except Exception:
                pass

    def _settle_current_cycle_locked(self, *, clear_display: bool = True):
        """換輪或結束時，將本輪查詢數、命中數與流量結算入歷史累計並立即存檔，防止跨輪覆蓋遺失或結束時歸零閃爍。"""
        if not self._cycle_settled and (self.done > 0 or self.real_bytes > 0 or self.found > 0):
            self.saved_queries += self.done
            self.saved_found += self.found
            self.saved_bytes += self.real_bytes
            self._cycle_settled = True
            self._write_save_file_locked()
        if clear_display:
            self.done = 0
            self.found = 0
            self.errors = 0
            self.blocks = 0
            self.real_bytes = 0
            self._last_done = 0
            self._tick_log.clear()
            self.query_start_time = 0.0
            self.eta_smooth = None
            self._cycle_settled = False

    def _reset_pb_locked(self):
        self.pb_done = 0
        self.pb_total = 0
        self.pb_errors = 0
        self.pb_found = 0
        self.pb_qps_reported = 0.0
        self._pb_tick_log.clear()
        self._pb_last_done = 0

    def _calc_pb_qps_locked(self) -> float:
        now = time.time()
        cutoff = now - self.WINDOW
        while self._pb_tick_log and self._pb_tick_log[0] < cutoff:
            self._pb_tick_log.popleft()
        # 最後一筆進度超過 3 秒沒更新 → 歸零
        if self._pb_tick_log and now - self._pb_tick_log[-1] > 3.0:
            return 0.0
        if len(self._pb_tick_log) >= 2:
            span = now - self._pb_tick_log[0]
            if span >= 0.5:
                return len(self._pb_tick_log) / span
        # 最近 15 秒沒有新進度：查完了就歸零，否則沿用子行程回報的平均速度
        if self.pb_total and self.pb_done >= self.pb_total:
            return 0.0
        return self.pb_qps_reported if self._pb_tick_log else 0.0

    def _pb_state_locked(self, qps: float) -> dict:
        now = time.time()
        next_scan = self.pb_next_scan_ts
        delay_min = 10
        try:
            from parkboss import pb_next_scan, PB_SCAN_DELAY_MIN
            delay_min = PB_SCAN_DELAY_MIN
            # 待機中且開查時間已到：保留原時間，等下一輪開始查；其他情況算出下一次刷新
            if next_scan <= now and not (self.pb_running and self.pb_idle):
                next_scan = pb_next_scan().timestamp()
        except Exception:
            pass
        if self.pb_running and self.pb_idle:
            eta = "等資料刷新"
        elif self.pb_next_cycle_ts > now:
            rem = int(self.pb_next_cycle_ts - now)
            m, s = divmod(max(0, rem), 60)
            eta = f"下輪 {m:02d}:{s:02d}"
        elif not self.pb_running:
            eta = "--"
        elif self.pb_total <= 0:
            eta = "等待啟動"
        elif self.pb_done >= self.pb_total:
            eta = "這批查完"
        elif qps > 0.02:
            secs = int((self.pb_total - self.pb_done) / qps)
            mins, sec = divmod(secs, 60)
            eta = f"{mins} 分 {sec:02d} 秒" if mins else f"{sec} 秒"
        else:
            eta = "計算中..."
        # 名單多的時候會分好幾輪查，所以顯示「這次刷新總共查了幾筆 / 路邊名單幾筆」，不是只算這一輪
        all_total = self.pb_window_total or self.pb_total
        all_done = min(self.pb_window_checked + self.pb_done, all_total)
        return {
            "done": all_done,
            "total": all_total,
            "pct": round(all_done * 100.0 / all_total, 1) if all_total > 0 else 0.0,
            "qps": round(qps, 3),
            "eta_text": eta,
            "errors": self.pb_errors,
            "found": self.pb_found,
            "idle": bool(self.pb_running and self.pb_idle),
            "next_scan_ts": int(next_scan),
            "refresh_ts": int(next_scan - delay_min * 60) if next_scan else 0,
            "window_checked": self.pb_window_checked,
            "window_total": self.pb_window_total,
        }

    def _write_save_file_locked(self):
        unsettled_q = 0 if self._cycle_settled else self.done
        unsettled_f = 0 if self._cycle_settled else self.found
        unsettled_b = 0 if self._cycle_settled else self.real_bytes
        d = {
            "total_queries": self.saved_queries + unsettled_q,
            "total_found": self.saved_found + unsettled_f,
            "total_bytes": self.saved_bytes + unsettled_b,
            "last_save": datetime.now().isoformat(),
        }
        try:
            SAVE_FILE.write_text(json.dumps(d, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception:
            pass

    def _save_progress(self):
        self._settle_current_cycle_locked(clear_display=False)
        # 同步更新持久化流量追蹤器
        try:
            traffic_tracker.record_session(
                bytes_used=self.real_bytes,
                queries=self.done,
                platform="utaggo",
                cycle=self.cycle_num,
            )
        except Exception:
            pass

    def _bg_load_info(self):
        try:
            from plate_reader import dbf_info, load_plates_from_dbf, _find_default_dbf
            active_dbf = _find_default_dbf()
            info = dbf_info(active_dbf)
            with self._lock:
                self.dbf_total = info["num_records"]
                if self.custom_dbf_label and (BASE_DIR / "CAR2.DBF").exists():
                    self.dbf_name = self.custom_dbf_label
                else:
                    self.dbf_name = Path(active_dbf).name
        except Exception:
            pass
        try:
            self._refresh_counts()
        except Exception:
            pass

        try:
            from proxy_manager import load_proxies
            proxies = load_proxies()
            enabled = [p for p in proxies if p.get("url")]
            with self._lock:
                self.has_proxy = bool(enabled)
                if not enabled:
                    self.proxy_name = "未設定"
                elif len(enabled) == 1:
                    self.proxy_name = enabled[0]["name"]
                else:
                    self.proxy_name = f"{len(enabled)} 顆日本靜態住宅 IP"
        except Exception:
            pass

    def _append_log(self, text: str, level: str = "info", src: str = "sys"):
        """src = 哪個平台的紀錄（utaggo / parkboss / fortune88），網頁依分頁分開顯示；sys 則每頁都顯示。"""
        self._log_seq += 1
        self._logs.append({"id": self._log_seq, "text": text.rstrip("\r\n"), "level": level, "src": src})

    def _classify(self, line: str) -> str:
        if "FOUND" in line:
            return "found"
        if "FAIL" in line or "ERROR" in line or "❌" in line:
            return "error"
        if "限流" in line or "驗證" in line or "⚠" in line:
            return "warn"
        return "info"

    def _load_current_plates_locked(self):
        if not CURRENT_PLATES_FILE.exists():
            return
        try:
            d = json.loads(CURRENT_PLATES_FILE.read_text(encoding="utf-8"))
            plates = d.get("plates") or []
            self._plates = list(plates)
            self._plates_cycle = int(d.get("cycle", self.cycle_num or 1))
            self._plate_status = {p: {"s": "pending", "d": ""} for p in self._plates}
            self._plate_updates.clear()
            self._plate_ver += 1
            self._plate_reset_ver = self._plate_ver
            self._remote_seen = 0.0  # 下次讀到另一台資料時重新合併
            self._list_cycle_key = None  # 這份清單屬於「現在這一輪」
        except Exception:
            pass

    def _merge_remote_plates_locked(self, d: dict):
        """把另一台負責的車牌、它查完的、它查到的黑名單車，合併進本機的車牌清單。"""
        upd = float(d.get("updated", 0))
        if upd == self._remote_seen:
            return
        self._remote_seen = upd
        ck = d.get("cycle_key", "")
        if self._list_cycle_key is None:
            self._list_cycle_key = ck
        elif ck and ck != self._list_cycle_key:
            # 換輪了、本機這輪在待命沒有自己的清單 → 舊清單清掉，改顯示這輪的
            self._list_cycle_key = ck
            self._plates = []
            self._plate_status = {}
            self._plate_updates.clear()
            self._plate_ver += 1
            self._plate_reset_ver = self._plate_ver
        r = d.get("remote") or {}
        slot = r.get("slot", "")
        all_plates = d.get("all_plates") or []
        if all_plates:
            have = set(self._plates)
            extra = [p for p in all_plates if p not in have]
            if extra:
                for p in extra:
                    self._plate_status[p] = {"s": "pending", "d": f"{slot} 機負責 · 待查"}
                self._plates.extend(extra)
                self._plate_updates.clear()
                self._plate_ver += 1
                self._plate_reset_ver = self._plate_ver
        for f in r.get("found") or []:
            p = (f or {}).get("p")
            if p in self._plate_status:
                self._set_plate_state_locked(p, "hit", f"{slot} 機查獲：{f.get('w', '')}")
        for p in r.get("done_list") or []:
            cur = self._plate_status.get(p)
            if cur and cur["s"] == "pending":
                self._set_plate_state_locked(p, "clean", f"{slot} 機查完 · 未命中")

    def _set_plate_state_locked(self, plate: str, status: str, detail: str = ""):
        # 若該車牌已經命中 (hit)，不要被其他狀態覆蓋；已查完 (clean) 也不要退回 checking
        cur = self._plate_status.get(plate)
        if cur:
            if cur["s"] == "hit" and status != "hit":
                return
            if cur["s"] == "clean" and status == "checking":
                return
        self._plate_status[plate] = {"s": status, "d": detail}
        self._plate_ver += 1
        self._plate_updates.append((self._plate_ver, plate, status, detail))

    def _load_pb_plates_locked(self):
        """載入這次刷新要查的路邊名單；同一次刷新內，已經知道的結果留著。"""
        try:
            d = json.loads(PB_PLATES_FILE.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        old = self._pb_status if d.get("window") == self._pb_plates_window else {}
        checked, hits = set(d.get("checked") or []), set(d.get("hits") or [])
        self._pb_plates_window = d.get("window", "")
        self._pb_plates = list(d.get("plates") or [])
        self._pb_status = {}
        for p in self._pb_plates:
            cur = old.get(p)
            if p in hits:
                cur = cur if cur and cur["s"] == "hit" else {"s": "hit", "d": "這次更新已命中"}
            elif p in checked:
                cur = cur if cur and cur["s"] in ("hit", "clean") else {"s": "clean", "d": ""}
            else:
                cur = {"s": "pending", "d": ""}
            self._pb_status[p] = cur
        self._pb_updates.clear()
        self._pb_ver += 1
        self._pb_reset_ver = self._pb_ver

    def _parse_pb_line_locked(self, line: str) -> bool:
        """解析路邊停車程式的輸出。回傳 False 代表不用放進紀錄視窗。"""
        if "[PB_PROG]" in line:
            try:
                parts = line.split("[PB_PROG]", 1)[1].split()
                new_done, tot = int(parts[0]), int(parts[1])
                now = time.time()
                if new_done < self._pb_last_done:
                    self._pb_tick_log.clear()
                    self._pb_last_done = 0
                added = new_done - self._pb_last_done
                if added > 0:
                    self._pb_tick_log.extend([now] * added)
                    self._pb_last_done = new_done
                self.pb_done = new_done
                self.pb_total = tot
                self.pb_qps_reported = float(parts[2])
                self.pb_errors = int(parts[3])
                self.pb_found = int(parts[4])
            except Exception:
                pass
            return False

        if "[PB_IDLE]" in line:
            try:
                parts = line.split("[PB_IDLE]", 1)[1].split()
                self.pb_next_scan_ts = float(parts[0])
                self.pb_idle = parts[1] == "1"
                self.pb_window_checked = int(parts[2])
                self.pb_window_total = int(parts[3])
                self._reset_pb_locked()  # 上面的已查筆數已經含前幾輪，這輪從 0 開始加
                self._load_pb_plates_locked()
            except (IndexError, ValueError):
                pass
            return False

        if self._RE_CYCLE.search(line):
            self.pb_next_cycle_ts = 0.0
        mw = self._RE_NEXT_WAIT.search(line)
        if mw:
            self.pb_next_cycle_ts = time.time() + float(mw.group(1)) * 60.0

        mp = self._RE_PLATE_LINE.search(line)
        if mp:
            pl, rest = mp.group(1), mp.group(2)
            if rest.startswith(">>> FOUND!"):
                st, detail = "hit", rest.replace(">>> FOUND!", "").strip()
            elif rest.startswith("X FAIL:"):
                st, detail = "fail", rest.replace("X FAIL:", "").strip()
            else:
                st, detail = "clean", ""
            self._pb_status[pl] = {"s": st, "d": detail}
            self._pb_ver += 1
            self._pb_updates.append((self._pb_ver, pl, st, detail))
            return st != "clean"  # 幾千筆「沒查到」不洗版
        return True

    def _parse_line_locked(self, line: str) -> bool:
        """解析子行程單行輸出。若為內部結構化事件（如 [CORE_EVT]）回傳 False，避免洗版一般紀錄視窗。"""
        if "[SYNC_OFF]" in line:
            self.sync_off_reason = line.split("[SYNC_OFF]", 1)[1].strip()
            return False
        if "[CORE_EVT]" in line:
            try:
                raw_json = line.split("[CORE_EVT]", 1)[1].strip()
                evt = json.loads(raw_json)
                cid = int(evt["id"])
                prev = self._cores.get(cid)
                pl_now = evt.get("pl", "")
                if evt.get("chk") and pl_now:
                    self._set_plate_state_locked(pl_now, "checking", f"核心 #{cid+1} 查詢中...")
                self._cores[cid] = {
                    "id": cid,
                    "ip": evt.get("ip", f"CORE-{cid+1}"),
                    "st": evt.get("st", "online"),
                    "q": int(evt.get("q", 0)),
                    "e": int(evt.get("e", 0)),
                    "pl": evt.get("pl", ""),
                    "ram": float(evt.get("ram", 0.0)),
                    "msg": evt.get("msg", ""),
                    "ts": evt.get("ts", ""),
                }
                if evt.get("fault") or (evt.get("st") == "dead" and (not prev or prev.get("st") != "dead")):
                    self._fault_seq += 1
                    self._fault_logs.append({
                        "id": self._fault_seq,
                        "ts": evt.get("ts") or datetime.now().strftime("%H:%M:%S"),
                        "core": cid + 1,
                        "ip": evt.get("ip", ""),
                        "st": evt.get("st", "dead"),
                        "msg": evt.get("msg", "連線異常"),
                    })
            except Exception:
                pass
            return False

        if "[PLATES_READY]" in line:
            self._load_current_plates_locked()
            return False

        mc = self._RE_CYCLE.search(line)
        if mc:
            new_cycle = int(mc.group(1))
            if new_cycle != self.cycle_num and self.cycle_num > 0:
                self._settle_current_cycle_locked(clear_display=True)
            else:
                self._cycle_settled = False
            self.cycle_num = new_cycle
            self.next_cycle_ts = 0.0
            self.startup_secs = None

        mp = self._RE_PLATE_LINE.search(line)
        if mp:
            pl, rest = mp.group(1), mp.group(2)
            if rest.startswith(">>> FOUND!"):
                self._set_plate_state_locked(pl, "hit", rest.replace(">>> FOUND!", "").strip())
            elif rest.startswith("-- not found"):
                self._set_plate_state_locked(pl, "clean", "")
            elif rest.startswith("X FAIL:"):
                self._set_plate_state_locked(pl, "fail", rest.replace("X FAIL:", "").strip())

        ms = self._RE_STARTUP.search(line)
        if ms:
            self.startup_secs = int(ms.group(1))

        mw = self._RE_NEXT_WAIT.search(line)
        if mw:
            self.next_cycle_ts = time.time() + float(mw.group(1)) * 60.0

        m = self._RE_PROG.search(line)
        if m:
            new_done = int(m.group(1))
            self.total = int(m.group(2))
            self.next_cycle_ts = 0.0
            now = time.time()
            if new_done < self._last_done:
                self._last_done = 0
                self._tick_log.clear()
                self.query_start_time = now
                self.eta_smooth = None
            if self.query_start_time <= 0 and new_done > 0:
                self.query_start_time = now
            added = new_done - self._last_done
            if added > 0:
                self._tick_log.extend([now] * added)
                self._last_done = new_done
            self.done = new_done

        m2 = self._RE_SUM.search(line)
        if m2:
            self.found = int(m2.group(1))
            self.errors = int(m2.group(2))
            self.blocks = int(m2.group(3))

        mb = self._RE_BYTES.search(line)
        if mb:
            self.real_bytes = int(mb.group(1))

        if ">>> FOUND!" in line and not m2:
            self.found += 1
        return True

    def _all_cores_dead_locked(self) -> bool:
        """所有核心都是 dead 狀態（或根本沒有核心）→ 實際上沒有在爬。"""
        if not self._cores:
            return False
        return all(c.get("st") == "dead" for c in self._cores.values())

    def _calc_qps_locked(self) -> float:
        now = time.time()
        cutoff = now - self.WINDOW
        while self._tick_log and self._tick_log[0] < cutoff:
            self._tick_log.popleft()
        if not self._tick_log:
            return 0.0
        # 最後一筆進度超過 3 秒沒更新，或所有核心已死 → 歸零，不要顯示衰減中的假速度
        if now - self._tick_log[-1] > 3.0 or self._all_cores_dead_locked():
            return 0.0
        span = now - self._tick_log[0]
        if span < 0.5:
            return 0.0
        return len(self._tick_log) / span

    def _calc_eta_locked(self, recent_qps: float) -> str:
        now = time.time()
        if self.next_cycle_ts > now:
            rem = int(self.next_cycle_ts - now)
            m, s = divmod(max(0, rem), 60)
            return f"下輪 {m:02d}:{s:02d}"
        if not self.running:
            return "--"
        if self.total <= 0:
            return "啟動中..."
        if self.done >= self.total:
            return "已完成"
        if self.done < 3 or self.query_start_time <= 0:
            return "計算中..."

        elapsed_q = max(now - self.query_start_time, 1.0)
        cum_qps = self.done / elapsed_q
        if recent_qps > 0.02 and self.done >= 15:
            eff_qps = cum_qps * 0.70 + recent_qps * 0.30
        elif recent_qps > 0.02:
            eff_qps = cum_qps * 0.40 + recent_qps * 0.60
        else:
            eff_qps = cum_qps

        if eff_qps <= 0.01:
            return "計算中..."

        raw_secs = (self.total - self.done) / eff_qps
        if self.eta_smooth is None:
            self.eta_smooth = raw_secs
        else:
            self.eta_smooth = self.eta_smooth * 0.75 + raw_secs * 0.25

        secs = max(0, int(round(self.eta_smooth)))
        if secs < 60:
            return f"{secs} 秒"
        mins, rem_s = divmod(secs, 60)
        if mins >= 60:
            hrs, rem_m = divmod(mins, 60)
            return f"{hrs}時{rem_m}分"
        if mins >= 10:
            return f"{secs / 60:.1f} 分"
        return f"{mins}分{rem_s:02d}秒"

    def start(self, cfg: dict) -> dict:
        with self._lock:
            if self.running:
                return {"ok": False, "error": "系統已在執行中"}

            # 手機代理版：每小時 300 筆、5 個 Worker、營業時間 09:00-22:00
            mode = "utaggo"  # 路邊停車由 start_parkboss 單獨啟動
            source = cfg.get("source", "dbf")
            count = str(cfg.get("count", "300"))
            users = max(1, min(20, int(cfg.get("users", 5))))
            self.preferred_users = users
            if cfg.get("machine_slot") in ("A", "B"):
                self.machine_slot = cfg["machine_slot"]
            if "low_ram_idle" in cfg:
                self.low_ram_idle = bool(cfg["low_ram_idle"])
            self._save_machine_cfg()

            self.stop_after_cycle = self.pb_running and self.stop_after_cycle
            try:
                if STOP_AFTER_CYCLE_FLAG.exists():
                    STOP_AFTER_CYCLE_FLAG.unlink()
            except Exception:
                pass

            speed = cfg.get("speed", "slow")
            interval = max(5, int(cfg.get("interval", 60)))
            headless = bool(cfg.get("headless", True))
            once = bool(cfg.get("once", False))
            no_proxy = bool(cfg.get("no_proxy", False))

            cmd = [sys.executable, "-X", "utf8", "run_batch.py"]
            if mode != "utaggo":
                cmd += ["--mode", mode]
            if source != "dbf":
                cmd += ["--source", source]
            if count != "0":
                cmd += ["--count", count]
            cmd += ["--users", str(users), "--interval", str(interval), "--machine-slot", self.machine_slot]
            local_imported_dbf = BASE_DIR / "CAR2.DBF"
            if source == "dbf" and local_imported_dbf.exists():
                cmd += ["--dbf", str(local_imported_dbf)]
            if self.low_ram_idle:
                cmd.append("--low-ram")
            if headless:
                cmd.append("--headless")
            if once:
                cmd.append("--once")
            if speed == "turbo":
                cmd.append("--turbo")
            elif speed == "slow":
                cmd.append("--slow")
            if no_proxy:
                cmd.append("--no-proxy")

            self.running = True
            self._cycle_settled = False
            self.done = self.total = self.found = self.errors = self.blocks = 0
            self.cycle_num = 0
            self.startup_secs = None
            self.next_cycle_ts = 0.0
            self.start_time = time.time()
            self.query_start_time = 0.0
            self.eta_smooth = None
            self.real_bytes = 0
            self.last_rc = None
            self.interval_min = interval
            self.active_mode = mode
            self._tick_log.clear()
            self._last_done = 0
            if not self.pb_running and not self.f88_running and not self.lp_running and not self.gp_running:  # 其他平台還在跑的話，紀錄留著
                self._logs.clear()
            self._plates.clear()
            self._plate_status.clear()
            self._plate_updates.clear()
            self._plate_ver += 1
            self._plate_reset_ver = self._plate_ver
            self._remote_seen = 0.0
            self._list_cycle_key = None
            try:
                HOSTS_STATUS_FILE.unlink()  # 上一次執行留下的雙機資料不要混進來
            except Exception:
                pass
            self._cores.clear()
            self._fault_logs.clear()
            self.sync_off_reason = ""
            self._append_log("> " + " ".join(cmd), "cmd", "utaggo")

            # 配對碼用環境變數交給查詢程式（不放在指令列，避免出現在紀錄視窗）
            child_env = dict(os.environ)
            child_env["PKM_PAIR_CODE"] = self.pair_code
            self._process = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                cwd=str(BASE_DIR),
                env=child_env,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
                creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
            )
            threading.Thread(target=self._reader, args=(self._process,), daemon=True).start()
            return {"ok": True, "cmd": " ".join(cmd)}

    def start_parkboss(self) -> dict:
        """單獨啟動路邊停車查詢（不開 Chrome、不用代理），和 uTagGo 互不影響。"""
        with self._lock:
            if self.pb_running:
                return {"ok": False, "error": "路邊停車已在執行中"}
            cmd = [sys.executable, "-X", "utf8", "run_batch.py", "--mode", "parkboss", "--interval", "30",
                   "--machine-slot", self.machine_slot]
            local_dbf = BASE_DIR / "CAR2.DBF"
            if local_dbf.exists():
                cmd += ["--dbf", str(local_dbf)]
            try:
                STOP_AFTER_CYCLE_FLAG_PB.unlink()
            except OSError:
                pass
            self.stop_after_cycle = self.running and self.stop_after_cycle
            self.pb_running = True
            self.pb_idle = False
            self.pb_next_scan_ts = self.pb_next_cycle_ts = 0.0
            self.pb_window_checked = self.pb_window_total = 0
            self._reset_pb_locked()
            self._append_log("> " + " ".join(cmd), "cmd", "parkboss")
            try:
                self._pb_process = subprocess.Popen(
                    cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, cwd=str(BASE_DIR),
                    encoding="utf-8", errors="replace", bufsize=1,
                    creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
                )
            except OSError as e:
                self.pb_running = False
                return {"ok": False, "error": f"啟動失敗：{e}"}
            threading.Thread(target=self._pb_reader, args=(self._pb_process,), daemon=True).start()
            return {"ok": True}

    def start_fortune88(self) -> dict:
        """單獨啟動台灣聯通停車場查詢（用台灣聯通自己的名單）。"""
        from plate_reader import load_pool
        try:
            n = len(load_pool(self._active_dbf(), "fortune88"))
        except Exception:
            n = 0
        if n == 0:
            return {"ok": False, "need_plates": True,
                    "error": "台灣聯通名單是空的，請先按「名單管理」匯入要查的車牌"}
        with self._lock:
            if self.f88_running:
                return {"ok": False, "error": "台灣聯通查詢已在執行中"}
            cmd = [sys.executable, "-X", "utf8", "run_batch.py", "--mode", "fortune88",
                   "--interval", "30"]
            local_dbf = BASE_DIR / "CAR2.DBF"
            if local_dbf.exists():
                cmd += ["--dbf", str(local_dbf)]
            self.f88_running = True
            self.f88_done = self.f88_total = self.f88_errors = self.f88_found = 0
            self.f88_qps = 0.0
            self.f88_cycle = 0
            self.f88_next_cycle_ts = 0.0
            self._append_log("> " + " ".join(cmd), "cmd", "fortune88")
            try:
                self._f88_process = subprocess.Popen(
                    cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, cwd=str(BASE_DIR),
                    encoding="utf-8", errors="replace", bufsize=1,
                    creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
                )
            except OSError as e:
                self.f88_running = False
                return {"ok": False, "error": f"啟動失敗：{e}"}
            threading.Thread(target=self._f88_reader, args=(self._f88_process,), daemon=True).start()
            return {"ok": True}

    def start_luckyparking(self) -> dict:
        """單獨啟動 Lucky Parking 停車場查詢。"""
        from plate_reader import load_pool
        try:
            n = len(load_pool(self._active_dbf(), "luckyparking"))
        except Exception:
            n = 0
        if n == 0:
            return {"ok": False, "need_plates": True,
                    "error": "Lucky Parking 名單是空的，請先按「名單管理」匯入要查的車牌"}
        with self._lock:
            if self.lp_running:
                return {"ok": False, "error": "Lucky Parking 查詢已在執行中"}
            cmd = [sys.executable, "-X", "utf8", "run_batch.py", "--mode", "luckyparking",
                   "--interval", "30"]
            local_dbf = BASE_DIR / "CAR2.DBF"
            if local_dbf.exists():
                cmd += ["--dbf", str(local_dbf)]
            self.lp_running = True
            self.lp_done = self.lp_total = self.lp_errors = self.lp_found = 0
            self.lp_qps = 0.0
            self.lp_cycle = 0
            self.lp_next_cycle_ts = 0.0
            self._append_log("> " + " ".join(cmd), "cmd", "luckyparking")
            try:
                self._lp_process = subprocess.Popen(
                    cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, cwd=str(BASE_DIR),
                    encoding="utf-8", errors="replace", bufsize=1,
                    creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
                )
            except OSError as e:
                self.lp_running = False
                return {"ok": False, "error": f"啟動失敗：{e}"}
            threading.Thread(target=self._lp_reader, args=(self._lp_process,), daemon=True).start()
            return {"ok": True}

    def start_govparking(self) -> dict:
        """單獨啟動雙北路邊停車費查詢（政府公開 API，免驗證）。"""
        from plate_reader import load_pool
        try:
            n = len(load_pool(self._active_dbf(), "govparking"))
        except Exception:
            n = 0
        if n == 0:
            return {"ok": False, "need_plates": True,
                    "error": "雙北停車費名單是空的，請先按「名單管理」匯入要查的車牌"}
        with self._lock:
            if self.gp_running:
                return {"ok": False, "error": "雙北停車費查詢已在執行中"}
            cmd = [sys.executable, "-X", "utf8", "run_batch.py", "--mode", "govparking",
                   "--interval", "30"]
            local_dbf = BASE_DIR / "CAR2.DBF"
            if local_dbf.exists():
                cmd += ["--dbf", str(local_dbf)]
            self.gp_running = True
            self.gp_done = self.gp_total = self.gp_errors = self.gp_found = 0
            self.gp_qps = 0.0
            self.gp_cycle = 0
            self.gp_next_cycle_ts = 0.0
            self._append_log("> " + " ".join(cmd), "cmd", "govparking")
            try:
                self._gp_process = subprocess.Popen(
                    cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, cwd=str(BASE_DIR),
                    encoding="utf-8", errors="replace", bufsize=1,
                    creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
                )
            except OSError as e:
                self.gp_running = False
                return {"ok": False, "error": f"啟動失敗：{e}"}
            threading.Thread(target=self._gp_reader, args=(self._gp_process,), daemon=True).start()
            return {"ok": True}

    def _f88_reader(self, proc: subprocess.Popen):
        try:
            for line in proc.stdout:
                with self._lock:
                    if self._parse_f88_line_locked(line) and line.strip():
                        self._append_log(line, self._classify(line), "fortune88")
        except Exception:
            pass
        finally:
            rc = proc.wait()
            with self._lock:
                if self._f88_process is proc:
                    self.f88_running = False
                    self.f88_next_cycle_ts = 0.0
                self._append_log(f"--- 台灣聯通執行結束 (code={rc}) ---", "info", "fortune88")

    def _parse_f88_line_locked(self, line: str) -> bool:
        """解析台灣聯通程式的輸出。回傳 False 代表不用放進紀錄視窗。"""
        if "[F88_PROG]" in line:
            try:
                parts = line.split("[F88_PROG]", 1)[1].split()
                self.f88_done = int(parts[0])
                self.f88_total = int(parts[1])
                self.f88_qps = float(parts[2])
                self.f88_errors = int(parts[3])
                self.f88_found = int(parts[4])
            except (IndexError, ValueError):
                pass
            return False

        if "[F88_PLATES]" in line:
            try:
                plates = json.loads(line.split("[F88_PLATES]", 1)[1].strip())
            except ValueError:
                return False
            self._f88_plates = [str(p) for p in plates]
            self._f88_status = {p: {"s": "pending", "d": ""} for p in self._f88_plates}
            self._f88_updates.clear()
            self._f88_ver += 1
            self._f88_reset_ver = self._f88_ver
            self.f88_done = self.f88_errors = self.f88_found = 0
            self.f88_qps = 0.0
            self.f88_total = len(self._f88_plates)
            return False

        mc = self._RE_CYCLE.search(line)
        if mc:
            self.f88_cycle = int(mc.group(1))
            self.f88_next_cycle_ts = 0.0
        mw = self._RE_NEXT_WAIT.search(line)
        if mw:
            self.f88_next_cycle_ts = time.time() + float(mw.group(1)) * 60.0

        mp = self._RE_PLATE_LINE.search(line)
        if mp:
            pl, rest = mp.group(1), mp.group(2)
            if rest.startswith(">>> FOUND!"):
                st, detail = "hit", rest.replace(">>> FOUND!", "").strip()
            elif rest.startswith("X FAIL:"):
                st, detail = "fail", rest.replace("X FAIL:", "").strip()
            else:
                st, detail = "clean", ""
            self._f88_status[pl] = {"s": st, "d": detail}
            self._f88_ver += 1
            self._f88_updates.append((self._f88_ver, pl, st, detail))
            return st != "clean"
        return True

    def _f88_eta_locked(self) -> str:
        now = time.time()
        if self.f88_next_cycle_ts > now:
            m, s = divmod(int(self.f88_next_cycle_ts - now), 60)
            return f"下輪 {m:02d}:{s:02d}"
        if not self.f88_running:
            return "--"
        if self.f88_total <= 0:
            return "啟動中..."
        if self.f88_done >= self.f88_total:
            return "這輪查完"
        if self.f88_qps > 0.01:
            secs = int((self.f88_total - self.f88_done) / self.f88_qps)
            mins, sec = divmod(secs, 60)
            return f"{mins} 分 {sec:02d} 秒" if mins else f"{sec} 秒"
        return "計算中..."

    def _lp_reader(self, proc: subprocess.Popen):
        try:
            for line in proc.stdout:
                with self._lock:
                    if self._parse_lp_line_locked(line) and line.strip():
                        self._append_log(line, self._classify(line), "luckyparking")
        except Exception:
            pass
        finally:
            rc = proc.wait()
            with self._lock:
                if self._lp_process is proc:
                    self.lp_running = False
                    self.lp_next_cycle_ts = 0.0
                self._append_log(f"--- Lucky Parking 執行結束 (code={rc}) ---", "info", "luckyparking")

    def _parse_lp_line_locked(self, line: str) -> bool:
        """解析 Lucky Parking 程式的輸出。回傳 False 代表不用放進紀錄視窗。"""
        if "[LP_PROG]" in line:
            try:
                parts = line.split("[LP_PROG]", 1)[1].split()
                self.lp_done = int(parts[0])
                self.lp_total = int(parts[1])
                self.lp_qps = float(parts[2])
                self.lp_errors = int(parts[3])
                self.lp_found = int(parts[4])
            except (IndexError, ValueError):
                pass
            return False

        if "[LP_PLATES]" in line:
            try:
                plates = json.loads(line.split("[LP_PLATES]", 1)[1].strip())
            except ValueError:
                return False
            self._lp_plates = [str(p) for p in plates]
            self._lp_status = {p: {"s": "pending", "d": ""} for p in self._lp_plates}
            self._lp_updates.clear()
            self._lp_ver += 1
            self._lp_reset_ver = self._lp_ver
            self.lp_done = self.lp_errors = self.lp_found = 0
            self.lp_qps = 0.0
            self.lp_total = len(self._lp_plates)
            return False

        mc = self._RE_CYCLE.search(line)
        if mc:
            self.lp_cycle = int(mc.group(1))
            self.lp_next_cycle_ts = 0.0
        mw = self._RE_NEXT_WAIT.search(line)
        if mw:
            self.lp_next_cycle_ts = time.time() + float(mw.group(1)) * 60.0

        mp = self._RE_PLATE_LINE.search(line)
        if mp:
            pl, rest = mp.group(1), mp.group(2)
            if rest.startswith(">>> FOUND!"):
                st, detail = "hit", rest.replace(">>> FOUND!", "").strip()
            elif rest.startswith("X FAIL:"):
                st, detail = "fail", rest.replace("X FAIL:", "").strip()
            else:
                st, detail = "clean", ""
            self._lp_status[pl] = {"s": st, "d": detail}
            self._lp_ver += 1
            self._lp_updates.append((self._lp_ver, pl, st, detail))
            return st != "clean"
        return True

    def _lp_eta_locked(self) -> str:
        now = time.time()
        if self.lp_next_cycle_ts > now:
            m, s = divmod(int(self.lp_next_cycle_ts - now), 60)
            return f"下輪 {m:02d}:{s:02d}"
        if not self.lp_running:
            return "--"
        if self.lp_total <= 0:
            return "啟動中..."
        if self.lp_done >= self.lp_total:
            return "這輪查完"
        if self.lp_qps > 0.01:
            secs = int((self.lp_total - self.lp_done) / self.lp_qps)
            mins, sec = divmod(secs, 60)
            return f"{mins} 分 {sec:02d} 秒" if mins else f"{sec} 秒"
        return "計算中..."

    def _gp_reader(self, proc: subprocess.Popen):
        try:
            for line in proc.stdout:
                with self._lock:
                    if self._parse_gp_line_locked(line) and line.strip():
                        self._append_log(line, self._classify(line), "govparking")
        except Exception:
            pass
        finally:
            rc = proc.wait()
            with self._lock:
                if self._gp_process is proc:
                    self.gp_running = False
                    self.gp_next_cycle_ts = 0.0
                self._append_log(f"--- 雙北停車費執行結束 (code={rc}) ---", "info", "govparking")

    def _parse_gp_line_locked(self, line: str) -> bool:
        if "[GP_PROG]" in line:
            try:
                parts = line.split("[GP_PROG]", 1)[1].split()
                self.gp_done = int(parts[0])
                self.gp_total = int(parts[1])
                self.gp_qps = float(parts[2])
                self.gp_errors = int(parts[3])
                self.gp_found = int(parts[4])
            except (IndexError, ValueError):
                pass
            return False

        if "[GP_PLATES]" in line:
            try:
                plates = json.loads(line.split("[GP_PLATES]", 1)[1].strip())
            except ValueError:
                return False
            self._gp_plates = [str(p) for p in plates]
            self._gp_status = {p: {"s": "pending", "d": ""} for p in self._gp_plates}
            self._gp_updates.clear()
            self._gp_ver += 1
            self._gp_reset_ver = self._gp_ver
            self.gp_done = self.gp_errors = self.gp_found = 0
            self.gp_qps = 0.0
            self.gp_total = len(self._gp_plates)
            return False

        mc = self._RE_CYCLE.search(line)
        if mc:
            self.gp_cycle = int(mc.group(1))
            self.gp_next_cycle_ts = 0.0
        mw = self._RE_NEXT_WAIT.search(line)
        if mw:
            self.gp_next_cycle_ts = time.time() + float(mw.group(1)) * 60.0

        mp = self._RE_PLATE_LINE.search(line)
        if mp:
            pl, rest = mp.group(1), mp.group(2)
            if rest.startswith(">>> FOUND!"):
                st, detail = "hit", rest.replace(">>> FOUND!", "").strip()
            elif rest.startswith("X FAIL:"):
                st, detail = "fail", rest.replace("X FAIL:", "").strip()
            else:
                st, detail = "clean", ""
            self._gp_status[pl] = {"s": st, "d": detail}
            self._gp_ver += 1
            self._gp_updates.append((self._gp_ver, pl, st, detail))
            return st != "clean"
        return True

    def _gp_eta_locked(self) -> str:
        now = time.time()
        if self.gp_next_cycle_ts > now:
            m, s = divmod(int(self.gp_next_cycle_ts - now), 60)
            return f"下輪 {m:02d}:{s:02d}"
        if not self.gp_running:
            return "--"
        if self.gp_total <= 0:
            return "啟動中..."
        if self.gp_done >= self.gp_total:
            return "這輪查完"
        if self.gp_qps > 0.01:
            secs = int((self.gp_total - self.gp_done) / self.gp_qps)
            mins, sec = divmod(secs, 60)
            return f"{mins} 分 {sec:02d} 秒" if mins else f"{sec} 秒"
        return "計算中..."

    def _pb_reader(self, proc: subprocess.Popen):
        try:
            for line in proc.stdout:
                with self._lock:
                    if self._parse_pb_line_locked(line) and line.strip():
                        self._append_log(line, self._classify(line), "parkboss")
        except Exception:
            pass
        finally:
            rc = proc.wait()
            with self._lock:
                if self._pb_process is proc:
                    self.pb_running = False
                    self.pb_next_cycle_ts = 0.0
                    self.stop_after_cycle = self.running and self.stop_after_cycle
                self._append_log(f"--- 路邊停車執行結束 (code={rc}) ---", "info", "parkboss")

    def _reader(self, proc: subprocess.Popen):
        try:
            for line in proc.stdout:
                with self._lock:
                    keep_log = self._parse_line_locked(line)
                    if keep_log:
                        self._append_log(line, self._classify(line), "utaggo")
        except Exception:
            pass
        finally:
            rc = proc.wait()
            with self._lock:
                self.running = False
                self.stop_after_cycle = self.pb_running and self.stop_after_cycle
                self.next_cycle_ts = 0.0
                self.last_rc = rc
                self._append_log(f"--- uTagGo 執行結束 (code={rc}) ---", "info", "utaggo")
                self._save_progress()

    def _kill_all_worker_chrome(self):
        """只清理本系統啟動的背景 Chrome（utaggo_user_*），絕不影響使用者自己的 Chrome。"""
        if os.name != "nt":
            return
        try:
            from batch_processor import kill_own_chrome
            kill_own_chrome("utaggo_user_")
        except Exception:
            pass

    @staticmethod
    def _kill_tree(proc: subprocess.Popen):
        """連帶結束整個子進程樹（run_batch.py + 子行程）。"""
        try:
            if os.name == "nt":
                subprocess.run(
                    ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10,
                )
            else:
                proc.terminate()
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass

    def stop(self, target: str = "all") -> dict:
        """停止 uTagGo（utaggo）、路邊停車（parkboss）、台灣聯通（fortune88）、Lucky Parking（luckyparking）或全部（all）。"""
        ut_proc = pb_proc = f88_proc = lp_proc = None
        with self._lock:
            if target in ("all", "utaggo") and self._process and self.running:
                self._append_log("--- 正在停止 uTagGo 並關閉所有背景 Chrome... ---", "warn", "utaggo")
                ut_proc = self._process
                self.running = False
                self.next_cycle_ts = 0.0
            if target in ("all", "parkboss") and self._pb_process and self.pb_running:
                self._append_log("--- 正在停止路邊停車查詢... ---", "warn", "parkboss")
                pb_proc = self._pb_process
                self.pb_running = False
                self.pb_next_cycle_ts = 0.0
            if target in ("all", "fortune88") and self._f88_process and self.f88_running:
                self._append_log("--- 正在停止台灣聯通查詢... ---", "warn", "fortune88")
                f88_proc = self._f88_process
                self.f88_running = False
                self.f88_next_cycle_ts = 0.0
            if target in ("all", "luckyparking") and self._lp_process and self.lp_running:
                self._append_log("--- 正在停止 Lucky Parking 查詢... ---", "warn", "luckyparking")
                lp_proc = self._lp_process
                self.lp_running = False
                self.lp_next_cycle_ts = 0.0
            gp_proc = None
            if target in ("all", "govparking") and self._gp_process and self.gp_running:
                self._append_log("--- 正在停止雙北停車費查詢... ---", "warn", "govparking")
                gp_proc = self._gp_process
                self.gp_running = False
                self.gp_next_cycle_ts = 0.0
        for proc in (ut_proc, pb_proc, f88_proc, lp_proc, gp_proc):
            if proc is not None:
                self._kill_tree(proc)
        if target in ("all", "utaggo"):
            self._kill_all_worker_chrome()
        if ut_proc is None and pb_proc is None and f88_proc is None and lp_proc is None and gp_proc is None:
            return {"ok": False, "error": "目前未在執行"}
        return {"ok": True}

    def get_info(self) -> dict:
        from version import APP_VERSION, GITHUB_REPO
        try:
            traffic_summary = traffic_tracker.summary()
        except Exception:
            traffic_summary = {}
        with self._lock:
            return {
                "version": APP_VERSION,
                "github_repo": GITHUB_REPO,
                "dbf_name": self.dbf_name,
                "dbf_total": self.dbf_total,
                "dbf_unique": self.dbf_unique,
                "list_counts": dict(self.list_counts),
                "has_proxy": self.has_proxy,
                "proxy_name": self.proxy_name,
                "saved_queries": self.saved_queries,
                "saved_found": self.saved_found,
                "saved_bytes": self.saved_bytes,
                "hostname": socket.gethostname(),
                "machine_slot": self.machine_slot,
                "low_ram_idle": self.low_ram_idle,
                "pair_set": bool(self.pair_code),
                "preferred_users": self.preferred_users,
                "hw_spec": self.hw_spec,
                "traffic": traffic_summary,
            }

    def get_plates(self, since_ver: int = 0, which: str = "utaggo") -> dict:
        with self._lock:
            if which == "parkboss":
                plates, states, ver, updates, reset_ver, cycle = (
                    self._pb_plates, self._pb_status, self._pb_ver, self._pb_updates, self._pb_reset_ver, 0)
            elif which == "fortune88":
                plates, states, ver, updates, reset_ver, cycle = (
                    self._f88_plates, self._f88_status, self._f88_ver, self._f88_updates,
                    self._f88_reset_ver, self.f88_cycle)
            elif which == "luckyparking":
                plates, states, ver, updates, reset_ver, cycle = (
                    self._lp_plates, self._lp_status, self._lp_ver, self._lp_updates,
                    self._lp_reset_ver, self.lp_cycle)
            elif which == "govparking":
                plates, states, ver, updates, reset_ver, cycle = (
                    self._gp_plates, self._gp_status, self._gp_ver, self._gp_updates,
                    self._gp_reset_ver, self.gp_cycle)
            else:
                plates, states, ver, updates, reset_ver, cycle = (
                    self._plates, self._plate_status, self._plate_ver, self._plate_updates,
                    self._plate_reset_ver, self._plates_cycle)
            if since_ver <= 0 or since_ver < reset_ver or (updates and since_ver < updates[0][0] - 1):
                # 首次載入或版本落差過大 → 回傳完整清單（複製一份，送出時才不會跟查詢執行緒打架）
                return {"full": True, "cycle": cycle, "ver": ver, "plates": list(plates), "states": dict(states)}
            return {"full": False, "cycle": cycle, "ver": ver,
                    "updates": [{"p": p, "s": s, "d": d} for (v, p, s, d) in updates if v > since_ver]}

    def get_state(self, since_id: int = 0) -> dict:
        with self._lock:
            qps = self._calc_qps_locked() if self.running else 0.0
            eta_text = self._calc_eta_locked(qps)
            now = time.time()
            if now - self._last_ram_check >= 2.5:
                self._last_ram_check = now
                try:
                    from batch_processor import trim_and_measure_process_trees
                    pids = [os.getpid()]
                    if self._process and self.running:
                        pids.append(self._process.pid)
                    if self._pb_process and self.pb_running:
                        pids.append(self._pb_process.pid)
                    if self._f88_process and self.f88_running:
                        pids.append(self._f88_process.pid)
                    if self._lp_process and self.lp_running:
                        pids.append(self._lp_process.pid)
                    if self._gp_process and self.gp_running:
                        pids.append(self._gp_process.pid)
                    self._ram_mb = round(sum(trim_and_measure_process_trees(pids, do_trim=False).values()), 1)
                except Exception:
                    pass
            next_rem = max(0, int(self.next_cycle_ts - now)) if self.next_cycle_ts > now else 0
            # 依「每筆實際平均流量 × 每輪總筆數 × 每月輪數」精準推算月流量，避免掃描爆發期誤算為 24 小時不間斷狂掃
            monthly_gb = 0.0
            if self.running:
                cycles_per_month = (1440.0 / max(self.interval_min, 1)) * 30.0
                target_n = self.total or min(2000, self.list_counts["utaggo"] or 2000)
                if self.done >= 10 and self.real_bytes > 0:
                    est_cycle_bytes = (self.real_bytes / self.done) * target_n
                    monthly_gb = est_cycle_bytes * cycles_per_month / 1073741824.0
                elif self.saved_queries >= 50 and self.saved_bytes > 0:
                    est_cycle_bytes = (self.saved_bytes / self.saved_queries) * target_n
                    monthly_gb = est_cycle_bytes * cycles_per_month / 1073741824.0
            hosts_data = self._hosts_locked()
            local_qps_val = round(qps, 2)
            remote_qps_val = round(float(hosts_data.get("remote_qps", 0)), 2)
            if self.machine_slot == "A":
                self._qps_hist_a.append(local_qps_val)
                self._qps_hist_b.append(remote_qps_val)
            else:
                self._qps_hist_b.append(local_qps_val)
                self._qps_hist_a.append(remote_qps_val)

            all_dead = self._all_cores_dead_locked() if self._cores else False
            new_logs = [x for x in self._logs if x["id"] > since_id]
            return {
                "running": self.running,
                "pb_running": self.pb_running,
                "pb_waiting": self.pb_next_cycle_ts > now,
                "f88_running": self.f88_running,
                "lp_running": self.lp_running,
                "gp_running": self.gp_running,
                "f88": {
                    "done": self.f88_done,
                    "total": self.f88_total,
                    "pct": round(self.f88_done * 100.0 / max(self.f88_total, 1), 1) if self.f88_total > 0 else 0.0,
                    "qps": round(self.f88_qps, 3) if self.f88_running and self.f88_done < self.f88_total else 0.0,
                    "errors": self.f88_errors,
                    "found": self.f88_found,
                    "cycle": self.f88_cycle,
                    "waiting": self.f88_next_cycle_ts > now,
                    "eta_text": self._f88_eta_locked(),
                },
                "lp": {
                    "done": self.lp_done,
                    "total": self.lp_total,
                    "pct": round(self.lp_done * 100.0 / max(self.lp_total, 1), 1) if self.lp_total > 0 else 0.0,
                    "qps": round(self.lp_qps, 3) if self.lp_running and self.lp_done < self.lp_total else 0.0,
                    "errors": self.lp_errors,
                    "found": self.lp_found,
                    "cycle": self.lp_cycle,
                    "waiting": self.lp_next_cycle_ts > time.time(),
                    "eta_text": self._lp_eta_locked(),
                },
                "gp": {
                    "done": self.gp_done,
                    "total": self.gp_total,
                    "pct": round(self.gp_done * 100.0 / max(self.gp_total, 1), 1) if self.gp_total > 0 else 0.0,
                    "qps": round(self.gp_qps, 3) if self.gp_running and self.gp_done < self.gp_total else 0.0,
                    "errors": self.gp_errors,
                    "found": self.gp_found,
                    "cycle": self.gp_cycle,
                    "waiting": self.gp_next_cycle_ts > time.time(),
                    "eta_text": self._gp_eta_locked(),
                },
                "list_counts": dict(self.list_counts),
                "all_dead": all_dead,
                "done": self.done,
                "total": self.total,
                "pct": round(self.done * 100.0 / max(self.total, 1), 1) if self.total > 0 else 0.0,
                "qps": round(qps, 3),
                "eta_text": eta_text,
                "pb": self._pb_state_locked(self._calc_pb_qps_locked() if self.pb_running else 0.0),
                "found": self.found,
                "errors": self.errors,
                "blocks": self.blocks,
                "cycle": self.cycle_num,
                "startup_secs": self.startup_secs,
                "next_rem_secs": next_rem,
                "interval_min": self.interval_min,
                "real_bytes": self.real_bytes,
                "total_bytes": self.saved_bytes + (0 if self._cycle_settled else self.real_bytes),
                "total_queries": self.saved_queries + (0 if self._cycle_settled else self.done),
                "total_found": self.saved_found + (0 if self._cycle_settled else self.found),
                "monthly_gb": round(monthly_gb, 1),
                "ram_mb": self._ram_mb,
                "machine_slot": self.machine_slot,
                "low_ram_idle": self.low_ram_idle,
                "stop_after_cycle": self.stop_after_cycle,
                "cores": [self._cores[k] for k in sorted(self._cores)],
                "hosts": hosts_data,
                "qps_hist_a": list(self._qps_hist_a),
                "qps_hist_b": list(self._qps_hist_b),
                "fault_logs": list(self._fault_logs)[-40:],
                "log_seq": self._log_seq,
                "logs": new_logs,
            }

    def _ensure_quota_cycle(self):
        """自動偵測是否跨過帳單週期重置日，若是則重置基準值。"""
        if self.proxy_quota_gb <= 0:
            return
        today = datetime.now().date()
        reset_day = self.quota_reset_day
        if today.day >= reset_day:
            cycle_start = today.replace(day=reset_day)
        else:
            m = today.month - 1 or 12
            y = today.year if today.month > 1 else today.year - 1
            try:
                cycle_start = today.replace(year=y, month=m, day=reset_day)
            except ValueError:
                cycle_start = today.replace(year=y, month=m, day=28)
        cycle_key = cycle_start.isoformat()
        if self.quota_cycle_start != cycle_key:
            with self._lock:
                self.quota_cycle_start = cycle_key
                self.quota_base_bytes = self.saved_bytes + (0 if self._cycle_settled else self.real_bytes)
                self._save_machine_cfg()

    def get_quota(self) -> dict:
        self._ensure_quota_cycle()
        with self._lock:
            cur_total = self.saved_bytes + (0 if self._cycle_settled else self.real_bytes)
            used = max(0, cur_total - self.quota_base_bytes)
            quota_bytes = int(self.proxy_quota_gb * 1073741824)
            remaining = max(0, quota_bytes - used) if quota_bytes > 0 else 0
            # 算日均用量與預估剩餘天數
            days_in_cycle = 0
            daily_avg = 0.0
            est_days_left = 0
            if self.quota_cycle_start:
                try:
                    start = datetime.fromisoformat(self.quota_cycle_start).date()
                    days_in_cycle = max(1, (datetime.now().date() - start).days)
                    daily_avg = used / days_in_cycle if days_in_cycle > 0 else 0
                    est_days_left = int(remaining / daily_avg) if daily_avg > 0 else 999
                except Exception:
                    pass
            return {
                "configured": self.proxy_quota_gb > 0,
                "quota_gb": self.proxy_quota_gb,
                "reset_day": self.quota_reset_day,
                "cycle_start": self.quota_cycle_start,
                "used_bytes": used,
                "used_gb": round(used / 1073741824, 3),
                "remaining_bytes": remaining,
                "remaining_gb": round(remaining / 1073741824, 3),
                "pct_used": round(used * 100.0 / max(quota_bytes, 1), 1) if quota_bytes > 0 else 0,
                "daily_avg_mb": round(daily_avg / 1048576, 1),
                "est_days_left": est_days_left,
                "total_bytes_all_time": cur_total,
            }

    def update_quota(self, cfg: dict) -> dict:
        with self._lock:
            if "proxy_quota_gb" in cfg:
                self.proxy_quota_gb = max(0, float(cfg["proxy_quota_gb"]))
            if "quota_reset_day" in cfg:
                self.quota_reset_day = max(1, min(28, int(cfg["quota_reset_day"])))
            if cfg.get("reset_cycle"):
                cur_total = self.saved_bytes + (0 if self._cycle_settled else self.real_bytes)
                self.quota_base_bytes = cur_total
                self.quota_cycle_start = datetime.now().date().isoformat()
            self._save_machine_cfg()
            return {"ok": True}

    def get_report(self) -> dict:
        empty = {"utaggo": None, "parkboss": None, "fortune88": None, "luckyparking": None, "govparking": None, "rows": []}
        if not STABILITY_CSV.exists():
            return empty
        try:
            with STABILITY_CSV.open("r", encoding="utf-8-sig", newline="") as f:
                rows = list(csv.DictReader(f))
        except Exception:
            return empty

        def _sum(sub):
            if not sub:
                return None
            tq = sum(int(r.get("總筆數") or 0) for r in sub)
            tok = sum(int(r.get("成功筆數") or 0) for r in sub)
            tblk = sum(int(r.get("被限流次數") or 0) for r in sub)
            tfnd = sum(int(r.get("命中數") or 0) for r in sub)
            avg_rate = round(tok * 100.0 / max(tq, 1), 1)
            avg_qps = round(sum(float(r.get("速度(筆/秒)") or 0) for r in sub) / len(sub), 2)
            return {
                "cycles": len(sub),
                "total_queries": tq,
                "avg_rate": avg_rate,
                "total_blocks": tblk,
                "total_found": tfnd,
                "avg_qps": avg_qps,
            }

        ut = [r for r in rows if (r.get("平台") or "").lower() == "utaggo"]
        pb = [r for r in rows if (r.get("平台") or "").lower() == "parkboss"]
        f88 = [r for r in rows if (r.get("平台") or "").lower() == "fortune88"]
        lp = [r for r in rows if (r.get("平台") or "").lower() == "luckyparking"]
        gp = [r for r in rows if (r.get("平台") or "").lower() == "govparking"]
        return {
            "utaggo": _sum(ut),
            "parkboss": _sum(pb),
            "fortune88": _sum(f88),
            "luckyparking": _sum(lp),
            "govparking": _sum(gp),
            "rows": list(reversed(rows[-250:])),
        }


controller = MonitorController()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass  # 靜音 HTTP access log

    def _send_json(self, obj: dict, code: int = 200):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path in ("/", "/index.html"):
            if not UI_FILE.exists():
                self.send_error(404, "web_ui/index.html not found")
                return
            data = UI_FILE.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return

        if parsed.path == "/api/info":
            self._send_json(controller.get_info())
            return

        if parsed.path == "/api/state":
            qs = parse_qs(parsed.query)
            since = int(qs.get("since", ["0"])[0])
            self._send_json(controller.get_state(since_id=since))
            return

        if parsed.path == "/api/report":
            self._send_json(controller.get_report())
            return

        if parsed.path == "/api/plates":
            qs = parse_qs(parsed.query)
            since_ver = int(qs.get("since_ver", ["0"])[0])
            self._send_json(controller.get_plates(since_ver, qs.get("list", ["utaggo"])[0]))
            return

        if parsed.path == "/api/quota":
            self._send_json(controller.get_quota())
            return

        if parsed.path == "/api/traffic":
            self._send_json({
                "summary": traffic_tracker.summary(),
                "daily": traffic_tracker.daily_breakdown(30),
                "recent": traffic_tracker.recent_sessions(20),
            })
            return

        if parsed.path == "/api/plates/imported":
            self._send_json(controller.imported_summary())
            return

        if parsed.path == "/api/plates/export":
            which = parse_qs(parsed.query).get("list", [""])[0]
            data = controller.export_plates_csv(which)
            prefix = {"utaggo": "uTagGo名單", "parkboss": "路邊停車名單", "fortune88": "台灣聯通名單"}.get(which, "黑名單車牌")
            fname = f"{prefix}_{datetime.now():%Y%m%d_%H%M}.csv"
            self.send_response(200)
            self.send_header("Content-Type", "text/csv; charset=utf-8")
            self.send_header("Content-Disposition", f"attachment; filename*=UTF-8''{quote(fname)}")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)
            return

        if parsed.path == "/api/update/check":
            from updater import check_update
            self._send_json(check_update())
            return

        self.send_error(404)

    def do_POST(self):
        parsed = urlparse(self.path)
        length = int(self.headers.get("Content-Length", "0") or 0)
        raw = self.rfile.read(length) if length > 0 else b""

        if parsed.path == "/api/plates/import":
            raw_name = unquote(self.headers.get("X-Filename", "pasted.txt"))
            self._send_json(controller.import_plates(
                raw_name, raw, self.headers.get("X-Target", "both"), self.headers.get("X-Mode", "add")))
            return

        if parsed.path == "/api/plates/reset":
            self._send_json(controller.reset_plate_lists(self.headers.get("X-Target", "")))
            return

        if parsed.path == "/api/plates/undo":
            self._send_json(controller.undo_plate_lists())
            return

        if parsed.path == "/api/import-dbf":
            raw_name = unquote(self.headers.get("X-Filename", "CAR2.DBF"))
            self._send_json(controller.import_dbf_bytes(raw_name, raw))
            return

        try:
            body = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception:
            body = {}

        if parsed.path == "/api/plates/cross-import":
            src = body.get("from", "")
            dst = body.get("to", "")
            from plate_reader import load_pool, TARGETS
            if src not in TARGETS or dst not in TARGETS or src == dst:
                self._send_json({"ok": False, "error": "來源或目標不對"})
                return
            try:
                plates = load_pool(controller._active_dbf(), src)
            except Exception as e:
                self._send_json({"ok": False, "error": f"讀取 {src} 名單失敗：{e}"})
                return
            if not plates:
                self._send_json({"ok": False, "error": f"{src} 名單是空的，沒有車牌可以匯入"})
                return
            res = controller.import_plates("cross-import.txt", "\n".join(plates).encode("utf-8"), target=dst, mode="add")
            self._send_json(res)
            return

        if parsed.path == "/api/start":
            t = body.get("target", "")
            if t == "parkboss":
                self._send_json(controller.start_parkboss())
            elif t == "fortune88":
                self._send_json(controller.start_fortune88())
            elif t == "luckyparking":
                self._send_json(controller.start_luckyparking())
            elif t == "govparking":
                self._send_json(controller.start_govparking())
            else:
                self._send_json(controller.start(body))
            return

        if parsed.path == "/api/stop":
            self._send_json(controller.stop(body.get("target", "all")))
            return

        if parsed.path == "/api/quota":
            self._send_json(controller.update_quota(body))
            return

        if parsed.path == "/api/machine":
            self._send_json(controller.update_machine_settings(body))
            return

        if parsed.path == "/api/trim-ram":
            self._send_json(controller.trim_ram_now())
            return

        if parsed.path == "/api/shutdown":
            controller.stop()
            if controller.ui_proc is not None:
                try:
                    controller.ui_proc.terminate()
                except Exception:
                    pass
            self._send_json({"ok": True})
            threading.Timer(0.3, lambda: os._exit(0)).start()
            return

        if parsed.path == "/api/open-csv":
            if STABILITY_CSV.exists() and os.name == "nt":
                os.startfile(str(STABILITY_CSV))
            elif STABILITY_CSV.parent.exists() and os.name == "nt":
                os.startfile(str(STABILITY_CSV.parent))
            self._send_json({"ok": True})
            return

        if parsed.path == "/api/update/install":
            from updater import apply_update
            res = apply_update(body.get("download_url", ""))
            self._send_json(res)
            if res.get("ok"):
                controller.stop()
                threading.Timer(1.2, lambda: os._exit(0)).start()
            return

        self.send_error(404)


def _shutdown_existing_instance(port: int = 8765):
    """若舊版面板仍在背景佔用同端口，先優雅通知其關閉並清理舊 UI 視窗，確保每次點擊客戶端都開啟最新版。"""
    import urllib.request
    try:
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/shutdown",
            data=b"{}",
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        urllib.request.urlopen(req, timeout=1.5).read()
        time.sleep(0.8)
    except Exception:
        pass
    try:
        from batch_processor import kill_own_chrome
        kill_own_chrome("pkm_ui_app_profile")
    except Exception:
        # batch_processor 無法載入時，直接用 taskkill 清殘留 Chrome
        if os.name == "nt":
            try:
                subprocess.run(
                    ["taskkill", "/F", "/FI", "IMAGENAME eq chrome.exe", "/FI", "WINDOWTITLE eq *pkm_ui_app_profile*"],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5,
                    creationflags=subprocess.CREATE_NO_WINDOW,
                )
            except Exception:
                pass
    # 清掉 Chrome profile 的 singleton lock，避免 Chrome 認為「已經有人在用這個 profile」而秒退
    ui_lock = Path(tempfile.gettempdir()) / "pkm_ui_app_profile" / "SingletonLock"
    try:
        ui_lock.unlink(missing_ok=True)
    except Exception:
        pass


def main():
    if "--replace" in sys.argv:
        _shutdown_existing_instance(8765)
    port = _find_port(8765)
    url = f"http://127.0.0.1:{port}"
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print(f"==================================================")
    print(f"  黑名單車輛停車監控系統 — 客戶端控制中心")
    print(f"  網址: {url}")
    print(f"  (請保持此視窗開啟，關閉將同時停止伺服器)")
    print(f"==================================================", flush=True)

    atexit.register(controller.stop)
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, lambda *_: (controller.stop(), os._exit(0)))
        except Exception:
            pass

    # 自動開啟網頁（支援 Win7 32/64 位元 Chrome 與 Edge App 模式，精準偵測視窗關閉）
    def _open_ui():
        time.sleep(0.4)
        try:
            from batch_processor import find_browser_exe
            found_exe = find_browser_exe()
        except Exception:
            found_exe = ""
        chrome_paths = [
            found_exe,
            r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
            os.path.expandvars(r"%LOCALAPPDATA%\Google\Chrome\Application\chrome.exe"),
        ]
        ui_profile = os.path.join(tempfile.gettempdir(), "pkm_ui_app_profile")
        for cp in chrome_paths:
            if os.path.exists(cp):
                try:
                    t0 = time.time()
                    ui_proc = subprocess.Popen([
                        cp,
                        f"--app={url}",
                        f"--user-data-dir={ui_profile}",
                        "--window-size=1260,840",
                        "--no-first-run",
                        "--no-default-browser-check",
                    ])
                    controller.ui_proc = ui_proc
                    # 監聽 App 視窗：一旦使用者按下右上角 ✕ 關閉，立刻清掉全部 20 個背景 Chrome 並結束伺服器
                    ui_proc.wait()
                    # Chrome 秒退（< 5 秒）通常是 profile 被鎖或已有同 profile 的 Chrome 在跑，
                    # 這時不應該殺伺服器，改用預設瀏覽器開網頁
                    if time.time() - t0 < 5.0:
                        break
                    controller.stop()
                    server.shutdown()
                    os._exit(0)
                except Exception:
                    break
        webbrowser.open(url)

    threading.Thread(target=_open_ui, daemon=True).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        controller.stop()
        server.server_close()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        import traceback
        log_dir = Path(__file__).parent / "logs"
        log_dir.mkdir(exist_ok=True)
        crash_file = log_dir / "crash.log"
        with crash_file.open("a", encoding="utf-8") as f:
            f.write(f"\n{'='*60}\n")
            f.write(f"crash at {datetime.now():%Y-%m-%d %H:%M:%S}\n")
            traceback.print_exc(file=f)
        raise
