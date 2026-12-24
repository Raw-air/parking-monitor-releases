"""
黑名單車牌 DBF 讀取模組
純 Python 解析 dBASE III 格式（Big5 編碼），不依賴第三方 DBF 套件。
"""

from __future__ import annotations

import json
import os
import re
import struct
import threading
import logging
from datetime import datetime, timedelta
from pathlib import Path

logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).resolve().parent
# 舊版（兩個平台共用一份）匯入的車牌；新版第一次啟動時會沿用，之後改存 plate_lists.json
IMPORTED_FILE = BASE_DIR / "imported_plates.json"
# 剛匯入、還沒查過的車牌：下一輪排在最前面先查
PRIORITY_FILE = BASE_DIR / "logs" / "priority_plates.json"

def _find_default_dbf() -> Path:
    """自動由近到遠搜尋本資料夾與上層資料夾中的 CAR2.DBF 或最新 .DBF（支援客戶端獨立資料夾與開發目錄）。"""
    here = Path(__file__).resolve().parent
    search_dirs = [here]
    cur = here
    for _ in range(3):
        if cur.parent != cur:
            cur = cur.parent
            search_dirs.append(cur)

    for folder in search_dirs:
        preferred = folder / "CAR2.DBF"
        if preferred.exists():
            return preferred

    for folder in search_dirs:
        try:
            candidates = sorted(
                (p for p in folder.iterdir() if p.is_file() and p.suffix.lower() == ".dbf"),
                key=lambda p: p.stat().st_mtime,
                reverse=True,
            )
            if candidates:
                return candidates[0]
        except OSError:
            continue

    return here / "CAR2.DBF"


DEFAULT_DBF = _find_default_dbf()


def _parse_header(data: bytes) -> dict:
    """解析 DBF 檔頭，回傳基本資訊與欄位描述。"""
    version = data[0]
    yy, mm, dd = data[1], data[2], data[3]
    last_update = f"{1900 + yy:04d}-{mm:02d}-{dd:02d}"
    num_records = struct.unpack_from("<I", data, 4)[0]
    header_size = struct.unpack_from("<H", data, 8)[0]
    record_size = struct.unpack_from("<H", data, 10)[0]

    # 每個欄位描述 32 bytes，檔頭含 32-byte 主標頭 + 1-byte 終結符
    num_fields = (header_size - 32 - 1) // 32
    fields = []
    for i in range(num_fields):
        offset = 32 + i * 32
        raw_name = data[offset:offset + 11]
        name = raw_name.split(b"\x00", 1)[0].decode("ascii")
        ftype = chr(data[offset + 11])
        flen = data[offset + 16]
        fields.append({"name": name, "type": ftype, "length": flen})

    return {
        "version": version,
        "last_update": last_update,
        "num_records": num_records,
        "header_size": header_size,
        "record_size": record_size,
        "num_fields": num_fields,
        "fields": fields,
    }


def dbf_info(path: str | Path = DEFAULT_DBF) -> dict:
    """回傳 DBF 檔案基本資訊（記錄數、欄位數、最後更新等）。"""
    path = Path(path)
    with open(path, "rb") as f:
        header_data = f.read(4096)  # 足夠涵蓋大多數 DBF 檔頭

    info = _parse_header(header_data)
    return {
        "path": str(path),
        "last_update": info["last_update"],
        "num_records": info["num_records"],
        "num_fields": info["num_fields"],
        "header_size": info["header_size"],
        "record_size": info["record_size"],
        "fields": [
            f"{f['name']} ({f['type']}, {f['length']})" for f in info["fields"]
        ],
    }


# 依 (檔案絕對路徑, 修改時間 ns, 檔案大小) 快取去重後車牌，檔案有更新時自動失效重讀
_DBF_CACHE: dict[str, tuple[tuple[int, int], tuple[str, ...]]] = {}


def load_plates_from_dbf(path: str | Path = DEFAULT_DBF) -> list[str]:
    """讀取 DBF 並回傳清洗、去重後的黑名單車牌清單（支援自動快取，避免每輪重複 I/O 解碼）。"""
    path = Path(path)
    cache_key = str(path.resolve())
    try:
        st = path.stat()
        sig = (st.st_mtime_ns, st.st_size)
    except OSError:
        sig = None

    if sig is not None:
        cached = _DBF_CACHE.get(cache_key)
        if cached is not None and cached[0] == sig:
            return list(cached[1])

    logger.info("讀取 DBF: %s", path)

    with open(path, "rb") as f:
        data = f.read()

    info = _parse_header(data)
    header_size = info["header_size"]
    record_size = info["record_size"]
    num_records = info["num_records"]

    # 找出 CARNO 欄位的偏移與長度
    carno_offset = 1  # 第 1 byte 是 deletion flag
    carno_length = 0
    for field in info["fields"]:
        if field["name"] == "CARNO":
            carno_length = field["length"]
            break
        carno_offset += field["length"]

    if carno_length == 0:
        raise ValueError("DBF 中找不到 CARNO 欄位")

    seen: set[str] = set()
    plates: list[str] = []
    skipped_deleted = 0
    skipped_empty = 0
    skipped_dup = 0
    fixed_dash = 0

    for i in range(num_records):
        rec_start = header_size + i * record_size
        deletion_flag = data[rec_start:rec_start + 1]

        # 跳過已刪除記錄
        if deletion_flag == b"*":
            skipped_deleted += 1
            continue

        raw = data[rec_start + carno_offset:rec_start + carno_offset + carno_length]
        try:
            plate = raw.decode("big5", errors="replace").strip()
        except Exception:
            plate = raw.decode("latin-1", errors="replace").strip()

        # 跳過空車牌
        if not plate:
            skipped_empty += 1
            continue

        # 修正雙破折號
        if "--" in plate:
            plate = plate.replace("--", "-")
            fixed_dash += 1

        # 去重：以去掉破折號的大寫為 key
        norm = plate.upper().replace("-", "")
        if norm in seen:
            skipped_dup += 1
            continue
        seen.add(norm)
        plates.append(plate)

    if sig is not None:
        _DBF_CACHE[cache_key] = (sig, tuple(plates))

    logger.info(
        "載入完成: %d 筆（跳過 deleted=%d, empty=%d, dup=%d, 修正雙破折號=%d）",
        len(plates), skipped_deleted, skipped_empty, skipped_dup, fixed_dash,
    )
    return plates


def sample_plates(
    count: int | None = None,
    path: str | Path = DEFAULT_DBF,
    seed: int | None = None,
) -> list[str]:
    """從 DBF 載入車牌，可選隨機抽取指定筆數。

    Args:
        count: 要抽取的筆數，None 或 0 表示全部。
        path: DBF 檔案路徑。
        seed: 亂數種子，None = 每次不同。

    Returns:
        車牌清單（已隨機打散）。
    """
    import random as _rng

    all_plates = load_plates_from_dbf(path)
    total = len(all_plates)

    if count and 0 < count < total:
        rng = _rng.Random(seed)
        sampled = rng.sample(all_plates, count)
        logger.info("從 %d 筆中隨機抽取 %d 筆", total, count)
        return sampled

    # 全部使用，但打散順序避免被偵測到固定模式
    rng = _rng.Random(seed)
    shuffled = list(all_plates)
    rng.shuffle(shuffled)
    logger.info("使用全部 %d 筆（已隨機打散順序）", total)
    return shuffled


# 至少一個數字和一個英文字母，避免把 Excel 裡的年份、金額、序號誤當車牌
_PLATE_RE = re.compile(r"^(?=.*\d)(?=.*[A-Z])(?:[A-Z0-9]{2,4}-[A-Z0-9]{2,4}|[A-Z0-9]{4,8})$")
_TOKEN_SPLIT = re.compile(r"[\s,;，；、|\"']+")


def plate_key(plate: str) -> str:
    return plate.upper().replace("-", "").replace(" ", "")


def normalize_plate(raw) -> str | None:
    """把使用者輸入的車牌整理成 ABC-1234 格式；不像車牌就回傳 None。"""
    s = str(raw or "").strip().upper().replace(" ", "")
    s = s.replace("－", "-").replace("—", "-").replace("_", "-")
    while "--" in s:
        s = s.replace("--", "-")
    s = s.strip("-")
    if not _PLATE_RE.match(s):
        return None
    if "-" not in s:
        # 只有一個「英文↔數字」交界時補上破折號（ABC1234 → ABC-1234、1234AB → 1234-AB）
        cuts = [i for i in range(1, len(s)) if s[i - 1].isdigit() != s[i].isdigit()]
        if len(cuts) == 1:
            s = s[:cuts[0]] + "-" + s[cuts[0]:]
    return s


_MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")
_MONTH_YEAR_FMT = 17  # Excel 內建的「mmm-yy」日期格式


def _plate_from_month_date(serial: float, date1904: bool = False) -> str | None:
    """Excel 會把 APR-2822 這種車牌自動當成「2822 年 4 月」存成日期，這裡還原回車牌。"""
    try:
        d = datetime(1904, 1, 1) if date1904 else datetime(1899, 12, 30)
        d += timedelta(days=serial)
    except (OverflowError, ValueError):
        return None
    if d.day != 1 or d.hour or d.minute:
        return None
    return f"{_MONTHS[d.month - 1]}-{d.year:04d}"


def _xlsx_cell_texts(raw: bytes) -> list[str]:
    import io
    import zipfile
    from xml.etree import ElementTree as ET

    ns = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
    out: list[str] = []
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        shared: list[str] = []
        if "xl/sharedStrings.xml" in z.namelist():
            root = ET.fromstring(z.read("xl/sharedStrings.xml"))
            for si in root.iter(f"{ns}si"):
                shared.append("".join(t.text or "" for t in si.iter(f"{ns}t")))
        fmts: list[int] = []
        if "xl/styles.xml" in z.namelist():
            xfs = ET.fromstring(z.read("xl/styles.xml")).find(f"{ns}cellXfs")
            fmts = [int(x.get("numFmtId") or 0) for x in xfs] if xfs is not None else []
        date1904 = False
        if "xl/workbook.xml" in z.namelist():
            wb_pr = ET.fromstring(z.read("xl/workbook.xml")).find(f"{ns}workbookPr")
            date1904 = wb_pr is not None and wb_pr.get("date1904") in ("1", "true")
        for name in sorted(n for n in z.namelist() if n.startswith("xl/worksheets/sheet") and n.endswith(".xml")):
            root = ET.fromstring(z.read(name))
            for c in root.iter(f"{ns}c"):
                t = c.get("t")
                if t == "inlineStr":
                    out.append("".join(x.text or "" for x in c.iter(f"{ns}t")))
                    continue
                v = c.find(f"{ns}v")
                if v is None or v.text is None:
                    continue
                if t == "s":
                    idx = int(v.text)
                    if 0 <= idx < len(shared):
                        out.append(shared[idx])
                else:
                    style = int(c.get("s") or 0)
                    plate = None
                    if t in (None, "n") and style < len(fmts) and fmts[style] == _MONTH_YEAR_FMT:
                        plate = _plate_from_month_date(float(v.text), date1904)
                    out.append(plate or v.text)
    return out


_XLS_MAGIC = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"


def _ole_workbook_stream(raw: bytes) -> bytes:
    """從舊版 Office 容器（OLE2）取出 Excel 的 Workbook 資料流。"""
    END = 0xFFFFFFFA  # 大於等於這個值的都是特殊標記，不是磁區編號
    ssz = 1 << struct.unpack_from("<H", raw, 30)[0]
    msz = 1 << struct.unpack_from("<H", raw, 32)[0]
    dir_start = struct.unpack_from("<I", raw, 48)[0]
    cutoff, minifat_start = struct.unpack_from("<II", raw, 56)
    difat_next = struct.unpack_from("<I", raw, 68)[0]
    per = ssz // 4

    def sector(n: int) -> bytes:
        return raw[(n + 1) * ssz:(n + 2) * ssz]

    def ints(b: bytes) -> list[int]:
        return list(struct.unpack(f"<{len(b) // 4}I", b[:len(b) // 4 * 4]))

    difat = list(struct.unpack_from("<109I", raw, 76))
    visited: set[int] = set()
    while difat_next < END and difat_next not in visited:
        visited.add(difat_next)
        vals = ints(sector(difat_next))
        if len(vals) < per:
            break
        difat += vals[:per - 1]
        difat_next = vals[per - 1]
    fat: list[int] = []
    for n in difat:
        if n < END:
            fat += ints(sector(n))

    def chain(start: int, table: list[int], read) -> bytes:
        out, seen, n = [], set(), start
        while n < END:
            if n in seen or n >= len(table):
                raise ValueError("Excel 檔案損壞，請用 Excel 打開後另存新檔再匯入")
            seen.add(n)
            out.append(read(n))
            n = table[n]
        return b"".join(out)

    directory = chain(dir_start, fat, sector)
    root = found = None
    for off in range(0, len(directory) - 127, 128):
        e = directory[off:off + 128]
        nlen = struct.unpack_from("<H", e, 64)[0]
        name = e[:max(0, min(nlen, 64) - 2)].decode("utf-16-le", errors="ignore").lower()
        entry = (struct.unpack_from("<I", e, 116)[0], struct.unpack_from("<I", e, 120)[0])
        if e[66] == 5:
            root = entry
        elif e[66] == 2 and name == "workbook":
            found = entry
    if found is None:
        raise ValueError("不是支援的 Excel 檔（太舊或有密碼），請用 Excel 另存成 .xlsx 再匯入")
    start, size = found
    if size >= cutoff or root is None:
        return chain(start, fat, sector)[:size]
    mini = chain(root[0], fat, sector)
    minifat = ints(chain(minifat_start, fat, sector))
    return chain(start, minifat, lambda n: mini[n * msz:(n + 1) * msz])[:size]


def _xls_sst(parts: list[bytes]) -> list[str]:
    """解析共用字串表；字串可能跨多個區塊，跨過去時新區塊開頭會多 1 byte 編碼旗標。"""
    total = struct.unpack_from("<I", parts[0], 4)[0]
    seg, pos = 0, 8

    def take(n: int) -> bytes:
        nonlocal seg, pos
        out = b""
        while n > 0:
            if pos >= len(parts[seg]):
                seg, pos = seg + 1, 0
                continue
            piece = parts[seg][pos:pos + n]
            out += piece
            pos += len(piece)
            n -= len(piece)
        return out

    strings: list[str] = []
    for _ in range(total):
        left, flags = struct.unpack("<HB", take(3))
        runs = struct.unpack("<H", take(2))[0] if flags & 8 else 0
        ext = struct.unpack("<I", take(4))[0] if flags & 4 else 0
        wide = flags & 1
        text = ""
        while left > 0:
            if pos >= len(parts[seg]):
                seg, pos = seg + 1, 0
                wide = take(1)[0] & 1
            width = 2 if wide else 1
            n = min(left, (len(parts[seg]) - pos) // width)
            if n <= 0:
                raise ValueError("Excel 檔案損壞，請用 Excel 打開後另存新檔再匯入")
            text += take(n * width).decode("utf-16-le" if wide else "latin-1", errors="replace")
            left -= n
        take(runs * 4 + ext)
        strings.append(text)
    return strings


def _xls_cell_texts(raw: bytes) -> list[str]:
    """讀舊版 Excel 97-2003 (.xls) 的文字儲存格，以及被 Excel 誤轉成日期的車牌。其他數字格不可能是車牌，略過。"""
    data = _ole_workbook_stream(raw)
    out: list[str] = []
    shared: list[str] = []
    fmts: list[int] = []
    date1904 = False

    def number(xf: int, value: float) -> None:
        if xf < len(fmts) and fmts[xf] == _MONTH_YEAR_FMT:
            plate = _plate_from_month_date(value, date1904)
            if plate:
                out.append(plate)

    def rk(b: bytes) -> float:  # Excel 的 4 byte 壓縮數字
        n = struct.unpack("<i", b)[0]
        if n & 2:
            v = float(n >> 2)
        else:
            v = struct.unpack("<d", b"\0\0\0\0" + struct.pack("<I", n & 0xFFFFFFFC))[0]
        return v / 100 if n & 1 else v

    pos = 0
    while pos + 4 <= len(data):
        rtype, size = struct.unpack_from("<HH", data, pos)
        body = data[pos + 4:pos + 4 + size]
        pos += 4 + size
        if rtype == 0x2F:
            raise ValueError("這個 Excel 有設密碼，請先取消密碼再匯入")
        if rtype == 0xFC:  # 共用字串表，後面可能接續好幾段
            parts = [body]
            while pos + 4 <= len(data) and struct.unpack_from("<H", data, pos)[0] == 0x3C:
                size = struct.unpack_from("<H", data, pos + 2)[0]
                parts.append(data[pos + 4:pos + 4 + size])
                pos += 4 + size
            shared = _xls_sst(parts)
        elif rtype == 0xFD and size >= 10:  # 儲存格 → 共用字串編號
            idx = struct.unpack_from("<I", body, 6)[0]
            if idx < len(shared):
                out.append(shared[idx])
        elif rtype == 0x22 and size >= 2:
            date1904 = body[0] == 1
        elif rtype == 0xE0 and size >= 4:  # 儲存格樣式 → 顯示格式
            fmts.append(struct.unpack_from("<H", body, 2)[0])
        elif rtype == 0x203 and size >= 14:
            number(struct.unpack_from("<H", body, 4)[0], struct.unpack_from("<d", body, 6)[0])
        elif rtype == 0x27E and size >= 10:
            number(struct.unpack_from("<H", body, 4)[0], rk(body[6:10]))
        elif rtype == 0xBD:  # 同一列連續多個數字
            for at in range(4, size - 7, 6):
                number(struct.unpack_from("<H", body, at)[0], rk(body[at + 2:at + 6]))
        elif rtype in (0x204, 0xD6, 0x207):  # 直接寫在格子裡的文字／公式算出來的文字
            at = 0 if rtype == 0x207 else 6
            if size >= at + 3:
                n, flags = struct.unpack_from("<HB", body, at)
                wide = flags & 1
                out.append(body[at + 3:at + 3 + n * (2 if wide else 1)]
                           .decode("utf-16-le" if wide else "latin-1", errors="replace"))
    return out


def extract_plates_from_upload(filename: str, raw: bytes) -> list[str]:
    """從使用者上傳的 Excel(.xls/.xlsx) / CSV / TXT / DBF 或貼上的文字裡抓出車牌（去重、保留順序）。"""
    suffix = Path(filename or "").suffix.lower()
    tokens: list[str] = []
    # Excel 看檔案內容判斷新舊格式，副檔名被改過也讀得到
    is_xls = raw.startswith(_XLS_MAGIC)
    if is_xls or suffix == ".xlsx" or (suffix == ".xls" and raw.startswith(b"PK")):
        for cell in (_xls_cell_texts(raw) if is_xls else _xlsx_cell_texts(raw)):
            tokens.extend(_TOKEN_SPLIT.split(cell))
    elif suffix == ".dbf":
        import tempfile
        fd, tmp = tempfile.mkstemp(suffix=".dbf", prefix="pkm_add_")
        os.close(fd)
        try:
            Path(tmp).write_bytes(raw)
            tokens = load_plates_from_dbf(tmp)
        finally:
            try:
                os.unlink(tmp)
            except OSError:
                pass
    else:
        text = None
        for enc in ("utf-8-sig", "big5", "cp950"):
            try:
                text = raw.decode(enc)
                break
            except UnicodeDecodeError:
                continue
        if text is None:
            text = raw.decode("utf-8", errors="ignore")
        tokens = _TOKEN_SPLIT.split(text)

    seen: set[str] = set()
    plates: list[str] = []
    for tok in tokens:
        p = normalize_plate(tok)
        if p and plate_key(p) not in seen:
            seen.add(plate_key(p))
            plates.append(p)
    return plates


def _atomic_write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, path)


def _read_json(path: Path, default):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default


# 每個平台各自一份名單；use_dbf=False 代表已經用匯入的車牌「取代」原始 DBF
# 台灣聯通只查少量指定車牌，名單預設是空的、不帶入 DBF
TARGETS = ("utaggo", "parkboss", "fortune88", "dodohome")
_EMPTY_BY_DEFAULT = ("fortune88", "dodohome")
F88_MAX_PLATES = 40  # 台灣聯通名單上限：每場站逐筆查，太多台 30 分鐘跑不完
DDH_MAX_PLATES = 40  # 嘟嘟房名單上限
LISTS_FILE = BASE_DIR / "plate_lists.json"
LISTS_PREV_FILE = BASE_DIR / "plate_lists.prev.json"   # 上一步的名單，給「復原」用
_LISTS_LOCK = threading.Lock()


def _load_lists() -> dict:
    """{utaggo: {use_dbf, plates:[{plate, added}]}, parkboss: {...}}。還沒分開過就沿用舊的共用名單。"""
    d = _read_json(LISTS_FILE, {})
    out = {}
    for t in TARGETS:
        one = d.get(t) if isinstance(d, dict) else None
        if not isinstance(one, dict):
            if t in _EMPTY_BY_DEFAULT:
                one = {"use_dbf": False, "plates": []}
            else:
                one = {"use_dbf": True, "plates": _read_json(IMPORTED_FILE, {}).get("plates", [])}
        out[t] = {
            "use_dbf": bool(one.get("use_dbf", True)),
            "plates": [x for x in one.get("plates", []) if isinstance(x, dict) and x.get("plate")],
        }
    return out


def _save_lists(old: dict, new: dict) -> None:
    _atomic_write_json(LISTS_PREV_FILE, old)
    _atomic_write_json(LISTS_FILE, new)


def _build_pool(one: dict, path: str | Path) -> list[str]:
    plates: list[str] = []
    if one["use_dbf"]:
        try:
            plates = load_plates_from_dbf(path)
        except (OSError, ValueError) as e:
            logger.warning("讀取 DBF 失敗（%s），只用匯入的車牌", e)
    seen = {plate_key(p) for p in plates}
    for item in one["plates"]:
        k = plate_key(item["plate"])
        if k not in seen:
            seen.add(k)
            plates.append(item["plate"])
    return plates


def load_imported(target: str = "utaggo") -> list[dict]:
    """[{plate, added}]，網頁匯入到這個平台名單的車牌。"""
    return _load_lists()[target]["plates"]


def load_pool(path: str | Path = DEFAULT_DBF, target: str = "utaggo") -> list[str]:
    """這個平台的完整名單 = DBF 車牌（沒被取代的話）+ 網頁匯入的車牌（去重）。"""
    return _build_pool(_load_lists()[target], path)


def lists_summary(dbf_path: str | Path = DEFAULT_DBF) -> dict:
    """每個平台名單幾筆、是不是已經取代掉原始 DBF。"""
    lists = _load_lists()
    return {t: {"total": len(_build_pool(one, dbf_path)), "imported": len(one["plates"]),
                "replaced": not one["use_dbf"]} for t, one in lists.items()}


def _sync_priority(old_pool: list[str], new_pool: list[str]) -> None:
    """uTagGo 名單變動後：新出現的排優先，已經不在名單裡的從優先清單拿掉。"""
    old_keys = {plate_key(p) for p in old_pool}
    new_keys = {plate_key(p) for p in new_pool}
    _atomic_write_json(PRIORITY_FILE, {"plates": [p for p in load_priority() if plate_key(p) in new_keys]})
    add_priority([p for p in new_pool if plate_key(p) not in old_keys])


def import_to_lists(new_plates: list[str], targets, replace: bool = False,
                    dbf_path: str | Path = DEFAULT_DBF) -> dict:
    """把車牌加進（或整份取代）指定平台的名單。回傳每個平台新增／重複／移除幾筆。"""
    now = datetime.now().strftime("%Y-%m-%d %H:%M")
    if not new_plates:
        raise ValueError("沒有車牌可以匯入")
    res: dict[str, dict] = {}
    with _LISTS_LOCK:
        old = _load_lists()
        new = dict(old)
        for t in targets:
            before = _build_pool(old[t], dbf_path)
            before_keys = {plate_key(p) for p in before}
            added = [p for p in new_plates if plate_key(p) not in before_keys]
            if replace:
                new[t] = {"use_dbf": False, "plates": [{"plate": p, "added": now} for p in new_plates]}
            else:
                new[t] = {"use_dbf": old[t]["use_dbf"],
                          "plates": old[t]["plates"] + [{"plate": p, "added": now} for p in added]}
            after = _build_pool(new[t], dbf_path)
            if t == "dodohome" and len(after) > DDH_MAX_PLATES:
                raise ValueError(
                    f"嘟嘟房名單上限 {DDH_MAX_PLATES} 筆（目前匯入後會變成 {len(after)} 筆）。"
                )
            if t == "fortune88" and len(after) > F88_MAX_PLATES:
                raise ValueError(
                    f"台灣聯通名單上限 {F88_MAX_PLATES} 筆（目前匯入後會變成 {len(after)} 筆）。"
                    f"每台車要查 396 個停車場，太多台 30 分鐘跑不完。"
                )
            res[t] = {"added": len(added), "duplicate": len(new_plates) - len(added),
                      "removed": len(before) + len(added) - len(after), "total": len(after)}
            if t == "utaggo":
                ut_change = (before, after)
        if new != old:
            _save_lists(old, new)
            if "utaggo" in res:
                _sync_priority(*ut_change)
    return res


def reset_lists(targets, dbf_path: str | Path = DEFAULT_DBF) -> None:
    """指定平台回到原始 DBF 名單（拿掉所有網頁匯入的車牌）；預設空名單的平台則是清空。"""
    with _LISTS_LOCK:
        old = _load_lists()
        new = dict(old)
        for t in targets:
            if t in _EMPTY_BY_DEFAULT:
                new[t] = {"use_dbf": False, "plates": []}
                continue
            new[t] = {"use_dbf": True, "plates": []}
            if not _build_pool(new[t], dbf_path):
                raise ValueError("這台電腦沒有原始 DBF 名單，不能還原")
        if new != old:
            _save_lists(old, new)
            _sync_priority(_build_pool(old["utaggo"], dbf_path), _build_pool(new["utaggo"], dbf_path))


def undo_lists(dbf_path: str | Path = DEFAULT_DBF) -> bool:
    """復原上一次匯入／取代／還原。再按一次就是取消復原。"""
    with _LISTS_LOCK:
        prev = _read_json(LISTS_PREV_FILE, None)
        if not isinstance(prev, dict) or not all(t in prev for t in ("utaggo", "parkboss") if t in prev):
            return False
        old = _load_lists()
        # 舊版留下的上一步沒有台灣聯通 / 嘟嘟房名單：沿用現在的，不要被清掉
        prev = {**old, **prev}
        _save_lists(old, prev)
        _sync_priority(_build_pool(old["utaggo"], dbf_path), _build_pool(prev["utaggo"], dbf_path))
        return True


def load_priority() -> list[str]:
    return [p for p in _read_json(PRIORITY_FILE, {}).get("plates", []) if p]


def add_priority(plates: list[str]) -> None:
    cur = load_priority()
    keys = {plate_key(p) for p in cur}
    cur += [p for p in plates if plate_key(p) not in keys]
    _atomic_write_json(PRIORITY_FILE, {"plates": cur})


def remove_priority(done_plates) -> None:
    done = {plate_key(p) for p in done_plates}
    if not done:
        return
    cur = load_priority()
    left = [p for p in cur if plate_key(p) not in done]
    if len(left) != len(cur):
        _atomic_write_json(PRIORITY_FILE, {"plates": left})


def sample_with_priority(count: int | None, path: str | Path = DEFAULT_DBF) -> tuple[list[str], int]:
    """抽本輪要查的車牌：優先車牌排最前面，剩下名額從完整黑名單隨機抽。回傳 (車牌, 優先筆數)。"""
    import random as _rng

    pool = load_pool(path)
    pool_keys = {plate_key(p) for p in pool}
    prio = [p for p in load_priority() if plate_key(p) in pool_keys]
    if count and count > 0:
        prio = prio[:count]
    prio_keys = {plate_key(p) for p in prio}
    rest = [p for p in pool if plate_key(p) not in prio_keys]
    _rng.shuffle(rest)
    if count and count > 0:
        rest = rest[:max(0, count - len(prio))]
    return prio + rest, len(prio)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    path = DEFAULT_DBF
    print(f"=== DBF 檔案資訊 ===")
    info = dbf_info(path)
    print(f"路徑: {info['path']}")
    print(f"最後更新: {info['last_update']}")
    print(f"記錄數: {info['num_records']:,}")
    print(f"欄位數: {info['num_fields']}")
    print(f"Header: {info['header_size']} bytes, Record: {info['record_size']} bytes")
    print(f"\n欄位列表:")
    for f in info["fields"]:
        print(f"  {f}")

    print(f"\n=== 車牌載入 ===")
    plates = load_plates_from_dbf(path)
    print(f"去重後車牌數: {len(plates):,}")
    print(f"\n前 10 筆: {plates[:10]}")
    print(f"末 10 筆: {plates[-10:]}")
