"""
Fortune88 台灣聯通停車場查詢模組

API 端點：https://webpay.fortune88.com.tw/PayFromCloud/SelectorSearchCarByField
純 JSON、直接 httpx 呼叫，不需瀏覽器。

整合用途：
  查詢黑名單車牌是否停在台灣聯通旗下 300+ 停車場中任何一個。
  每 30 分鐘針對路邊停車名單（約 40 筆）掃描全台停車場。
"""

from __future__ import annotations

import asyncio
import csv
import json
import logging
import re
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import httpx

logger = logging.getLogger(__name__)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

BASE_URL = "https://webpay.fortune88.com.tw"
SEARCH_URL = f"{BASE_URL}/PayFromCloud/SelectorSearchCarByField"
_HOST = "webpay.fortune88.com.tw"

# DNS 解析快取：首次成功解析後記住 IP，DNS 失敗時自動切換到 IP 直連模式
_DNS_CACHE: dict[str, str] = {}
_DNS_DIRECT_MODE = False

# 台灣聯通旗下所有停車場代碼與名稱（從首頁 HTML <select> 擷取）
FIELDS: list[tuple[str, str]] = [
    ("J009", "林森場"), ("3281", "經國場"), ("3364", "華山場"),
    ("3365", "大東場"), ("3366", "豐原建成場"), ("3345", "台中福林場"),
    ("3259", "宜蘭礁溪場"), ("3358", "大同場"), ("3360", "台中文心場"),
    ("3368", "林口福朋場"), ("3204", "台中青海場"), ("3087", "誠品場"),
    ("3091", "仁愛場"), ("3372", "復有場"), ("3094", "敦南場"),
    ("3255", "松山慈惠堂場"), ("3376", "中壢九和場"), ("9023", "員林震天宮場"),
    ("3236", "敦北場"), ("3082", "南京場"), ("3381", "建安場"),
    ("3382", "元信場"), ("3383", "仁義場"), ("3385", "東明場"),
    ("3384", "墾丁場"), ("3291", "新竹公道五場"), ("3146", "勤美誠品場"),
    ("3386", "中原場"), ("3387", "內科場"), ("3388", "港墘場"),
    ("3389", "集賢場"), ("3390", "首都場"), ("3391", "桃園五福場"),
    ("3093", "福安場"), ("3392", "台中惠來場"), ("3393", "台中大觀場1"),
    ("3202", "市府轉運站場"), ("3395", "大華場"), ("3163", "新生場"),
    ("3131", "介壽場"), ("3002", "長春場"), ("3398", "新店中央場"),
    ("3397", "土城中州場"), ("3399", "台南崇明場"), ("3394", "文化七場"),
    ("3262", "士林官邸場"), ("3258", "臺北文創場"), ("3113", "重陽場"),
    ("3275", "日月潭中興場"), ("3132", "里昂場"), ("3171", "文成場"),
    ("3401", "台中工一場"), ("9024", "員林三民場"), ("3261", "光華商場"),
    ("3115", "中壢長春場"), ("3403", "龜山興華場"), ("3330", "北大場"),
    ("3159", "安康場"), ("3406", "中壢廣州場"), ("3407", "七條通場"),
    ("3408", "台中市政場"), ("3257", "南投草屯場"), ("3335", "廣豐新天地場"),
    ("3409", "台中神岡場"), ("3410", "高雄七賢場"), ("3411", "竹北光明場"),
    ("3412", "新湖三場"), ("3108", "誠品信義場"), ("3133", "三峽場"),
    ("3413", "新店安光場"), ("3197", "中誠場"), ("3270", "松高場"),
    ("3114", "桃園國際場"), ("3414", "五工場"), ("3405", "台中水湳場"),
    ("9017", "台中福雅場"), ("3195", "中莊場"), ("3003", "台灣聯通總公司"),
    ("3417", "舊土城莊園場"), ("3416", "誠品板橋場"), ("3222", "徐匯廣場"),
    ("3418", "潭美場"), ("3419", "台中大墩場"), ("3110", "台南民生場"),
    ("3117", "龍潭場"), ("3311", "淡大場"), ("3256", "關渡場"),
    ("3370", "南投竹山場"), ("3421", "中壢金峰場"), ("3422", "潭子勝利場"),
    ("3420", "秀峰場"), ("3301", "中壢新街場"), ("3116", "大湳場"),
    ("3282", "台中大新場"), ("3238", "台中大昌場"), ("3423", "台南德安場"),
    ("3203", "桃園復興場"), ("3296", "山仔頂場"), ("3237", "大有場"),
    ("3263", "四川路場"), ("3264", "江子翠場"), ("3284", "府中場"),
    ("3305", "台中大里場"), ("3127", "松江場"), ("3426", "台南大德場"),
    ("3427", "桃園龍安場"), ("3198", "台中大忠場"), ("3286", "台南裕農場"),
    ("3313", "嘉義嘉南場"), ("3314", "嘉義嘉東場"), ("9029", "高雄頂豐場"),
    ("3362", "后里文明場"), ("3424", "南投半山夢工場"), ("3428", "新竹光復場"),
    ("3429", "斗六鎮南場"), ("3084", "衡陽場"), ("3290", "宜蘭健康場"),
    ("3363", "力行場"), ("3252", "龜山場"), ("3431", "台中逢甲星場"),
    ("3158", "博仁醫院場"), ("3430", "中壢中北場"), ("3432", "中壢桂林場"),
    ("3433", "雲林斗南場"), ("3240", "彰化永樂場"), ("3208", "晶華場"),
    ("3435", "建國場"), ("9025", "員林員生場"), ("3436", "三重神農場"),
    ("3338", "雲林虎尾場"), ("3434", "橋和場"), ("3500", "台中草悟廣場"),
    ("3438", "台南西門場"), ("3501", "車路頭場"), ("3503", "彰化和美場"),
    ("3294", "台中逢甲場"), ("4002", "台中福星場"), ("3504", "中壢富台場"),
    ("3505", "台南隋唐場"), ("3509", "竹北嘉豐場"), ("3325", "華江場"),
    ("3439", "桃園六福場"), ("9026", "員林龍富場"), ("3506", "高雄六合場"),
    ("3502", "康寧場"), ("3168", "高雄大順場"), ("9020", "台中昌平場"),
    ("3510", "花蓮瑞穗場"), ("3511", "社后場"), ("3512", "高雄壽華場"),
    ("8001", "統領場"), ("3513", "永科停二場"), ("3145", "行天宮場"),
    ("3269", "土城中一場"), ("3508", "桃園大溪場"), ("3515", "台南文賢場"),
    ("3516", "花蓮鳳林場"), ("3517", "日月潭伊達邵場"), ("3518", "伊達邵遊客中心場"),
    ("3519", "宜蘭綠九市場"), ("9021", "台中崇德11場"), ("3396", "台中崇美場"),
    ("9031", "台南官田場"), ("3523", "高雄林園場"), ("3514", "永康中正場"),
    ("3437", "五股芳洲場"), ("3526", "桃園國軍總院場"), ("3527", "台中土庫場"),
    ("3528", "昆陽場"), ("3520", "台南虎尾寮場"), ("3336", "汐止福德場"),
    ("3524", "中壢甘肅場"), ("3266", "大松江場"), ("3034", "中興場"),
    ("3530", "台中全國飯店場"), ("3531", "屏東高樹場"), ("3532", "屏東民族場"),
    ("3533", "彰化二水場"), ("3529", "龍潭奉慈場"), ("3331", "高雄鼎義場"),
    ("3534", "貴陽場"), ("3052", "永一場"), ("3535", "宜蘭傳藝場"),
    ("3317", "台南安中場"), ("3536", "彰化自強場"), ("7001", "高雄總圖場"),
    ("3233", "埔里場"), ("3328", "台中米平方場"), ("3329", "台中米平方場1F"),
    ("3537", "彰化埔鹽場"), ("3538", "台南怡安場"), ("9022", "台中清泉崗場"),
    ("9030", "高雄橋頭場"), ("3309", "台南小東場"), ("3216", "台南忠義場"),
    ("3542", "中和世紀廣場"), ("3540", "楊梅三元場"), ("3545", "瑞光場"),
    ("3543", "南投草鞋墩場"), ("3120", "成功場"), ("3547", "中壢成章場"),
    ("3009", "新高場"), ("3539", "舊宗場"), ("3548", "台北慈濟醫院場"),
    ("3550", "內湖行善場"), ("3319", "台南莊敬場"), ("3356", "桃園高明場"),
    ("3346", "南門場"), ("3039", "安東場"), ("3551", "台南永明場"),
    ("3348", "台中潭子場"), ("3555", "中原一場"), ("9018", "台中五權三場"),
    ("3271", "桃園頂好場"), ("3553", "林口新寮場"), ("3546", "安美場"),
    ("3209", "慶城場"), ("3247", "大世界場"), ("3295", "台南樹林場"),
    ("3303", "台南東一場"), ("3367", "新台五場"), ("3380", "高雄同新場"),
    ("3556", "台中太平場"), ("3557", "高雄前金場"), ("3220", "仁海宮場"),
    ("3378", "中壢中和場"), ("4001", "桃園詠興場"), ("3552", "嘉義立仁場"),
    ("3031", "大千場"), ("3558", "高雄路竹場"), ("3302", "台南東和場"),
    ("3359", "昌隆場"), ("3373", "林口文林場"), ("3250", "秀山場"),
    ("3218", "中華場"), ("3020", "克強場"), ("3559", "羅東光榮場"),
    ("3560", "楊梅新農場"), ("3561", "桃園永安場"), ("3562", "台南林森場"),
    ("3242", "桃園同安場"), ("3563", "屏東崇明場"), ("3564", "台中大漁場"),
    ("3565", "台中大福場"), ("3566", "高雄大順二場"), ("3567", "高雄大社場"),
    ("3375", "桃園廣興場"), ("3254", "石潭場"), ("3083", "前瞻場"),
    ("3568", "三興場"), ("3570", "興隆場"), ("3308", "第一廣場"),
    ("3229", "阿曼TIT場"), ("3573", "八里龍形場"), ("3569", "中壢華美場"),
    ("3575", "金山場"), ("3572", "高雄英德場"), ("9028", "高雄寶三場"),
    ("3576", "瑞堤場"), ("3248", "大新竹場"), ("3577", "敬業場"),
    ("3578", "台中東山場"), ("3579", "泉州場"), ("3581", "雙和慈濟場"),
    ("3585", "中和場"), ("3580", "復源場"), ("3583", "台南文化場"),
    ("8004", "永康勝利場"), ("3582", "斗六廈門場"), ("3353", "永科停六場"),
    ("3588", "大葉高島屋場"), ("3586", "苗栗天雲場"), ("3587", "桃園中豐場"),
    ("6001", "澎湖太陽城場"), ("3591", "樂業場"), ("3589", "台中上墩場"),
    ("3590", "新林場"), ("3592", "台南仁中場"), ("3593", "土城莊園場"),
    ("3595", "台中中平場"), ("3596", "台中和順場"), ("3597", "八里公田場"),
    ("3598", "龜山興達場"), ("3599", "五谷王場"), ("3600", "埔里平等場"),
    ("3210", "醒吾場"), ("3601", "台中漢翔場"), ("3602", "桃園興豐場"),
    ("3603", "大同高中場"), ("3604", "屏東東港場"), ("3606", "台中大觀場"),
    ("3607", "汐止保安場"), ("3608", "金包里場"), ("3324", "天祥場"),
    ("3610", "高雄岡山場"), ("3611", "台南開元場"), ("3225", "晴光商圈場"),
    ("3612", "五谷好室場"), ("3613", "萬華安居A場"), ("3614", "萬華安居B場"),
    ("3615", "全球中和場"), ("3618", "延吉好室場"), ("3619", "台南赤崁場"),
    ("3616", "台中經貿九場"), ("3617", "台中崇德十八場"), ("3621", "耶魯場"),
    ("3609", "台南裕忠場"), ("3620", "城中場"), ("3622", "中壢環中場"),
    ("3623", "桃園文昌場"), ("3624", "連城場"), ("3625", "獅子林場"),
    ("3404", "新莊建中場"), ("3626", "台中昌平三場"), ("3627", "台中山西場"),
    ("3628", "新莊鴻福場"),
    # 分館 / 副碼
    ("3146-2", "勤美誠品場"), ("3258-2", "臺北文創場"), ("3511-2", "社后場"),
    ("3526-2", "桃園國軍總院場"), ("3526-3", "桃園國軍總院場"),
    ("3535-2", "宜蘭傳藝場"), ("7001-2", "高雄總圖場"), ("3248-2", "大新竹場"),
    ("3588-2", "大葉高島屋場"), ("3588-3", "大葉高島屋場"),
    ("6001-2", "澎湖太陽城場"), ("3631", "建國花市場"),
    # 特約 / 外部合作停車場
    ("1001", "公司本部"), ("1102", "宏陽停車場"), ("1100", "波力停車場"),
    ("0001", "大北新"), ("1103", "九號咖啡外澳館"),
    ("TP531", "新莊國民中學地下停車場"), ("TP530", "師大停車場"),
    ("TP534", "永康公園地下停車場"), ("1104", "靈糧山莊"),
    ("309", "福林公園地下停車場"), ("CG001", "高雄長庚停車場"),
    ("HJ002", "漢傑華夏科大站"), ("SHILIN01", "士林區公所"),
    ("22002", "門諾收費停車場"), ("SK0001", "美河市機車停車場"),
    ("1106", "廣停八停車場"), ("B0294", "中西萬昌街營業所"),
    ("AP001", "新竹高鐵(五都停車場)"), ("UNCH0001", "永和保平停車場"),
    ("1108", "惠亭停車場文心站"), ("SJH001", "聖功醫院"),
    ("SK0003", "台大尊賢停車場"), ("1109", "車P信義街站"),
    ("HR0001", "長發站"), ("B034201", "萬壽棒球場營業所"),
    ("B034301", "台中工學六街"), ("LF0001", "藶峰有限公司青埔營業所"),
    ("2001", "台中大甲場"), ("A048901", "鼓山裕興營業所"),
    ("SK0005", "綺麗廣場"), ("A0001", "新莊特斯拉超級充電站"),
    ("UNCH0002", "永權實業有限公司秀朗停車場"),
    ("UNCH0003", "永權實業有限公司板南停車場"),
    ("YP0001", "地下停車場"), ("YK0001", "南軟大樓"),
    ("2140", "蓬萊國小場"), ("BP0001", "BeeParking竹圍1場"),
    ("B029401", "中西萬昌街營業所"), ("22003", "門諾醫院長照中心"),
    ("B020001", "台中民龍停車場"), ("HJ008", "漢傑小巨蛋站停車場"),
    ("1110", "復興停車場"), ("1111", "光寶科技大樓"),
    ("A0559011", "和美廣停四停車場"), ("1112", "廣停七停車場"),
    ("1113", "健身工廠萬隆廠"), ("PH00017", "銀河廣場地下停車場"),
    ("PH00016", "延平路立體停車場"), ("TELEXPER002", "台新人壽大樓"),
    ("F0336", "三重極限場"), ("BH001", "兄弟大飯店停車場"),
    ("TELEXPER007", "大全聯中和店停車場"), ("TELEXPER008", "迪卡儂中和店停車場"),
    ("PH00029", "中壢銀河廣場"), ("1115", "淡水鄧公停車場"),
    ("PH00024", "國立台灣圖書館停車場"),
    ("TELEXPER006", "台北鉑萃酒店"), ("PH00023", "新竹城隍停車場"),
    ("22004", "門諾健康管理中心收費停車場"), ("TRA277", "天茶台鐵277"),
    ("WP9999", "蘆洲國小"), ("TELEXPER009", "大曜金融停車場"),
    ("711", "景華公園地下停車場"),
    ("88397977", "三福街平面停車場"), ("88397982", "景豐平面停車場"),
    ("SKA004", "吉拾停車場民生場"), ("SKA006", "吉拾停車場台南文成場"),
    ("HF0001", "前金立體停車場"), ("WP0001", "江翠國小地下停車場"),
]

# 排除明顯是測試用的停車場，避免查到垃圾資料
_SKIP_CODES = {"SM002", "TEST535", "P4W00001", "RT99999", "22999",
               "UNCH9998", "UNCH9999", "1001"}

ALL_FIELD_CODES: list[str] = [code for code, _ in FIELDS if code not in _SKIP_CODES]

_field_name_map: dict[str, str] = {code: name for code, name in FIELDS}


def field_name(code: str) -> str:
    return _field_name_map.get(code, code)


# 一次只能查一個場站：伺服器是逐場向現場系統查詢，一次送多個場站只要其中一場離線，
# 整筆請求就會卡 30 秒後回 400，其他場站的結果也一起丟失。
# 實測單場查詢中位數 0.1 秒，約 60 個場站要 10 秒左右；一台車查完全部場站約 670 秒的伺服器時間。
REQUEST_CONCURRENCY = 24   # 全部車牌合計同時最多幾個請求（40 台約 19 分鐘查完一輪）
FIELD_TIMEOUT = 25.0       # 單一場站最久等幾秒
MAX_FAILED_RATIO = 0.2     # 超過兩成場站查不到，這台車就算查詢失敗


def plate_key(plate: str) -> str:
    return str(plate or "").upper().replace("-", "").replace(" ", "")

# XSRF Token 快取（含 cookies）
_XSRF_RE = re.compile(r'id="xsrf-wtf"\s+type="hidden"\s+value="([^"]+)"')


@dataclass
class _TokenCache:
    token: str = ""
    cookies: dict = field(default_factory=dict)
    fetched_at: float = 0.0
    ttl: float = 600.0  # 10 分鐘

    @property
    def valid(self) -> bool:
        return bool(self.token) and (time.time() - self.fetched_at) < self.ttl


_token_cache = _TokenCache()


@dataclass
class Fortune88Match:
    plate: str
    field_no: str
    field_name: str
    event_id: str
    in_time: str


@dataclass
class Fortune88Result:
    plate: str
    matches: list[Fortune88Match] = field(default_factory=list)
    success: bool = False
    error: str = ""
    bytes_transferred: int = 0
    failed_fields: list[str] = field(default_factory=list)  # 重試後仍查不到的場站

    @property
    def found(self) -> bool:
        return bool(self.matches)

    @property
    def locations(self) -> list[str]:
        return sorted(set(m.field_name for m in self.matches))


# ── DNS 預檢與備用解析 ────────────────────────────────────────

def _resolve_host(host: str = _HOST, timeout: float = 10.0) -> str | None:
    """嘗試解析台灣聯通伺服器 DNS。成功回傳 IP，失敗回傳 None。"""
    import socket as _socket
    try:
        infos = _socket.getaddrinfo(host, 443, _socket.AF_INET, _socket.SOCK_STREAM)
        if infos:
            ip = infos[0][4][0]
            _DNS_CACHE[host] = ip
            return ip
    except _socket.gaierror:
        pass
    return None


async def _ensure_dns(host: str = _HOST) -> str:
    """啟動前預檢 DNS 解析，失敗時重試 3 次（每次間隔 2 秒）。
    全部失敗則嘗試使用快取的 IP 或拋出清楚的錯誤訊息。
    """
    global _DNS_DIRECT_MODE
    for attempt in range(3):
        ip = await asyncio.get_running_loop().run_in_executor(None, _resolve_host, host)
        if ip:
            if _DNS_DIRECT_MODE:
                logger.info("Fortune88 DNS 恢復正常（%s → %s）", host, ip)
                _DNS_DIRECT_MODE = False
            return ip
        if attempt < 2:
            logger.warning("Fortune88 DNS 解析失敗（第 %d 次重試）...", attempt + 1)
            await asyncio.sleep(2)

    cached = _DNS_CACHE.get(host)
    if cached:
        logger.warning("Fortune88 DNS 解析失敗，使用上次成功的 IP %s 繼續查詢", cached)
        _DNS_DIRECT_MODE = True
        return cached

    raise RuntimeError(
        f"無法解析台灣聯通伺服器 {host}（DNS 錯誤）。\n"
        "  → 請檢查這台電腦的網路連線是否正常\n"
        "  → 嘗試在命令提示字元執行 nslookup webpay.fortune88.com.tw\n"
        "  → 如果公司網路有防火牆，可能需要將 webpay.fortune88.com.tw 加入白名單"
    )


# ── 共用 HTTP Client ──────────────────────────────────────────

_SHARED_CLIENT: httpx.AsyncClient | None = None
_SHARED_LOOP: asyncio.AbstractEventLoop | None = None


def _build_client(max_conn: int = 60, timeout: float = 20.0) -> httpx.AsyncClient:
    """建立 httpx 客戶端。若 DNS 失敗，改用 IP 直連 + Host header 繞過。"""
    limits = httpx.Limits(
        max_connections=max(max_conn, 30),
        max_keepalive_connections=max(int(max_conn * 0.75), 20),
        keepalive_expiry=60.0,
    )
    base_headers = {
        "Accept": "application/json, text/plain, */*",
        "Accept-Encoding": "gzip, deflate",
        "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
        "Connection": "keep-alive",
        "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                       "AppleWebKit/537.36 (KHTML, like Gecko) "
                       "Chrome/131.0.0.0 Safari/537.36"),
    }

    if _DNS_DIRECT_MODE and _HOST in _DNS_CACHE:
        ip = _DNS_CACHE[_HOST]
        base_url = f"https://{ip}"
        base_headers["Host"] = _HOST
        import ssl
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        return httpx.AsyncClient(
            base_url=base_url,
            limits=limits,
            timeout=timeout,
            follow_redirects=True,
            headers=base_headers,
            verify=ctx,
        )

    return httpx.AsyncClient(
        limits=limits,
        timeout=timeout,
        follow_redirects=True,
        headers=base_headers,
    )


def get_shared_client(max_conn: int = 60, timeout: float = 20.0) -> httpx.AsyncClient:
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


async def _rebuild_shared_client():
    """DNS 模式切換後重建 HTTP Client。"""
    global _SHARED_CLIENT, _SHARED_LOOP
    old = _SHARED_CLIENT
    _SHARED_CLIENT = None
    _SHARED_LOOP = None
    if old and not old.is_closed:
        try:
            await old.aclose()
        except Exception:
            pass


# ── XSRF Token 取得 ──────────────────────────────────────────

async def _fetch_xsrf_token(
    client: httpx.AsyncClient | None = None,
    force: bool = False,
) -> tuple[str, dict]:
    """從首頁取得 XSRF 防偽造 Token 和 Cookies。快取 10 分鐘，失效或強制時重新取得。

    幾百個場站請求同時要 Token 時只會真的去抓一次；強制刷新也會沿用 5 秒內剛抓到的。
    """
    global _token_cache, _TOKEN_LOCK, _TOKEN_LOCK_LOOP
    if not force and _token_cache.valid:
        return _token_cache.token, _token_cache.cookies

    loop = asyncio.get_running_loop()
    if _TOKEN_LOCK is None or _TOKEN_LOCK_LOOP is not loop:
        _TOKEN_LOCK, _TOKEN_LOCK_LOOP = asyncio.Lock(), loop
    async with _TOKEN_LOCK:
        fresh = _token_cache.token and time.time() - _token_cache.fetched_at < 5
        if _token_cache.valid and (not force or fresh):
            return _token_cache.token, _token_cache.cookies
        return await _download_token(client)


_TOKEN_LOCK: asyncio.Lock | None = None
_TOKEN_LOCK_LOOP: asyncio.AbstractEventLoop | None = None


async def _download_token(client: httpx.AsyncClient | None) -> tuple[str, dict]:
    global _token_cache
    c = client or get_shared_client()
    url = "/" if _DNS_DIRECT_MODE else BASE_URL
    try:
        resp = await c.get(url, timeout=15.0)
        html = resp.text
        m = _XSRF_RE.search(html)
        if not m:
            raise RuntimeError("首頁找不到 xsrf-wtf Token")
        token = m.group(1)
        cookies = {k: v for k, v in resp.cookies.items()}
        _token_cache = _TokenCache(
            token=token,
            cookies=cookies,
            fetched_at=time.time(),
        )
        logger.debug("Fortune88 XSRF Token 取得成功（%d bytes）", len(html))
        return token, cookies
    except Exception as e:
        logger.warning("Fortune88 取得 Token 失敗: %s", e)
        raise


# ── 單筆查詢 ──────────────────────────────────────────────────

async def _query_field(
    plate: str,
    code: str,
    client: httpx.AsyncClient,
    token: str,
    cookies: dict,
    timeout: float = FIELD_TIMEOUT,
) -> tuple[list[Fortune88Match], int, str]:
    """查詢單一車牌在單一場站是否在場。回傳 (完全符合的紀錄, bytes, error)。

    網站是模糊比對（輸入 4 碼以上就會列出相似車牌），所以只保留車牌完全相同的紀錄。
    """
    payload = {"CarPlate": plate_key(plate), "FieldNoList": [code]}
    headers = {
        "Content-Type": "application/json",
        "xsrf-wtf": token,
        "Origin": BASE_URL,
        "Referer": f"{BASE_URL}/",
    }
    url = SEARCH_URL if not _DNS_DIRECT_MODE else f"/PayFromCloud/SelectorSearchCarByField"
    try:
        resp = await client.post(url, json=payload, headers=headers, cookies=cookies, timeout=timeout)
    except httpx.TimeoutException:
        return [], 0, "TIMEOUT"
    except httpx.HTTPError as e:
        err_str = str(e)
        if "getaddrinfo" in err_str or "11001" in err_str or "Name or service not known" in err_str:
            return [], 0, "DNS_FAIL"
        return [], 0, f"連線失敗: {e}"

    nbytes = len(resp.content)
    if resp.status_code == 403:
        return [], nbytes, "TOKEN_EXPIRED"
    if resp.status_code != 200:
        return [], nbytes, f"HTTP {resp.status_code}"
    try:
        data = resp.json()
    except ValueError:
        return [], nbytes, "回應不是 JSON"
    if not isinstance(data, list):
        return [], nbytes, ""

    want = plate_key(plate)
    matches = []
    for item in data:
        found_plate = str(item.get("PlateNumber", ""))
        if plate_key(found_plate) != want:
            continue
        fno = str(item.get("FieldNo") or code)
        matches.append(Fortune88Match(
            plate=found_plate,
            field_no=fno,
            field_name=field_name(fno),
            event_id=str(item.get("EventId", "")),
            in_time=str(item.get("InTime", "")),
        ))
    return matches, nbytes, ""


async def query_plate_all_fields(
    plate: str,
    client: httpx.AsyncClient | None = None,
    field_codes: list[str] | None = None,
    retries: int = 1,
    req_sem: asyncio.Semaphore | None = None,
) -> Fortune88Result:
    """查詢單一車牌在所有台灣聯通停車場的在場狀態（每個場站一個請求，失敗的場站重試一次）。

    傳入共用的 req_sem 可以讓多台車一起排隊，控制對伺服器的總並行數。
    """
    result = Fortune88Result(plate=plate)
    codes = list(field_codes or ALL_FIELD_CODES)
    if not codes:
        result.success = True
        return result

    active_client = client or get_shared_client(max_conn=REQUEST_CONCURRENCY + 10)
    sem = req_sem or asyncio.Semaphore(REQUEST_CONCURRENCY)
    matches: list[Fortune88Match] = []
    failed: list[str] = []
    last_err = ""

    dns_fail_count = 0
    dns_fail_lock = asyncio.Lock()

    async def _one(code: str):
        nonlocal last_err, dns_fail_count
        for attempt in range(retries + 1):
            if attempt:
                await asyncio.sleep(0.5)
            try:
                token, cookies = await _fetch_xsrf_token(active_client)
            except Exception as e:
                last_err = f"Token 取得失敗: {e}"
                continue
            async with sem:
                m, nbytes, err = await _query_field(plate, code, active_client, token, cookies)
            result.bytes_transferred += nbytes
            if not err:
                matches.extend(m)
                return
            last_err = err
            if err == "TOKEN_EXPIRED":
                try:
                    await _fetch_xsrf_token(active_client, force=True)
                except Exception:
                    pass
            elif err == "DNS_FAIL":
                async with dns_fail_lock:
                    dns_fail_count += 1
                    if dns_fail_count >= 5 and not _DNS_DIRECT_MODE:
                        try:
                            await _ensure_dns()
                            await _rebuild_shared_client()
                        except Exception:
                            pass
        failed.append(code)

    await asyncio.gather(*[_one(c) for c in codes])

    order = {c: i for i, c in enumerate(codes)}
    seen: set[tuple[str, str]] = set()
    for m in sorted(matches, key=lambda x: order.get(x.field_no, len(order))):
        k = (m.field_no, m.event_id)
        if k not in seen:
            seen.add(k)
            result.matches.append(m)
    result.failed_fields = sorted(failed, key=lambda c: order.get(c, 0))

    if len(failed) > len(codes) * MAX_FAILED_RATIO:
        result.error = f"{len(failed)}/{len(codes)} 個場站查不到（{last_err}）"
    else:
        result.success = True
        if failed:
            logger.debug("Fortune88 %s: %d 個場站重試後仍查不到", plate, len(failed))
    return result


# ── 批次查詢 ──────────────────────────────────────────────────

async def batch_query(
    plates: list[str],
    concurrency: int = 3,
    timeout: float = FIELD_TIMEOUT,
    on_result=None,
    on_progress=None,
) -> tuple[list[Fortune88Result], dict]:
    """批次查詢多個車牌是否停在台灣聯通停車場。

    concurrency = 同時查幾台車；對伺服器的總請求數由 REQUEST_CONCURRENCY 控制。
    同時查的車少一點，每台車會比較快查完，畫面上的進度也比較早開始跳。
    40 台車約 19 分鐘查完一輪。
    """
    # DNS 預檢：確保能連線到台灣聯通伺服器，失敗時自動切換 IP 直連模式
    try:
        await _ensure_dns()
    except RuntimeError as e:
        logger.error("Fortune88 DNS 預檢失敗: %s", e)
        raise

    results: list[Fortune88Result] = []
    plate_sem = asyncio.Semaphore(max(1, concurrency))
    req_sem = asyncio.Semaphore(REQUEST_CONCURRENCY)
    total = len(plates)
    done = 0
    total_bytes = 0
    error_count = 0
    start_time = time.time()

    client = get_shared_client(max_conn=REQUEST_CONCURRENCY + 10, timeout=timeout)

    try:
        await _fetch_xsrf_token(client)
    except Exception as e:
        logger.warning("Fortune88 預取 Token 失敗，查詢時逐筆重試: %s", e)

    async def _do(plate: str):
        nonlocal done, total_bytes, error_count
        async with plate_sem:
            r = await query_plate_all_fields(plate, client=client, req_sem=req_sem)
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
    results: list[Fortune88Result],
    out_dir: Path | None = None,
) -> Path | None:
    """將有命中紀錄的車牌匯出成 CSV。"""
    rows = [(r, r.matches) for r in results if r.matches]
    if not rows:
        return None

    target_dir = out_dir or (Path(__file__).parent / "logs")
    target_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    csv_path = target_dir / f"fortune88_{ts}.csv"

    with csv_path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "車牌", "停車場代碼", "停車場名稱", "入場時間", "事件ID",
        ])
        for r, matches in rows:
            for m in matches:
                writer.writerow([
                    m.plate, m.field_no, m.field_name, m.in_time, m.event_id,
                ])

    return csv_path


def format_result(r: Fortune88Result) -> str:
    if not r.matches:
        if r.error:
            return f"{r.plate}: 查詢失敗 ({r.error})"
        return f"{r.plate}: 未在台灣聯通停車場"

    lines = [f"{r.plate}: 在 {len(r.matches)} 個停車場"]
    for m in r.matches:
        lines.append(f"  🅿️ {m.field_name} ({m.field_no}) 入場 {m.in_time}")
    return "\n".join(lines)


# ── CLI 測試 ──────────────────────────────────────────────────

if __name__ == "__main__":
    import sys

    plate = sys.argv[1] if len(sys.argv) > 1 else "ABC-1234"
    print(f"查詢 {plate} 在台灣聯通全台停車場...")

    async def main():
        r = await query_plate_all_fields(plate)
        print(format_result(r))
        await close_shared_client()

    asyncio.run(main())
