"""
本地 Proxy 認證中繼站

Chrome 的 --proxy-server 不支援帳密認證。
這個中繼站在本地開一個不需要帳密的 proxy 端口，
然後帶上帳密轉發到 DataImpulse。

Chrome → localhost:LOCAL_PORT (無認證) → DataImpulse (帶帳密) → 目標網站

用法：
    relay = ProxyRelay("https://user:pass@gw.dataimpulse.com:823")
    relay.start()          # 背景啟動，回傳 local_port
    # Chrome 用 --proxy-server=http://127.0.0.1:{local_port}
    relay.stop()
"""

from __future__ import annotations

import asyncio
import base64
import logging
import socket
import struct
import threading
from urllib.parse import urlparse

logger = logging.getLogger(__name__)

# 流量瘦身白名單：只放行目標查詢與必要驗證域名，
# 其餘 Chrome 背景更新、Safe Browsing、統計追蹤 (cloudflareinsights)、Google Analytics、廣告與外部 CDN 全部本地攔截（0 Proxy 流量）
DEFAULT_ALLOWED_SUFFIXES = (
    "utaggo.com.tw",
    "cloudflare.com",
    "cloudflareinsights.com",
    "cf-assets.com",
    "cloudflareclient.com",
    "hcaptcha.com",
)


def _extract_host_from_connect(first_line: str) -> str:
    """從 `CONNECT host:port HTTP/1.1` 抽出主機名稱。"""
    parts = first_line.split()
    if len(parts) < 2:
        return ""
    target = parts[1]
    if target.startswith("["):
        return target.split("]", 1)[0].lstrip("[").lower()
    return target.split(":", 1)[0].lower()


def _extract_host_from_http(first_line: str) -> str:
    """從 `GET http://host/path HTTP/1.1` 抽出主機名稱。"""
    parts = first_line.split()
    if len(parts) < 2:
        return ""
    p = urlparse(parts[1])
    return (p.hostname or "").lower()


def _is_host_allowed(host: str, allowed_suffixes: tuple[str, ...]) -> bool:
    if not host:
        return False
    for suffix in allowed_suffixes:
        if host == suffix or host.endswith("." + suffix):
            return True
    return False


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class ProxyRelay:
    """本地無認證 proxy → 遠端有認證 proxy 的中繼站。"""

    def __init__(self, upstream_url: str, *,
                 allowed_suffixes: tuple[str, ...] | None = DEFAULT_ALLOWED_SUFFIXES,
                 force_socks5: bool = False):
        parsed = urlparse(upstream_url)
        self.upstream_host = parsed.hostname
        self.upstream_port = parsed.port or 443
        self.upstream_ssl = parsed.scheme == "https"
        self.force_socks5 = force_socks5
        self._upstream_user = parsed.username or ""
        self._upstream_pass = parsed.password or ""
        self.auth_header = None
        if parsed.username:
            cred = f"{parsed.username}:{parsed.password or ''}"
            self.auth_header = "Basic " + base64.b64encode(cred.encode()).decode()

        self.allowed_suffixes = allowed_suffixes
        self.bytes_forwarded = 0
        self.blocked_requests = 0

        self._ssl_ctx = None
        if self.upstream_ssl:
            import ssl
            sc = ssl.create_default_context()
            sc.check_hostname = False
            sc.verify_mode = ssl.CERT_NONE
            self._ssl_ctx = sc

        self.local_port = _find_free_port()
        self._server = None
        self._thread = None
        self._loop = None
        self._ready = threading.Event()

    @property
    def local_url(self) -> str:
        return f"http://127.0.0.1:{self.local_port}"

    def start(self) -> int:
        """背景啟動中繼站，回傳本地端口。"""
        self._ready.clear()
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

        # 用 Event 即時喚醒，省去固定 100ms 輪詢延遲
        self._ready.wait(timeout=5.0)

        proto = "SOCKS5" if self.force_socks5 else ("HTTPS" if self.upstream_ssl else "HTTP")
        logger.info("Proxy 中繼站啟動: %s → %s:%d (%s)",
                    self.local_url, self.upstream_host, self.upstream_port, proto)
        return self.local_port

    def stop(self):
        loop = self._loop
        srv = self._server
        if srv and loop and loop.is_running():
            loop.call_soon_threadsafe(srv.close)
        if loop and loop.is_running():
            loop.call_soon_threadsafe(loop.stop)

    def _run(self):
        asyncio.set_event_loop(self._loop)
        # 關閉時 Chrome 留下的連線會被強制中斷，這些錯誤不影響查詢，不要洗版 log
        self._loop.set_exception_handler(lambda loop, ctx: None)
        self._loop.run_until_complete(self._serve())
        self._ready.set()
        self._loop.run_forever()

    async def _serve(self):
        self._server = await asyncio.start_server(
            self._handle_client, "127.0.0.1", self.local_port,
        )

    @staticmethod
    def _set_nodelay(writer: asyncio.StreamWriter | None):
        if writer is None:
            return
        try:
            sock = writer.get_extra_info("socket")
            if sock is not None:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except Exception:
            pass

    async def _handle_client(self, reader: asyncio.StreamReader,
                              writer: asyncio.StreamWriter):
        """處理一個來自 Chrome 的連線。"""
        self._set_nodelay(writer)
        try:
            # 讀 Chrome 的請求第一行
            first_line = await asyncio.wait_for(reader.readline(), timeout=30)
            if not first_line:
                return

            first_str = first_line.decode("latin-1", errors="replace")

            if first_str.upper().startswith("CONNECT"):
                await self._handle_connect(first_str, reader, writer)
            else:
                await self._handle_http(first_str, first_line, reader, writer)
        except Exception:
            pass
        finally:
            try:
                writer.close()
            except Exception:
                pass

    async def _open_upstream(self):
        if self.upstream_ssl:
            up_reader, up_writer = await asyncio.wait_for(
                asyncio.open_connection(self.upstream_host, self.upstream_port, ssl=self._ssl_ctx),
                timeout=20,
            )
        else:
            up_reader, up_writer = await asyncio.wait_for(
                asyncio.open_connection(self.upstream_host, self.upstream_port),
                timeout=20,
            )
        self._set_nodelay(up_writer)
        return up_reader, up_writer

    async def _open_upstream_socks5(self, target_host: str, target_port: int):
        """透過 SOCKS5 協議連線上游 proxy 並建立到 target 的隧道。
        回傳 (reader, writer)，隧道已建立可直接雙向轉發。"""
        up_reader, up_writer = await asyncio.wait_for(
            asyncio.open_connection(self.upstream_host, self.upstream_port),
            timeout=20,
        )
        self._set_nodelay(up_writer)
        try:
            # SOCKS5 握手：宣告支援帳密認證 (method 0x02)
            up_writer.write(b"\x05\x01\x02")
            await up_writer.drain()
            resp = await asyncio.wait_for(up_reader.readexactly(2), timeout=15)
            if resp[0] != 0x05 or resp[1] != 0x02:
                raise RuntimeError(f"SOCKS5 握手失敗：伺服器回應 {resp.hex()}")

            # 帳密認證 (RFC 1929)
            u = self._upstream_user.encode("utf-8")
            p = self._upstream_pass.encode("utf-8")
            up_writer.write(bytes([0x01, len(u)]) + u + bytes([len(p)]) + p)
            await up_writer.drain()
            auth_resp = await asyncio.wait_for(up_reader.readexactly(2), timeout=15)
            if auth_resp[1] != 0x00:
                raise RuntimeError(f"SOCKS5 認證失敗：回應 {auth_resp.hex()}")

            # CONNECT 請求（用域名型態 0x03）
            domain = target_host.encode("utf-8")
            connect_req = (b"\x05\x01\x00\x03"
                           + bytes([len(domain)]) + domain
                           + struct.pack("!H", target_port))
            up_writer.write(connect_req)
            await up_writer.drain()

            # 讀回應：至少 4 bytes header，再依地址類型讀剩餘
            head = await asyncio.wait_for(up_reader.readexactly(4), timeout=15)
            if head[1] != 0x00:
                raise RuntimeError(f"SOCKS5 CONNECT 失敗：狀態碼 {head[1]:#04x}")
            # 跳過 BND.ADDR + BND.PORT
            if head[3] == 0x01:      # IPv4
                await up_reader.readexactly(4 + 2)
            elif head[3] == 0x03:    # 域名
                dlen = (await up_reader.readexactly(1))[0]
                await up_reader.readexactly(dlen + 2)
            elif head[3] == 0x04:    # IPv6
                await up_reader.readexactly(16 + 2)

            return up_reader, up_writer
        except Exception:
            try:
                up_writer.close()
            except Exception:
                pass
            raise

    async def _handle_connect(self, first_line: str, reader, writer):
        """處理 HTTPS CONNECT 隧道請求。"""
        # 讀完 Chrome 的 headers
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=10)
            if line in (b"\r\n", b"\n", b""):
                break

        # 域名白名單攔截（擋掉 Chrome 背景更新、Google、統計追蹤、廣告等非必要流量）
        if self.allowed_suffixes is not None:
            host = _extract_host_from_connect(first_line)
            if not _is_host_allowed(host, self.allowed_suffixes):
                self.blocked_requests += 1
                writer.write(b"HTTP/1.1 403 Blocked by Traffic Saver\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                await writer.drain()
                return

        # 解析目標 host:port
        parts = first_line.split()
        target = parts[1] if len(parts) >= 2 else ""
        if ":" in target:
            t_host, t_port_s = target.rsplit(":", 1)
            t_port = int(t_port_s) if t_port_s.isdigit() else 443
        else:
            t_host, t_port = target, 443

        # ===== SOCKS5 模式：用 SOCKS5 協議穿過防火牆 =====
        if self.force_socks5:
            up_reader, up_writer = await self._open_upstream_socks5(t_host, t_port)
            try:
                writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                await writer.drain()
                await asyncio.gather(
                    self._pipe(reader, up_writer),
                    self._pipe(up_reader, writer),
                    return_exceptions=True,
                )
            finally:
                try:
                    up_writer.close()
                except Exception:
                    pass
            return

        # ===== HTTP CONNECT 模式（原有邏輯） =====
        up_reader, up_writer = await self._open_upstream()
        try:
            connect_req = first_line
            if not connect_req.endswith("\r\n"):
                connect_req = connect_req.rstrip("\n") + "\r\n"
            req_buf = bytearray(connect_req.encode("latin-1"))
            if self.auth_header:
                req_buf.extend(f"Proxy-Authorization: {self.auth_header}\r\n".encode("latin-1"))
            req_buf.extend(b"\r\n")
            up_writer.write(req_buf)
            await up_writer.drain()

            resp_line = await asyncio.wait_for(up_reader.readline(), timeout=30)
            resp_str = resp_line.decode("latin-1", errors="replace")

            resp_headers = bytearray(resp_line)
            while True:
                line = await asyncio.wait_for(up_reader.readline(), timeout=10)
                resp_headers.extend(line)
                if line in (b"\r\n", b"\n", b""):
                    break

            if "200" in resp_str:
                writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                await writer.drain()
                await asyncio.gather(
                    self._pipe(reader, up_writer),
                    self._pipe(up_reader, writer),
                    return_exceptions=True,
                )
            else:
                resp_text = resp_headers.decode("latin-1", errors="replace")
                if "FortiGate" in resp_text or "Application Control" in resp_text or "Fortinet" in resp_text:
                    logger.error(
                        "⚠️  企業防火牆（FortiGate）攔截了 Proxy 連線！"
                        "目前網路環境無法使用 Proxy，請勾選「不用 Proxy 直連」或換網路。"
                    )
                writer.write(resp_headers)
                await writer.drain()
        finally:
            try:
                up_writer.close()
            except Exception:
                pass

    async def _handle_http(self, first_line, first_bytes, reader, writer):
        """處理普通 HTTP 請求（非 CONNECT）。"""
        # 讀完 headers
        headers = bytearray(first_bytes)
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=10)
            headers.extend(line)
            if line in (b"\r\n", b"\n", b""):
                break

        # 域名白名單攔截
        if self.allowed_suffixes is not None:
            host = _extract_host_from_http(first_line)
            if not _is_host_allowed(host, self.allowed_suffixes):
                self.blocked_requests += 1
                writer.write(b"HTTP/1.1 403 Blocked by Traffic Saver\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                await writer.drain()
                return

        # ===== SOCKS5 模式：先建 SOCKS5 隧道到目標 host:80，再轉發 HTTP =====
        if self.force_socks5:
            target_host = _extract_host_from_http(first_line)
            # absolute-URI → relative-URI（SOCKS5 隧道已連到目標，不需要完整 URL）
            parts = first_line.split()
            if len(parts) >= 2:
                p = urlparse(parts[1])
                rel_path = p.path or "/"
                if p.query:
                    rel_path += "?" + p.query
                new_first = f"{parts[0]} {rel_path} {parts[2] if len(parts) > 2 else 'HTTP/1.1'}\r\n"
                # headers 裡第一行是 first_bytes，把它換掉
                idx = headers.find(b"\r\n")
                if idx >= 0:
                    headers = bytearray(new_first.encode("latin-1")) + headers[idx + 2:]

            up_reader, up_writer = await self._open_upstream_socks5(target_host, 80)
            try:
                up_writer.write(headers)
                await up_writer.drain()
                await asyncio.gather(
                    self._pipe(reader, up_writer),
                    self._pipe(up_reader, writer),
                    return_exceptions=True,
                )
            finally:
                try:
                    up_writer.close()
                except Exception:
                    pass
            return

        # ===== HTTP 模式（原有邏輯） =====
        up_reader, up_writer = await self._open_upstream()
        try:
            if self.auth_header:
                auth_line = f"Proxy-Authorization: {self.auth_header}\r\n".encode("latin-1")
                headers = headers[:-2] + auth_line + b"\r\n"

            up_writer.write(headers)
            await up_writer.drain()

            await asyncio.gather(
                self._pipe(reader, up_writer),
                self._pipe(up_reader, writer),
                return_exceptions=True,
            )
        finally:
            try:
                up_writer.close()
            except Exception:
                pass

    async def _pipe(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        try:
            while True:
                data = await asyncio.wait_for(reader.read(65536), timeout=120)
                if not data:
                    break
                self.bytes_forwarded += len(data)
                writer.write(data)
                await writer.drain()
        except Exception:
            pass


if __name__ == "__main__":
    import sys, time
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    if len(sys.argv) < 2:
        print("用法: python proxy_relay.py <proxy 網址，例如 http://帳號:密碼@主機:埠>")
        sys.exit(1)
    url = sys.argv[1]
    relay = ProxyRelay(url)
    port = relay.start()
    print(f"Relay running on http://127.0.0.1:{port}")
    print(f"Test: curl -x http://127.0.0.1:{port} https://ipinfo.io/json")
    print("Press Ctrl+C to stop")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        relay.stop()
