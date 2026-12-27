"""
Proxy 帳密加密／解密模組（純 Python 標準庫，無須額外套件）

使用 PBKDF2-HMAC-SHA256 衍生金鑰 + SHA256-CTR 串流加密 + HMAC-SHA256 完整性驗證（Encrypt-then-MAC）。
每次加密都會產生全新隨機 16 bytes salt 與 16 bytes nonce，防止明文外洩與檔案竄改。

用法（開發者打包前執行）:
    python -X utf8 proxy_crypto.py
    → 讀取 proxy_config.json，輸出加密後的 proxies.enc
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
from pathlib import Path

BASE_DIR = Path(__file__).parent
PLAIN_PATH = BASE_DIR / "proxy_config.json"
ENC_PATH = BASE_DIR / "proxies.enc"

# 內部混淆種子（建議搭配 build_client.py 編譯成執行檔後交付客戶）
_S1 = b"PKM#2026!uTagGo"
_S2 = b"xParkBoss$9f3c7a"
_S3 = b"TW-JP-Resi@v2"
_MAGIC = b"PKME1"  # 5 bytes header


def _master_secret(secret: str | None = None) -> bytes:
    if secret:
        # 配對碼模式：鑰匙只有知道配對碼的人解得開（不分大小寫、忽略空白與 -）
        norm = "".join(ch for ch in secret.upper() if ch.isalnum())
        return hashlib.sha256(b"PKM-PAIR:" + norm.encode("utf-8")).digest()
    return hashlib.sha256(_S1 + b":" + _S2 + b":" + _S3).digest()


def _derive_keys(salt: bytes, secret: str | None = None) -> tuple[bytes, bytes]:
    # 配對碼很短，故意算久一點（約 1 秒）讓人沒辦法快速亂猜
    rounds = 2_000_000 if secret else 120_000
    dk = hashlib.pbkdf2_hmac("sha256", _master_secret(secret), salt, rounds, dklen=64)
    return dk[:32], dk[32:]  # enc_key, mac_key


def _keystream(enc_key: bytes, nonce: bytes, length: int) -> bytes:
    out = bytearray()
    counter = 0
    while len(out) < length:
        block = hashlib.sha256(enc_key + nonce + counter.to_bytes(8, "big")).digest()
        out.extend(block)
        counter += 1
    return bytes(out[:length])


def encrypt_bytes(plaintext: bytes, secret: str | None = None) -> bytes:
    salt = secrets.token_bytes(16)
    nonce = secrets.token_bytes(16)
    enc_key, mac_key = _derive_keys(salt, secret)
    ks = _keystream(enc_key, nonce, len(plaintext))
    ciphertext = bytes(a ^ b for a, b in zip(plaintext, ks))
    body = _MAGIC + salt + nonce + ciphertext
    tag = hmac.new(mac_key, body, hashlib.sha256).digest()
    return base64.b64encode(body + tag)


def decrypt_bytes(encoded: bytes, secret: str | None = None) -> bytes:
    raw = base64.b64decode(encoded.strip())
    if len(raw) < 5 + 16 + 16 + 32 or not raw.startswith(_MAGIC):
        raise ValueError("加密檔格式不正確")
    body, tag = raw[:-32], raw[-32:]
    salt = body[5:21]
    nonce = body[21:37]
    ciphertext = body[37:]
    enc_key, mac_key = _derive_keys(salt, secret)
    expected_tag = hmac.new(mac_key, body, hashlib.sha256).digest()
    if not hmac.compare_digest(tag, expected_tag):
        raise ValueError("加密檔驗證失敗（金鑰不符或檔案已損毀）")
    ks = _keystream(enc_key, nonce, len(ciphertext))
    return bytes(a ^ b for a, b in zip(ciphertext, ks))


def encrypt_config(src: Path = PLAIN_PATH, dst: Path = ENC_PATH) -> Path:
    """將 proxy_config.json（含代理清單與 Discord Webhook 密鑰）加密存成 proxies.enc。"""
    data = json.loads(src.read_text(encoding="utf-8"))
    # 只打包 enabled=True 的代理，避免把舊的停用帳密也帶進客戶端
    enabled = [p for p in data.get("proxies", []) if p.get("enabled", True) and p.get("url")]
    out_obj: dict = {"proxies": enabled}
    if "discord" in data and isinstance(data["discord"], dict):
        out_obj["discord"] = data["discord"]
    payload = json.dumps(out_obj, ensure_ascii=False).encode("utf-8")
    dst.write_bytes(encrypt_bytes(payload))
    return dst


def load_encrypted_config(path: Path = ENC_PATH) -> dict:
    """從 proxies.enc 解密回傳 proxy dict（全程只在記憶體解密，不落地寫明文）。"""
    raw = decrypt_bytes(path.read_bytes())
    return json.loads(raw.decode("utf-8"))


if __name__ == "__main__":
    out = encrypt_config()
    cfg = load_encrypted_config(out)
    print(f"已成功加密 {len(cfg['proxies'])} 組代理 → {out}")
