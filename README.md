# 黑名單車輛停車監控系統 v2.6.0

自動查詢 uTagGo 停車欠費紀錄，透過 DataImpulse 行動代理繞過 Cloudflare，查到黑名單車輛即時推送 Discord 通知。

## 環境需求

- Python 3.12+
- Windows 10/11

## 安裝

```powershell
pip install -r requirements.txt
patchright install chromium
```

## 設定檔

### proxy_config.json（已預設，不用改）

DataImpulse 行動代理帳密，5 組輪替 IP。

### machine_config.json

| 欄位 | 說明 | 預設 |
|------|------|------|
| machine_slot | 機台代號（A/B 分流用） | A |
| preferred_users | 同時查詢的 Worker 數 | 5 |

### Discord Webhook

已內建在 `discord_notifier.py`，不用額外設定。

## 啟動

### 背景跑（推薦）

```powershell
python run_batch.py --users 2 --target 300 --source watchlist --count 300 --headless
```

### 參數說明

| 參數 | 說明 | 預設 |
|------|------|------|
| `--users` | 同時查詢的 Worker 數 | 5 |
| `--target` | 目標速度（筆/30分鐘） | 300 |
| `--source` | 車牌來源（`dbf` 或 `watchlist`） | dbf |
| `--count` | 每輪查詢筆數 | 300 |
| `--headless` | 不顯示瀏覽器視窗 | 否 |

### 監控（選用）

另開一個終端機：

```powershell
python stability_monitor.py
```

每 15 分鐘發一次 Discord 狀態報告。

## 營運時段

每天 09:00-22:00 自動查詢，其餘時間待機。可在 `run_batch.py` 修改 `OPERATING_HOUR_START` / `OPERATING_HOUR_END`。

## 車牌來源

- `watchlist.txt`：一行一個車牌號碼
- `CAR2.DBF`：DBF 格式黑名單（放在同目錄下）

## 流量

每筆查詢約 14 KB proxy 流量（已含 Cloudflare 初始化和所有 overhead）。
