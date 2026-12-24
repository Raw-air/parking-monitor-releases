"""
版本與線上更新設定
打包新版本給客戶時，只要執行「發布更新到GitHub.bat」即可自動遞增版本、打包並上傳到 GitHub Releases。
"""

APP_NAME = "黑名單車輛停車監控系統"
APP_VERSION = "2.5.2"

# GitHub 線上自動更新倉庫（公開更新包不含任何明文帳密、proxies.enc 或 DBF 名單）
GITHUB_REPO = "Raw-air/parking-monitor-releases"
