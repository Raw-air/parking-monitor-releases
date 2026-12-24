# 黑名單車輛停車監控系統 — 全自動環境安裝
# 由「啟動.bat」在第一次執行（或環境壞掉）時自動呼叫，不需要手動執行。
#
# 做的事：
#   1. 檢查 Windows 版本（需要 Windows 10 / 11，64 位元）
#   2. 下載官方 Python 3.14.6（python.org 發布在 NuGet 的免安裝版），比對 SHA512 指紋後
#      解壓到 %LOCALAPPDATA%\ParkingMonitor\python-3.14.6
#      → 獨立一份，不會動到電腦裡其他 Python，也不寫登錄檔、不改 PATH
#   3. 用固定版本號安裝套件（跟開發機完全一樣的版本）
#   4. 沒有 Google Chrome 就自動安裝（失敗會改用內建 Edge）
#   5. 在桌面建立捷徑，然後啟動系統

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

$PyVersion   = '3.14.6'
$NupkgUrl    = "https://api.nuget.org/v3-flatcontainer/python/$PyVersion/python.$PyVersion.nupkg"
$NupkgSha512 = 'D4A81F07CCD5F8437CAB98A7CA7D4D6C3D60F65D2D89CE0299007E852582A7F8F7B91C88E1760AF1118C086BD5B05C70A7DABB5819710FADA4A1A79A5BCD0B18'
$ChromeUrl   = 'https://dl.google.com/chrome/install/latest/chrome_installer.exe'
$AppTitle    = '黑名單車輛停車監控系統'

$AppDir   = Split-Path -Parent $PSScriptRoot
$PkmRoot  = Join-Path $env:LOCALAPPDATA 'ParkingMonitor'
$Runtime  = Join-Path $PkmRoot "python-$PyVersion"
$PyExe    = Join-Path $Runtime 'python.exe'
$PywExe   = Join-Path $Runtime 'pythonw.exe'
$ReadyFile = Join-Path $Runtime '.pkm_ready'
$TempDir  = Join-Path $env:TEMP 'pkm_setup'
$LogDir   = Join-Path $AppDir 'logs'
$LogFile  = Join-Path $LogDir 'install.log'

try { [Console]::OutputEncoding = [Text.Encoding]::UTF8 } catch {}
try { $Host.UI.RawUI.WindowTitle = "$AppTitle - 安裝環境" } catch {}

New-Item -ItemType Directory -Force -Path $LogDir | Out-Null

function Write-Log([string]$msg) {
    $line = "[{0}] {1}" -f (Get-Date -Format 'yyyy-MM-dd HH:mm:ss'), $msg
    Add-Content -Path $LogFile -Value $line -Encoding UTF8
}
function Step([string]$msg) { Write-Host ""; Write-Host "  $msg" -ForegroundColor Cyan; Write-Log $msg }
function Ok([string]$msg)   { Write-Host "    OK  $msg" -ForegroundColor Green; Write-Log "OK $msg" }
function Warn([string]$msg) { Write-Host "    !!  $msg" -ForegroundColor Yellow; Write-Log "WARN $msg" }

function Fail([string]$msg) {
    Write-Log "FAIL $msg"
    Write-Host ""
    Write-Host "  ============================================" -ForegroundColor Red
    Write-Host "   安裝失敗：$msg" -ForegroundColor Red
    Write-Host "  ============================================" -ForegroundColor Red
    Write-Host "   詳細紀錄：$LogFile"
    Write-Host "   修好問題後，再點一次「啟動.bat」就會從斷掉的地方繼續。"
    Write-Host ""
    Read-Host "  按 Enter 關閉" | Out-Null
    exit 1
}

# 執行外部程式並只回傳結束代碼（Windows PowerShell 5.1 把外部程式的錯誤輸出當例外，這裡暫時關掉）
function Invoke-Quiet([string]$exe, [string[]]$argList) {
    $old = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { & $exe @argList 2>&1 | Out-Null; return $LASTEXITCODE }
    catch { return 1 }
    finally { $ErrorActionPreference = $old }
}

# 下載檔案：先用 Windows 內建 curl，不行再用 PowerShell，各重試 3 次。成功回傳 $true
function Get-File([string]$url, [string]$dest) {
    if (Test-Path $dest) { Remove-Item $dest -Force }
    $curl = Join-Path $env:SystemRoot 'System32\curl.exe'
    for ($i = 1; $i -le 3; $i++) {
        try {
            if (Test-Path $curl) {
                $code = Invoke-Quiet $curl @('-L', '-f', '-s', '-S', '--retry', '3', '--connect-timeout', '30', '-o', $dest, $url)
                if ($code -eq 0 -and (Test-Path $dest)) { return $true }
                Write-Log "curl exit $code ($url)"
            }
            [Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
            Invoke-WebRequest -Uri $url -OutFile $dest -UseBasicParsing -TimeoutSec 300
            if (Test-Path $dest) { return $true }
        } catch {
            Write-Log "download try $i failed: $($_.Exception.Message)"
        }
        Start-Sleep -Seconds (3 * $i)
    }
    return $false
}

function Test-PyReady {
    if (-not (Test-Path $PyExe)) { return $false }
    return ((Invoke-Quiet $PyExe @('-c', 'import bs4, patchright, httpx, cryptography, socksio')) -eq 0)
}

function Find-Browser {
    $paths = @(
        (Join-Path $env:ProgramFiles 'Google\Chrome\Application\chrome.exe'),
        (Join-Path ${env:ProgramFiles(x86)} 'Google\Chrome\Application\chrome.exe'),
        (Join-Path $env:LOCALAPPDATA 'Google\Chrome\Application\chrome.exe')
    )
    foreach ($p in $paths) { if ($p -and (Test-Path $p)) { return $p } }
    return $null
}

# 安裝時清掉會干擾 Python 的環境變數（只影響這個視窗）
Remove-Item Env:PYTHONPATH -ErrorAction SilentlyContinue
Remove-Item Env:PYTHONHOME -ErrorAction SilentlyContinue
$env:PYTHONNOUSERSITE = '1'
$env:PIP_DISABLE_PIP_VERSION_CHECK = '1'
$env:PIP_NO_INPUT = '1'
$env:PYTHONUTF8 = '1'

Clear-Host
Write-Host ""
Write-Host "  ============================================" -ForegroundColor Red
Write-Host "   $AppTitle  ·  第一次使用，自動安裝環境" -ForegroundColor White
Write-Host "  ============================================" -ForegroundColor Red
Write-Host "   大約 3~8 分鐘（看網速），中途請不要關掉這個視窗。"
Write-Log "==== setup start, AppDir=$AppDir, Runtime=$Runtime"

# ── 1. 系統檢查 ──
Step "[1/5] 檢查這台電腦"
$os = [Environment]::OSVersion.Version
$osName = (Get-CimInstance Win32_OperatingSystem -ErrorAction SilentlyContinue).Caption
Write-Log "OS $osName $os, arch=$env:PROCESSOR_ARCHITECTURE/$env:PROCESSOR_ARCHITEW6432, PS=$($PSVersionTable.PSVersion)"
if ($os.Major -lt 10) {
    Fail "這台是 $osName，太舊了。需要 Windows 10 或 Windows 11（Chrome 和 Python 都已經不支援 Win7 / Win8）。"
}
if (-not [Environment]::Is64BitOperatingSystem) {
    Fail "這台是 32 位元 Windows，需要 64 位元的 Windows 10 / 11。"
}
$arch = if ($env:PROCESSOR_ARCHITEW6432) { $env:PROCESSOR_ARCHITEW6432 } else { $env:PROCESSOR_ARCHITECTURE }
if ($arch -eq 'ARM64') { Warn "這台是 ARM 處理器，會用 Windows 內建的 x64 模擬執行，速度可能比較慢。" }

$drive = (Split-Path -Qualifier $env:LOCALAPPDATA).TrimEnd(':')
$freeGB = [math]::Round((Get-PSDrive -Name $drive).Free / 1GB, 1)
Write-Log "free space on ${drive}: $freeGB GB"
if ($freeGB -lt 1) { Fail "$drive 槽剩 $freeGB GB，至少需要 1 GB 空間。" }
Ok "$osName（64 位元），$drive 槽剩 $freeGB GB"

# 解壓出來的檔案會帶「從網路下載」標記，順手拿掉，避免被擋
Get-ChildItem -Path $AppDir -Recurse -File -ErrorAction SilentlyContinue | Unblock-File -ErrorAction SilentlyContinue

New-Item -ItemType Directory -Force -Path $TempDir | Out-Null

# ── 2. Python ──
Step "[2/5] 準備專用 Python $PyVersion"
if ((Test-Path $PyExe) -and (Test-Path $PywExe)) {
    Ok "已經有了：$Runtime"
} else {
    if (Test-Path $Runtime) { Remove-Item $Runtime -Recurse -Force }
    $nupkg = Join-Path $TempDir "python.$PyVersion.nupkg"
    Write-Host "    下載官方 Python（約 15 MB）..."
    if (-not (Get-File $NupkgUrl $nupkg)) { Fail "Python 下載失敗，請確認這台電腦可以上網。" }

    $hash = (Get-FileHash -Path $nupkg -Algorithm SHA512).Hash
    if ($hash -ne $NupkgSha512) {
        Remove-Item $nupkg -Force
        Fail "下載的 Python 檔案指紋不對（可能下載不完整或被竄改），已刪除。請再試一次。"
    }
    Ok "檔案指紋比對正確（官方原版）"

    Write-Host "    解壓縮中..."
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $zip = [IO.Compression.ZipFile]::OpenRead($nupkg)
    try {
        foreach ($entry in $zip.Entries) {
            $name = [Uri]::UnescapeDataString($entry.FullName)
            if (-not $name.StartsWith('tools/') -or $name.EndsWith('/')) { continue }
            $target = Join-Path $Runtime ($name.Substring(6) -replace '/', '\')
            $parent = Split-Path -Parent $target
            if (-not (Test-Path $parent)) { New-Item -ItemType Directory -Force -Path $parent | Out-Null }
            [IO.Compression.ZipFileExtensions]::ExtractToFile($entry, $target, $true)
        }
    } finally { $zip.Dispose() }
    Remove-Item $nupkg -Force -ErrorAction SilentlyContinue

    if (-not (Test-Path $PyExe)) { Fail "Python 解壓後找不到 python.exe" }
    Ok "Python 放在 $Runtime"
}
$pyv = (& $PyExe -c "import sys;print(sys.version.split()[0])").Trim()
if ($pyv -ne $PyVersion) { Fail "Python 版本不對：拿到 $pyv，應該是 $PyVersion" }

# ── 3. 套件 ──
Step "[3/5] 安裝程式需要的套件（固定版本，跟開發機一模一樣）"
if ((Invoke-Quiet $PyExe @('-m', 'pip', '--version')) -ne 0) {
    Write-Host "    補裝 pip..."
    & $PyExe -m ensurepip --default-pip
    if ($LASTEXITCODE -ne 0) { Fail "pip 安裝失敗" }
}
$req  = Join-Path $AppDir 'requirements.txt'
$cons = Join-Path $AppDir 'constraints.txt'
$pipArgs = @('-m', 'pip', 'install', '--no-warn-script-location', '-r', $req)
if (Test-Path $cons) { $pipArgs += @('-c', $cons) }
$okPip = $false
for ($i = 1; $i -le 3; $i++) {
    & $PyExe @pipArgs
    if ($LASTEXITCODE -eq 0) { $okPip = $true; break }
    Warn "套件安裝第 $i 次失敗，等一下再試..."
    Start-Sleep -Seconds (5 * $i)
}
if (-not $okPip) { Fail "套件安裝失敗（多半是網路問題）" }
if (-not (Test-PyReady)) { Fail "套件裝完但載入失敗" }
Set-Content -Path $ReadyFile -Value "python=$PyVersion installed=$(Get-Date -Format s)" -Encoding UTF8
Ok "套件全部裝好"

# ── 4. 瀏覽器 ──
Step "[4/5] 檢查 Google Chrome"
$browser = Find-Browser
if ($browser) {
    Ok "已安裝：$browser"
} else {
    Write-Host "    沒有 Chrome，自動下載官方安裝程式..."
    $chromeSetup = Join-Path $TempDir 'chrome_installer.exe'
    try {
        if (Get-File $ChromeUrl $chromeSetup) {
            Write-Host "    安裝中（如果跳出「是否允許變更」請按「是」）..."
            Start-Process -FilePath $chromeSetup -ArgumentList '/silent', '/install' -Wait
            for ($i = 0; $i -lt 90 -and -not (Find-Browser); $i++) { Start-Sleep -Seconds 2 }
        } else {
            Write-Log "chrome installer download failed"
        }
    } catch {
        Write-Log "chrome install error: $($_.Exception.Message)"
    }
    $browser = Find-Browser
    if ($browser) {
        Ok "Chrome 安裝完成：$browser"
    } else {
        $edge = @(
            (Join-Path ${env:ProgramFiles(x86)} 'Microsoft\Edge\Application\msedge.exe'),
            (Join-Path $env:ProgramFiles 'Microsoft\Edge\Application\msedge.exe')
        ) | Where-Object { $_ -and (Test-Path $_) } | Select-Object -First 1
        if ($edge) { Warn "Chrome 沒裝成功，先改用內建 Edge 執行（建議之後手動裝 Chrome）。" }
        else { Fail "找不到 Chrome 也找不到 Edge，請先手動安裝 Google Chrome。" }
    }
}

# ── 5. 捷徑 + 啟動 ──
Step "[5/5] 建立桌面捷徑並啟動"
try {
    $desktop = [Environment]::GetFolderPath('Desktop')
    $wsh = New-Object -ComObject WScript.Shell
    $lnk = $wsh.CreateShortcut((Join-Path $desktop "$AppTitle.lnk"))
    # 用內容找啟動檔（舊版 Windows 解壓 zip 時中文檔名可能變亂碼，靠檔名會找不到）
    $launcher = Get-ChildItem -Path $AppDir -Filter '*.bat' -File |
        Where-Object { (Get-Content -Path $_.FullName -TotalCount 2 -ErrorAction SilentlyContinue) -match 'Parking Blacklist Monitor - launcher' } |
        Select-Object -First 1
    if (-not $launcher) { throw "launcher bat not found" }
    $lnk.TargetPath = $launcher.FullName
    $lnk.WorkingDirectory = $AppDir
    $lnk.WindowStyle = 7
    $lnk.IconLocation = "$env:SystemRoot\System32\imageres.dll,109"
    $lnk.Description = $AppTitle
    $lnk.Save()
    Ok "桌面捷徑：$AppTitle"
} catch {
    Warn "桌面捷徑建立失敗（不影響使用，之後點資料夾裡的「啟動.bat」就好）"
    Write-Log "shortcut error: $($_.Exception.Message)"
}

Remove-Item $TempDir -Recurse -Force -ErrorAction SilentlyContinue
Write-Log "==== setup done"

Start-Process -FilePath $PywExe -ArgumentList '-X', 'utf8', 'web_panel.py', '--replace' -WorkingDirectory $AppDir
Write-Host ""
Write-Host "  ============================================" -ForegroundColor Green
Write-Host "   安裝完成！系統視窗馬上會跳出來。" -ForegroundColor Green
Write-Host "   以後直接點桌面的「$AppTitle」就能開。" -ForegroundColor Green
Write-Host "  ============================================" -ForegroundColor Green
Start-Sleep -Seconds 6
exit 0
