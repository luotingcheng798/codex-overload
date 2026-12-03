#Requires -Version 5.1
<#
.SYNOPSIS
    Install the Codex overload relay as a hidden, auto-restarting background service.

.DESCRIPTION
    Finds Python, generates hidden launchers, registers a watchdog in HKCU\...\Run
    (no admin rights required) and points Codex at the relay by editing only this
    project's two entries in config.toml. The pre-install file is backed up and
    scripts\uninstall.ps1 puts it back byte for byte.

.PARAMETER Port
    Local port for the relay. Default 8787. The config entry follows it.

.PARAMETER Proxy
    Upstream proxy, e.g. http://127.0.0.1:7890. V8 uses only the configured port;
    it does not rotate to 7897 or fall back to a direct connection.

.PARAMETER LaunchMode
    Auto: request WMI launch, then verify the watchdog actually survives.
    Interactive: use the normal script host in a standalone Windows terminal.
    Interactive mode is not supported in a packaged host or kill-on-close job.
    Neither mode changes security settings or overrides access-denied results.

.PARAMETER NoAutostart
    Generate the launchers but do not register the watchdog to start at login.

.PARAMETER NoConfig
    Do not edit config.toml; print the snippet to paste instead.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\install.ps1 -Proxy http://127.0.0.1:7890 -LaunchMode Interactive
#>
[CmdletBinding()]
param(
    [int]$Port = 8787,
    [string]$Proxy = "http://127.0.0.1:7890",
    [string]$StateDir = "",
    [ValidateSet("Auto", "Interactive")]
    [string]$LaunchMode = "Auto",
    [switch]$NoAutostart,
    [switch]$NoConfig
)

$ErrorActionPreference = 'Stop'

function Write-Step($msg) { Write-Host "  $msg" -ForegroundColor DarkGray }
function Write-Ok($msg)   { Write-Host "  [ok] $msg" -ForegroundColor Green }
function Write-Warn2($msg){ Write-Host "  [!!] $msg" -ForegroundColor Yellow }

Write-Host ""
Write-Host "Codex Overload Fix - installer" -ForegroundColor Cyan
Write-Host "-----------------------------" -ForegroundColor DarkGray
Write-Step "Windows installer v8.1 (request telemetry; fast-fail; single-proxy guard; mode=$LaunchMode)"

# ---------------------------------------------------------------- locations
$root      = Split-Path -Parent $PSScriptRoot
$relayPy   = Join-Path $root 'relay\relay.py'
$configPy  = Join-Path $root 'scripts\configure_codex.py'
$identityPy = Join-Path $root 'relay\identity.py'
# A profile-root directory is visible to ordinary logon processes even when
# the installer runs in a package which virtualizes LocalAppData writes.
$stateDir = if ($StateDir) { [IO.Path]::GetFullPath($StateDir) } else { Join-Path $env:USERPROFILE '.codex-overload-fix' }
$identityFile = Join-Path $stateDir 'identity.key'
$logPath   = Join-Path $stateDir 'relay.log'
$startVbs  = Join-Path $stateDir 'start-relay.vbs'
$watchVbs  = Join-Path $stateDir 'watch-relay.vbs'
$runKey    = 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Run'
$runName   = 'CodexOverloadRelay'
. (Join-Path $PSScriptRoot 'windows-autostart.ps1')

if (-not (Test-Path $relayPy)) {
    throw "relay.py not found at $relayPy - run this from the repository's scripts\ folder."
}

# ---------------------------------------------------------------- find python
Write-Step 'Looking for Python...'
$python = $null
foreach ($candidate in @('py -3', 'python', 'python3')) {
    $parts = $candidate.Split(' ')
    $exe = $parts[0]
    if (-not (Get-Command $exe -ErrorAction SilentlyContinue)) { continue }
    # A one-word candidate has no arguments. Slicing $parts[1..0] would hand the
    # executable its own name as first argument, and `python python -c ...`
    # fails, which used to make this candidate silently unusable.
    $prefix = @()
    if ($parts.Count -gt 1) { $prefix = $parts[1..($parts.Count - 1)] }
    try {
        # Ask for JSON, not the bare path. On a machine whose user name is not
        # ASCII, Python encodes stdout with the system locale (cp936 on zh-CN
        # Windows) and Windows PowerShell 5.1 decodes that pipe as ANSI, so the
        # Chinese characters in the path are mangled and Test-Path fails. The
        # installer then reports "no usable Python" on a machine that clearly
        # has one. json.dumps escapes every non-ASCII character as \uXXXX, so
        # the pipe carries pure ASCII and the decoding no longer matters.
        $out = & $exe @prefix -c "import sys,json;print(json.dumps(sys.executable))" 2>$null
    } catch { continue }
    if (-not $out) { continue }
    $json = ($out | Select-Object -First 1).Trim()
    if (-not $json) { continue }
    try { $path = $json | ConvertFrom-Json } catch { continue }
    if (-not $path -or -not (Test-Path $path)) { continue }
    if ($path -match 'WindowsApps') { continue }   # Store stub
    $ver = & $path -c "import sys;print('%d.%d'%sys.version_info[:2])" 2>$null
    if (-not $ver) { continue }
    $major, $minor = $ver.Trim().Split('.')
    if ([int]$major -lt 3 -or ([int]$major -eq 3 -and [int]$minor -lt 9)) {
        Write-Warn2 "$path is Python $ver (need 3.9+)"
        continue
    }
    $python = $path
    Write-Ok "Python $ver at $python"
    break
}
if (-not $python) {
    throw 'No usable Python 3.9+ found. Install from https://python.org and re-run.'
}

# ---------------------------------------------------------------- config check
# Runs before a single file is written. configure_codex.py refuses anything it
# does not fully understand - a provider table nested under a header, a
# hand-edited relay table, a file it cannot parse - and if it refuses, nothing
# should have been installed. A relay running with Codex still pointed at the
# old route is worse than no install at all: it looks like it worked.
if (-not $NoConfig) {
    Write-Step 'Checking config.toml...'
    & $python $configPy check --port $Port
    if ($LASTEXITCODE -ne 0) {
        throw "config.toml was not changed (see above). Fix that, or run this script with -NoConfig to install the relay only."
    }
    Write-Ok 'config.toml can be edited safely'
}

New-Item -ItemType Directory -Force -Path $stateDir | Out-Null
& $python $identityPy packaged --identity-file $identityFile
$packageStatus = $LASTEXITCODE
if ($packageStatus -notin @(0, 1)) { throw 'Cannot determine package identity; config.toml was not changed.' }
$isPackaged = ($packageStatus -eq 0)
if ($LaunchMode -eq 'Interactive' -and $isPackaged) {
    throw 'Interactive launch requires a standalone Windows terminal, not a packaged host. config.toml was not changed.'
}
& $python $identityPy init --identity-file $identityFile
if ($LASTEXITCODE -ne 0) { throw 'Could not create relay identity; config.toml was not changed.' }
# Reject an unrelated or older listener before writing launchers/autostart.
$existingRelay = $false
& $python $identityPy occupied --identity-file $identityFile --port $Port
if ($LASTEXITCODE -eq 0) {
    & $python $identityPy check --identity-file $identityFile --port $Port
    if ($LASTEXITCODE -ne 0) {
        throw "Port $Port is occupied by an unverified or older relay. Stop it or choose another port; config.toml was not changed."
    }
    $existingRelay = $true
}

# ---------------------------------------------------------------- build command
$argList = @(
    "--port $Port",
    "--log `"$logPath`"",
    "--identity-file `"$identityFile`"",
    '--max-attempts 5',
    '--backoff-base 0.5',
    '--backoff-max 8',
    '--total-budget 120',
    '--commit-deadline 120',
    '--overload-mode fast-fail',
    '--overload-short-retry-max 15',
    '--overload-circuit-default 30',
    '--request-duplicate-window 30',
    '--proxy-health-ttl 5',
    '--proxy-health-timeout 10',
    '--proxy-health-cooldown 5',
    '--warn-tool-output-bytes 1048576',
    '--warn-tool-schema-bytes 262144'
)
if ($Proxy) { $argList += "--proxy $Proxy" }
$innerCmd = '"' + $python + '" "' + $relayPy + '" ' + ($argList -join ' ')

# VBS strings escape a double quote by doubling it.
$vbsCmd = $innerCmd.Replace('"', '""')

# ---------------------------------------------------------------- launcher
$startContent = @"
' Codex Overload Fix - hidden launcher. Generated by install.ps1, do not edit.
Set sh = CreateObject("WScript.Shell")
sh.Run "$vbsCmd", 0, False
"@
Set-Content -Path $startVbs -Value $startContent -Encoding Unicode
Write-Ok "launcher  $startVbs"

# ---------------------------------------------------------------- watchdog
# Check identity rather than localized netstat output. A foreign listener
# is never terminated or replaced.
$identityCmd = '"' + $python + '" "' + $identityPy + '"'
$healthCmd = $identityCmd + ' check --identity-file "' + $identityFile + '" --port ' + $Port
$occupiedCmd = $identityCmd + ' occupied --identity-file "' + $identityFile + '" --port ' + $Port
$watchContent = @"
' Codex Overload Fix - watchdog. Generated by install.ps1, do not edit.
Set sh = CreateObject("WScript.Shell")
health = "$($healthCmd.Replace('"','""'))"
occupied = "$($occupiedCmd.Replace('"','""'))"
cmd = "$vbsCmd"

Do
  rc = sh.Run(health, 0, True)
  If rc = 0 Then
    WScript.Sleep 15000
  ElseIf sh.Run(occupied, 0, True) <> 0 Then
    sh.Run cmd, 0, True
    WScript.Sleep 3000
  Else
    WScript.Sleep 15000
  End If
Loop
"@
Set-Content -Path $watchVbs -Value $watchContent -Encoding Unicode
Write-Ok "watchdog  $watchVbs"

# ---------------------------------------------------------------- verified startup
function Get-RelayWatchdog {
    Get-CimInstance -ClassName Win32_Process -Filter "Name = 'wscript.exe'" -OperationTimeoutSec 5 -ErrorAction Stop |
        Where-Object {
            $_.CommandLine -and $_.CommandLine.IndexOf($watchVbs, [StringComparison]::OrdinalIgnoreCase) -ge 0
        }
}

function Test-RelayIdentity {
    & $python $identityPy check --identity-file $identityFile --port $Port
    return ($LASTEXITCODE -eq 0)
}

function Wait-RelayIdentity([int]$Seconds) {
    $clock = [Diagnostics.Stopwatch]::StartNew()
    $lastNotice = -5
    do {
        if (Test-RelayIdentity) { return $true }
        $elapsed = [int][Math]::Floor($clock.Elapsed.TotalSeconds)
        if ($elapsed -ge $lastNotice + 5) {
            Write-Step "Waiting for verified relay on 127.0.0.1:$Port ($elapsed s elapsed)..."
            $lastNotice = $elapsed
        }
        Start-Sleep -Milliseconds 400
    } while ($clock.Elapsed.TotalSeconds -lt $Seconds)
    return $false
}

function Wait-RelayWatchdog([int]$Seconds) {
    $clock = [Diagnostics.Stopwatch]::StartNew()
    do {
        if (@(Get-RelayWatchdog).Count -gt 0) { return $true }
        Start-Sleep -Milliseconds 400
    } while ($clock.Elapsed.TotalSeconds -lt $Seconds)
    return $false
}

function Start-InteractiveRelay {
    if ($isPackaged) { throw 'Interactive launch is unavailable in a packaged host.' }
    if (-not (Test-RelayIdentity)) {
        & $python $identityPy occupied --identity-file $identityFile --port $Port
        if ($LASTEXITCODE -eq 0) {
            throw "Port $Port became occupied by an unverified listener. No process was terminated."
        }
        Write-Step 'Starting relay through the normal interactive script host...'
        $launcher = Start-Process -FilePath (Join-Path $env:SystemRoot 'System32\cscript.exe') -ArgumentList ('//nologo "' + $startVbs + '"') -PassThru -ErrorAction Stop
        if (-not (Wait-RelayIdentity 15)) {
            if ($launcher.HasExited) {
                Write-Warn2 "Interactive launcher exit code: $($launcher.ExitCode)"
            }
            throw 'Interactive relay did not pass identity verification. Inspect relay.log and Windows/security-software errors.'
        }
    }
    if (@(Get-RelayWatchdog).Count -eq 0) {
        Write-Step 'Starting interactive watchdog...'
        Start-Process -FilePath (Join-Path $env:SystemRoot 'System32\wscript.exe') -ArgumentList ('"' + $watchVbs + '"') -ErrorAction Stop
    }
    if (-not (Wait-RelayWatchdog 5)) {
        throw 'Interactive watchdog did not remain running. Check Windows/security-software logs; no protection settings were changed.'
    }
}

# WMI is retained for hosts with kill-on-close Job Objects. Interactive mode
# is an explicit alternative for a normal Windows terminal, not a way to
# override blocked scripts or application control.
$initialWatchdogs = @(Get-RelayWatchdog | ForEach-Object { $_.ProcessId })
$registrationAttempted = $false
Write-Step 'Starting the relay...'
try {
    if ($LaunchMode -eq 'Interactive') {
        Start-InteractiveRelay
    } elseif (@(Get-RelayWatchdog).Count -eq 0) {
        Write-Step 'Requesting WMI watchdog startup...'
        $created = Invoke-CimMethod -ClassName Win32_Process -MethodName Create -Arguments @{
            CommandLine = '"' + (Join-Path $env:SystemRoot 'System32\wscript.exe') + '" "' + $watchVbs + '"'
        } -OperationTimeoutSec 10 -ErrorAction Stop
        if ($created.ReturnValue -ne 0) {
            throw "WMI rejected watchdog startup (return code $($created.ReturnValue)). Inspect the error; if not security-related, use -LaunchMode Interactive in a standalone terminal."
        }
        Write-Step "WMI accepted launch (PID $($created.ProcessId)); verifying watchdog..."
        if (-not (Wait-RelayWatchdog 5)) {
            throw 'WMI accepted launch but no live watchdog was found. If there is no security block, run the installer with -LaunchMode Interactive from a standalone terminal.'
        }
    }
    if (-not (Wait-RelayIdentity 20)) {
        throw "Relay identity could not be verified on 127.0.0.1:$Port. Inspect relay.log and Windows/security-software logs."
    }
    if (-not (Wait-RelayWatchdog 5)) {
        throw 'The relay is running but its watchdog is not. Refusing to claim a complete installation.'
    }
    Write-Ok "verified relay listening on 127.0.0.1:$Port"
    $verifiedWatchdogs = @(Get-RelayWatchdog | ForEach-Object { $_.ProcessId })
    if ($verifiedWatchdogs.Count -eq 0) { throw 'Watchdog exited during verification.' }
    Write-Ok "verified live watchdog PID(s): $($verifiedWatchdogs -join ', ')"

    # Only register a service after relay and watchdog verification.
    if (-not $NoAutostart) {
        $registrationAttempted = $true
        $entry = 'wscript.exe "' + $watchVbs + '"'
        Set-RealRelayAutostart $runName $entry
        Write-Ok "registered $runName in HKCU Run"
    }
} catch {
    $failure = $_.Exception.Message
    if ($registrationAttempted) {
        try {
            Set-RealRelayAutostart $runName "" $true
            Write-Warn2 'removed autostart entry after unsuccessful startup'
        } catch {
            Write-Warn2 'could not remove autostart entry; run uninstall.ps1 before retrying'
        }
    }
    # Stop only new project processes; preserve an existing verified relay.
    try {
        Get-RelayWatchdog |
            Where-Object { $_.ProcessId -notin $initialWatchdogs } |
            ForEach-Object { Stop-Process -Id $_.ProcessId -ErrorAction SilentlyContinue }
        if (-not $existingRelay -and (Test-RelayIdentity)) {
            Get-CimInstance -ClassName Win32_Process -Filter "Name = 'python.exe'" -OperationTimeoutSec 5 -ErrorAction Stop |
                Where-Object {
                    $line = $_.CommandLine
                    $line -and $line.IndexOf($relayPy, [StringComparison]::OrdinalIgnoreCase) -ge 0 -and
                    $line.IndexOf($logPath, [StringComparison]::OrdinalIgnoreCase) -ge 0 -and
                    $line.IndexOf($identityFile, [StringComparison]::OrdinalIgnoreCase) -ge 0
                } |
                ForEach-Object { Stop-Process -Id $_.ProcessId -ErrorAction SilentlyContinue }
        }
    } catch {
        Write-Warn2 'cleanup could not be verified; run uninstall.ps1 before retrying'
    }
    Write-Warn2 $failure
    Write-Host 'config.toml was not changed.' -ForegroundColor Yellow
    exit 1
}

# ---------------------------------------------------------------- config
# CODEX_HOME is what Codex itself honours; fall back to the default location.
if ($env:CODEX_HOME) {
    $configPath = Join-Path $env:CODEX_HOME 'config.toml'
} else {
    $configPath = Join-Path $env:USERPROFILE '.codex\config.toml'
}
$manual = [bool]$NoConfig
Write-Host ""
if (-not $manual) {
    Write-Step 'Pointing Codex at the relay...'
    & $python $configPy install --port $Port
    if ($LASTEXITCODE -ne 0) {
        Write-Warn2 'could not edit config.toml automatically; add the block below by hand'
        $manual = $true
    }
}

if ($manual) {
    Write-Host "Add this to $configPath" -ForegroundColor Cyan
    Write-Host "----------------------------------------" -ForegroundColor DarkGray
    $snippet = @"
model_provider = "openai"
openai_base_url = "http://127.0.0.1:$Port"
"@
    Write-Host $snippet -ForegroundColor White
    Write-Host "----------------------------------------" -ForegroundColor DarkGray
    Write-Host ""
    Write-Host "Keep a backup of config.toml before editing." -ForegroundColor Yellow
}

Write-Host "Then fully restart Codex." -ForegroundColor Yellow
Write-Host ""
Write-Host "Log:     $logPath" -ForegroundColor DarkGray
Write-Host "Stop:    powershell -ExecutionPolicy Bypass -File scripts\uninstall.ps1" -ForegroundColor DarkGray
Write-Host ""
