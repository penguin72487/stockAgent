param(
    [string]$InstallRoot = "$env:LOCALAPPDATA\StockAgentPublic",
    [string]$DistroName = "",
    [string]$CaddyPath = "",
    [string]$WslPath = "$env:WINDIR\System32\wsl.exe",
    [int]$ProbeIntervalSeconds = 5,
    [int]$WslRetrySeconds = 10
)

$ErrorActionPreference = "Stop"
$caddy = if ($CaddyPath) {
    $CaddyPath
} else {
    (Get-Command caddy.exe -ErrorAction Stop).Source
}
$config = Join-Path $InstallRoot "Caddyfile"
$logDir = Join-Path $InstallRoot "logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
$startupLog = Join-Path $logDir "startup.log"
$env:STOCKAGENT_PUBLIC_LOG = (Join-Path $logDir "access.json").Replace("\", "/")
$env:STOCKAGENT_PUBLIC_RUNTIME_LOG = (Join-Path $logDir "runtime.json").Replace("\", "/")
$probeInterval = [math]::Max(1, $ProbeIntervalSeconds)
$wslRetry = [math]::Max(5, $WslRetrySeconds)
$gatewayHealthUri = "http://127.0.0.1:8770/healthz"
$escapedConfig = [Regex]::Escape($config)
$wslRuntimeProcess = $null
$lastWslRuntimeAttempt = [DateTime]::MinValue
$wslBootstrapProcess = $null
$lastWslAttempt = [DateTime]::MinValue
$lastWslVerb = ""
$lastWslReason = ""
$lastGatewayRestartAttempt = [DateTime]::MinValue
$lastBackendHealthy = $null
$consecutiveBackendFailures = 0
$restartAfterFailures = 6
$restartCooldownSeconds = 120

function Write-StartupLog([string]$Message) {
    Add-Content -Path $startupLog -Value "$(Get-Date -Format o) $Message"
}

if (-not (Test-Path -LiteralPath $caddy -PathType Leaf)) {
    throw "Caddy executable does not exist: $caddy"
}
if (-not (Test-Path -LiteralPath $WslPath -PathType Leaf)) {
    throw "WSL executable does not exist: $WslPath"
}
if (-not (Test-Path -LiteralPath $config -PathType Leaf)) {
    throw "Caddy config does not exist: $config"
}
if ($DistroName -and $DistroName -notmatch '^[A-Za-z0-9._-]+$') {
    # wsl.exe invoked through ProcessStartInfo.Arguments on this host treats
    # quoted distro names literally and returns WSL_E_DISTRO_NOT_FOUND.
    # Do not silently fall back to another/default distribution.
    throw "WSL distribution name cannot be passed safely: $DistroName"
}

function Get-CaddyProcesses {
    return @(Get-CimInstance Win32_Process -Filter "Name = 'caddy.exe'" |
        Where-Object { $_.CommandLine -match $escapedConfig })
}

function Start-CaddyIfNeeded {
    if (@(Get-CaddyProcesses).Count -gt 0) {
        return
    }
    $startInfo = New-Object System.Diagnostics.ProcessStartInfo
    $startInfo.FileName = $caddy
    $startInfo.Arguments = "run --config `"$config`" --adapter caddyfile"
    $startInfo.WorkingDirectory = $InstallRoot
    $startInfo.UseShellExecute = $false
    $startInfo.CreateNoWindow = $true
    $process = [System.Diagnostics.Process]::Start($startInfo)
    Write-StartupLog "Caddy start dispatched pid=$($process.Id) config=$config"
}

function Test-GatewayBackend {
    try {
        $request = [System.Net.HttpWebRequest]::Create($gatewayHealthUri)
        $request.Method = "GET"
        $request.Timeout = 2000
        $request.ReadWriteTimeout = 2000
        $request.Proxy = $null
        $response = $request.GetResponse()
        try {
            return [int]$response.StatusCode -eq 200
        } finally {
            $response.Dispose()
        }
    } catch {
        return $false
    }
}

function Test-GatewayListener {
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $connect = $client.ConnectAsync("127.0.0.1", 8770)
        if (-not $connect.Wait(500)) {
            return $false
        }
        return $client.Connected
    } catch {
        return $false
    } finally {
        $client.Dispose()
    }
}

function Get-ExistingWslRuntime([string]$Arguments) {
    $suffix = '\s+' + [Regex]::Escape($Arguments) + '\s*$'
    $sid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
    $candidates = Get-CimInstance Win32_Process -Filter "Name = 'wsl.exe'" |
        Where-Object { $_.ExecutablePath -ieq $WslPath -and $_.CommandLine -match $suffix }
    foreach ($candidate in $candidates) {
        $owner = Invoke-CimMethod -InputObject $candidate -MethodName GetOwnerSid
        if ($owner.ReturnValue -ne 0 -or $owner.Sid -ne $sid) {
            continue
        }
        $process = $null
        try {
            $process = [Diagnostics.Process]::GetProcessById($candidate.ProcessId)
            $null = $process.Handle
            # CIM rounds the native FILETIME to microseconds.
            $difference = $process.StartTime.ToUniversalTime() - $candidate.CreationDate.ToUniversalTime()
            if ([Math]::Abs($difference.TotalMilliseconds) -lt 0.001 -and -not $process.HasExited) {
                $adopted = $process
                $process = $null
                return $adopted
            }
        } catch [ArgumentException], [InvalidOperationException] {
            # The candidate can exit while its process handle is acquired.
        } finally {
            if ($process) {
                $process.Dispose()
            }
        }
    }
}

function Ensure-WslRuntime {
    # systemd services alone do not keep a WSL instance alive.  Hold one
    # foreground WSL invocation independently of the short gateway commands.
    # Losing this child must not block gateway recovery or require an editor.
    if ($wslRuntimeProcess) {
        try {
            $exited = $wslRuntimeProcess.HasExited
        } catch {
            $exited = $true
        }
        if (-not $exited) {
            return
        }
        try {
            $exitAt = $wslRuntimeProcess.ExitTime
            $elapsed = [math]::Round(
                ($exitAt - $wslRuntimeProcess.StartTime).TotalSeconds, 3
            )
            Write-StartupLog (
                "WSL runtime holder exited pid=$($wslRuntimeProcess.Id) " +
                "exit_code=$($wslRuntimeProcess.ExitCode) " +
                "elapsed_seconds=$elapsed"
            )
        } catch {
            Write-StartupLog (
                "WSL runtime holder observation failed " +
                "error=$($_.Exception.GetType().Name)"
            )
        } finally {
            $wslRuntimeProcess.Dispose()
            $script:wslRuntimeProcess = $null
        }
    }
    $now = Get-Date
    if (($now - $lastWslRuntimeAttempt).TotalSeconds -lt $wslRetry) {
        return
    }
    $script:lastWslRuntimeAttempt = $now
    $arguments = if ($DistroName) {
        "--distribution $DistroName --exec /bin/sh -c `"exec sleep infinity`" stockagent-public-runtime"
    } else {
        "--exec /bin/sh -c `"exec sleep infinity`" stockagent-public-runtime"
    }
    try {
        $script:wslRuntimeProcess = Get-ExistingWslRuntime $arguments
        if ($wslRuntimeProcess) {
            Write-StartupLog "WSL runtime holder adopted pid=$($wslRuntimeProcess.Id) distro=$DistroName"
            return
        }
        $startInfo = New-Object System.Diagnostics.ProcessStartInfo
        $startInfo.FileName = $WslPath
        $startInfo.Arguments = $arguments
        $startInfo.UseShellExecute = $false
        $startInfo.CreateNoWindow = $true
        $script:wslRuntimeProcess = [System.Diagnostics.Process]::Start($startInfo)
        Write-StartupLog (
            "WSL runtime holder start dispatched pid=$($wslRuntimeProcess.Id) " +
            "distro=$DistroName"
        )
    } catch {
        Write-StartupLog (
            "WSL runtime holder start failed distro=$DistroName " +
            "error=$($_.Exception.GetType().Name); retrying"
        )
    }
}

function Record-WslGatewayCompletion {
    if (-not $wslBootstrapProcess) {
        return
    }
    try {
        if (-not $wslBootstrapProcess.HasExited) {
            return
        }
    } catch {
        Write-StartupLog (
            "WSL gateway completion unavailable " +
            "error=$($_.Exception.GetType().Name)"
        )
        return
    }
    try {
        $exitAt = $wslBootstrapProcess.ExitTime
        $elapsed = [math]::Round(
            ($exitAt - $wslBootstrapProcess.StartTime).TotalSeconds, 3
        )
        $observedLag = [math]::Round(((Get-Date) - $exitAt).TotalSeconds, 3)
        Write-StartupLog (
            "WSL gateway dispatch completed pid=$($wslBootstrapProcess.Id) " +
            "verb=$lastWslVerb reason=$lastWslReason " +
            "exit_code=$($wslBootstrapProcess.ExitCode) " +
            "elapsed_seconds=$elapsed observed_lag_seconds=$observedLag"
        )
    } catch {
        Write-StartupLog (
            "WSL gateway completion unavailable " +
            "error=$($_.Exception.GetType().Name)"
        )
    } finally {
        $wslBootstrapProcess.Dispose()
        $script:wslBootstrapProcess = $null
    }
}

function Request-WslGateway(
    [string]$Reason,
    [bool]$RestartService = $false
) {
    $now = Get-Date
    if ($wslBootstrapProcess -and -not $wslBootstrapProcess.HasExited) {
        return $false
    }
    if (($now - $lastWslAttempt).TotalSeconds -lt $wslRetry) {
        return $false
    }
    $verb = if ($RestartService) { "restart" } else { "start" }
    $arguments = if ($DistroName) {
        "--distribution $DistroName --exec /bin/sh -lc `"systemctl $verb --no-block stockagent-public-dashboards.service`""
    } else {
        "--exec /bin/sh -lc `"systemctl $verb --no-block stockagent-public-dashboards.service`""
    }
    try {
        $startInfo = New-Object System.Diagnostics.ProcessStartInfo
        $startInfo.FileName = $WslPath
        $startInfo.Arguments = $arguments
        $startInfo.UseShellExecute = $false
        $startInfo.CreateNoWindow = $true
        $script:wslBootstrapProcess = [System.Diagnostics.Process]::Start($startInfo)
        $script:lastWslAttempt = $now
        $script:lastWslVerb = $verb
        $script:lastWslReason = $Reason
        Write-StartupLog "WSL gateway $verb dispatched pid=$($wslBootstrapProcess.Id) distro=$DistroName reason=$Reason"
        return $true
    } catch {
        $script:lastWslAttempt = $now
        Write-StartupLog "WSL gateway dispatch failed distro=$DistroName reason=$Reason error=$($_.Exception.Message)"
        return $false
    }
}

Set-Location $InstallRoot
Ensure-WslRuntime
$null = Request-WslGateway "supervisor_start"
while ($true) {
    Ensure-WslRuntime
    Record-WslGatewayCompletion
    try {
        Start-CaddyIfNeeded
    } catch {
        Write-StartupLog "Caddy start failed error=$($_.Exception.Message); retrying"
    }
    $backendHealthy = Test-GatewayBackend
    if ($lastBackendHealthy -eq $null -or $backendHealthy -ne $lastBackendHealthy) {
        Write-StartupLog "gateway backend healthy=$backendHealthy uri=$gatewayHealthUri"
        $lastBackendHealthy = $backendHealthy
    }
    if ($backendHealthy) {
        $consecutiveBackendFailures = 0
    } else {
        $consecutiveBackendFailures += 1
        $listenerAlive = Test-GatewayListener
        if (-not $listenerAlive) {
            $null = Request-WslGateway "backend_unhealthy"
        } elseif (
            $consecutiveBackendFailures -ge $restartAfterFailures -and
            ((Get-Date) - $lastGatewayRestartAttempt).TotalSeconds -ge
                $restartCooldownSeconds
        ) {
            # A listener that accepts TCP but cannot answer /healthz is a
            # different failure from an inactive WSL service.  Allow brief
            # CPU/GIL stalls to recover, then restart exactly the read-only
            # gateway; never restart the trading engine or Discord here.
            $dispatched = Request-WslGateway `
                "backend_sustained_unresponsive" $true
            if ($dispatched) {
                $lastGatewayRestartAttempt = Get-Date
                $consecutiveBackendFailures = 0
            }
        }
    }
    Start-Sleep -Seconds $probeInterval
}
