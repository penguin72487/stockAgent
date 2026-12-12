param(
    [Parameter(Mandatory=$true)][string]$OutputPath,
    [ValidateRange(2,30)][int]$Samples=5,
    [ValidateRange(1,10)][int]$IntervalSeconds=2
)
$ErrorActionPreference='Stop'
if (Test-Path -LiteralPath $OutputPath) { throw 'Preserve existing sampling receipt' }
$parent=Split-Path -Parent $OutputPath
if (-not (Test-Path -LiteralPath $parent)) { New-Item -ItemType Directory -Path $parent | Out-Null }
$started=Get-Date
$selfBefore=(Get-Process -Id $PID).TotalProcessorTime.TotalSeconds
$paths=@(
    '\Processor(_Total)\% Processor Time',
    '\Processor(_Total)\% Privileged Time',
    '\Hyper-V Hypervisor Logical Processor(_Total)\% Total Run Time',
    '\Hyper-V Hypervisor Logical Processor(_Total)\% Guest Run Time',
    '\Hyper-V Hypervisor Logical Processor(_Total)\% Hypervisor Run Time',
    '\Hyper-V Hypervisor Root Virtual Processor(_Total)\% Total Run Time',
    '\Hyper-V Hypervisor Virtual Processor(*)\% Total Run Time',
    '\Hyper-V Hypervisor Virtual Processor(*)\% Guest Run Time',
    '\Hyper-V Hypervisor Virtual Processor(*)\% Hypervisor Run Time'
)
$counterErrors=@()
$captures=@(Get-Counter -Counter $paths -SampleInterval $IntervalSeconds -MaxSamples $Samples `
    -ErrorAction SilentlyContinue -ErrorVariable +counterErrors)
$observations=@($captures | ForEach-Object {
    [PSCustomObject]@{time=$_.Timestamp.ToString('o');counters=@($_.CounterSamples | ForEach-Object {
        [PSCustomObject]@{path=$_.Path;instance=$_.InstanceName;status=$_.Status;
            value=$(if ($_.Status -eq 0) {$_.CookedValue} else {$null})}
    })}
})
$self=Get-Process -Id $PID
$result=[PSCustomObject]@{
    schema_version=1;started=$started.ToString('o');finished=(Get-Date).ToString('o');
    logical_cpus=[Environment]::ProcessorCount;observations=$observations;
    counter_errors=@($counterErrors | ForEach-Object {$_.ToString()});
    wsl_processes=@(Get-Process -Name vmmemWSL -ErrorAction SilentlyContinue |
        Select-Object Id,WorkingSet64,PrivateMemorySize64);
    sampler_cpu_seconds=$self.TotalProcessorTime.TotalSeconds-$selfBefore;
    sampler_peak_working_set=$self.PeakWorkingSet64;
    scope='Finite read-only sample. Root Processor counters are not physical CPU usage under Hyper-V. Logical Processor Total Run Time is the physical non-idle measure; root and guest partitions are separate. Invalid counters remain null.'
}
$result | ConvertTo-Json -Depth 8 | Set-Content -Encoding UTF8 -LiteralPath $OutputPath
Write-Host ('Saved: '+$OutputPath)
