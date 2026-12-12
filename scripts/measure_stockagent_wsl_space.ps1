param([Parameter(Mandatory=$true)][string]$DistroName)
$ErrorActionPreference = 'Stop'
Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public static class StockAgentRecoveryAllocation {
 [DllImport("kernel32.dll", CharSet=CharSet.Unicode, SetLastError=true)]
 public static extern uint GetCompressedFileSizeW(string path, out uint high);
}
'@
$matches = @(Get-ChildItem 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Lxss' |
    Get-ItemProperty | Where-Object { $_.DistributionName -eq $DistroName -and $_.Version -eq 2 })
if ($matches.Count -ne 1) { throw 'WSL distribution is not unique' }
$entry = $matches[0]
$name = if ($entry.PSObject.Properties['VhdFileName']) { $entry.VhdFileName } else { 'ext4.vhdx' }
$vhd = Get-Item -LiteralPath (Join-Path $entry.BasePath $name)
if ($vhd.PSDrive.Name -ne 'C' -or $vhd.Extension -ne '.vhdx' -or
    ($vhd.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) { throw 'Unexpected native VHDX origin' }
[uint32]$high = 0
$low = [StockAgentRecoveryAllocation]::GetCompressedFileSizeW($vhd.FullName, [ref]$high)
if ($low -eq [uint32]::MaxValue -and [Runtime.InteropServices.Marshal]::GetLastWin32Error() -ne 0) {
    throw 'Native allocation unavailable'
}
$output = [ordered]@{
    observed_at = [DateTimeOffset]::Now.ToString('o')
    distribution = $DistroName
    vhdx_logical_bytes = $vhd.Length
    vhdx_allocated_bytes = ([uint64]$high * 4294967296) + [uint64]$low
    windows_volume_free_bytes = [ordered]@{}
}
Get-CimInstance Win32_LogicalDisk | Where-Object { $_.DeviceID -in 'C:', 'D:', 'E:' } |
    ForEach-Object { $output.windows_volume_free_bytes[$_.DeviceID] = $_.FreeSpace }
$output | ConvertTo-Json -Depth 3 -Compress
