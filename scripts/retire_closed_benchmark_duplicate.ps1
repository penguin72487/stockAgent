# Invoked by the local testing-disposition owner after loading the existing pinned archive types.
$ErrorActionPreference='Stop'
$ProgressPreference='SilentlyContinue'
[Console]::InputEncoding=[Text.UTF8Encoding]::new($false)
[Console]::OutputEncoding=[Text.UTF8Encoding]::new($false)
$root='D:\.stockagent-workflow-speed-20261021\artifacts\benchmarks'
function Get-BoundBenchmarkFile([string]$relative) {
    if ($relative -cnotmatch '^round[0-9]+/[A-Za-z0-9_. /-]+$' -or $relative.Split('/') -contains '..' -or $relative.Split('/') -contains '.') { throw 'Invalid benchmark-relative path' }
    $p=[IO.Path]::GetFullPath([IO.Path]::Combine($root,$relative.Replace('/','\')))
    if (!$p.StartsWith($root+'\',[StringComparison]::OrdinalIgnoreCase)) { throw 'Outside historical benchmark directory' }
    $d=[IO.DirectoryInfo]::new([IO.Path]::GetDirectoryName($p))
    while ($null -ne $d) {
        if (!$d.Exists -or ($d.Attributes -band [IO.FileAttributes]::ReparsePoint)) { throw 'Benchmark parent is missing or redirected' }
        $d=$d.Parent
    }
    if (([IO.File]::GetAttributes($p) -band ([IO.FileAttributes]::ReparsePoint -bor [IO.FileAttributes]::Directory))) { throw 'Not a regular benchmark file' }
    return $p
}
function Assert-OneStream([string]$path,[long]$size) {
    $streams=@(Get-Item -LiteralPath $path -Stream * -ErrorAction Stop)
    if ($streams.Count -ne 1 -or $streams[0].Stream -ne ':$DATA' -or $streams[0].Length -ne $size) { throw 'Unexpected NTFS stream or length' }
}
function Send-Event($object) {
    [Console]::WriteLine(($object | ConvertTo-Json -Depth 3 -Compress))
    [Console]::Out.Flush()
}
$keep=$null
$binding=$null
try {
    Send-Event @{state='ready'}
    while ($null -ne ($line=[Console]::ReadLine())) {
        $row=ConvertFrom-Json -InputObject $line
        if ($row.action -eq 'finish') { break }
        $source=$null
        try {
            if ($row.action -notin @('check','retire') -or $row.sha -cnotmatch '^[a-f0-9]{64}$' -or $row.token -cnotmatch '^[a-f0-9]{32}$') { throw 'Invalid bound request' }
            $p=Get-BoundBenchmarkFile $row.target
            $donor=Get-BoundBenchmarkFile $row.keep
            if ($p -ieq $donor) { throw 'A donor cannot be retired' }
            $key=$donor+'|'+$row.sha
            if ($binding -cne $key) {
                if ($null -ne $keep) { $keep.Dispose(); $keep=$null }
                $binding=$null
                Assert-OneStream $donor $row.bytes
                $keep=[StockAgentPinnedDestination]::new($donor,[long]$row.bytes)
                if ($keep.Hash() -cne $row.sha) { throw 'Retained original SHA-256 changed' }
                $binding=$key
            }
            Assert-OneStream $p $row.bytes
            $source=[StockAgentPinnedArchive]::new($p,[long]$row.bytes,[long]$row.ticks)
            if ($source.FileIdentity -cne $row.file_id -or $source.Hash() -cne $row.sha) { throw 'Source identity or SHA-256 changed' }
            $allocated=$source.AllocationBytes()
            Send-Event @{state='verified';token=$row.token;allocated=$allocated}
            $reply=[Console]::ReadLine()
            if ($reply -ceq ('commit '+$row.token) -and $row.action -eq 'retire') {
                $source.DeletePinnedSource()
                $source.Dispose();$source=$null
                if ([IO.File]::Exists($p) -or ![IO.File]::Exists($donor)) { throw 'Removal or donor path readback failed' }
                Send-Event @{state='retired';token=$row.token;allocated=$allocated}
            } elseif ($reply -ceq ('retain '+$row.token)) {
                Send-Event @{state='retained';token=$row.token}
            } else { throw 'Missing bound decision' }
        } catch {
            Send-Event @{state='protected';token=$row.token;reason=$_.Exception.GetBaseException().Message}
        } finally { if ($null -ne $source) { $source.Dispose() } }
    }
} finally { if ($null -ne $keep) { $keep.Dispose() } }
