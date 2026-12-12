$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
$request = [Console]::In.ReadToEnd() | ConvertFrom-Json
$batch = '20261004T092245-37019868fb81'
$d = "D:\stockagent-cold-primary\remote-artifact-incoming\$batch\markets.tar.zst.partial"
$e = "E:\StockAgent\migration-interrupted-carrier\$batch\markets.tar.zst.partial"
if ($request.direction -ceq 'to_e') { $source = $d; $target = $e }
elseif ($request.direction -ceq 'to_d') { $source = $e; $target = $d }
else { throw 'Unknown interrupted carrier direction' }
if ($request.sha256 -cne 'fdc9ee3fd4b656b80a0616062e8e2f30f281d4bd6d83d82bd33babe60914d89c' -or
    [long]$request.bytes -ne 30042815336 -or [long]$request.reserve -lt 32GB) {
    throw 'Interrupted carrier identity differs'
}
$partial = "$target.copying"
foreach ($path in @($source, $target, $partial)) {
    $parent = [IO.DirectoryInfo]::new([IO.Path]::GetDirectoryName($path))
    while ($null -ne $parent) {
        if ($parent.Exists -and ($parent.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
            throw 'Interrupted carrier ancestor redirected'
        }
        $parent = $parent.Parent
    }
    if ([IO.File]::Exists($path) -and ([IO.File]::GetAttributes($path) -band [IO.FileAttributes]::ReparsePoint)) {
        throw 'Interrupted carrier redirected'
    }
}
function Check-Clock($Path, $Ticks) {
    if ([IO.File]::GetLastWriteTimeUtc($Path).Ticks -ne [long]$Ticks) {
        throw 'Interrupted carrier clock changed'
    }
}
function Check-Space($Bytes) {
    $drive = [IO.DriveInfo]::new([IO.Path]::GetPathRoot($target))
    if (!$drive.IsReady -or $drive.DriveFormat -cne 'NTFS' -or
        $drive.AvailableFreeSpace -lt ([long]$request.reserve + [long]$Bytes)) {
        throw 'Interrupted carrier physical capacity wait'
    }
}
function Hash-Stream($Stream) {
    $hash = [Security.Cryptography.SHA256]::Create()
    try { return [BitConverter]::ToString($hash.ComputeHash($Stream)).Replace('-', '').ToLowerInvariant() }
    finally { $hash.Dispose() }
}
if ($request.action -ceq 'copy') {
    $size = [long]$request.bytes
    $original = [IO.FileStream]::new($source,'Open','Read','Read',4MB,'SequentialScan')
    try {
        Check-Clock $source $request.source_ticks
        if ($original.Length -ne $size) { throw 'Interrupted carrier source length changed' }
        if (![IO.File]::Exists($target)) {
            $remaining = $size
            if ([IO.File]::Exists($partial)) {
                $remaining -= [IO.FileInfo]::new($partial).Length
                if ($remaining -lt 0) { throw 'Interrupted carrier prefix too long' }
            }
            Check-Space $remaining
            $null = [IO.Directory]::CreateDirectory([IO.Path]::GetDirectoryName($target))
            if (![IO.File]::Exists($partial)) {
                [IO.File]::Open($partial, 'CreateNew').Dispose()
                Set-Acl -LiteralPath $partial -AclObject (Get-Acl -LiteralPath $source)
            }
            $out = [IO.FileStream]::new($partial,'Open','Write','None',4MB,'SequentialScan')
            try {
                if ($out.Length -ne $size - $remaining) { throw 'Interrupted carrier prefix changed' }
                $out.Position = $out.Length
                $original.Position = $out.Length
                $buffer = New-Object byte[] (8MB)
                $nextSpaceCheck = $out.Position + 256MB
                while ($remaining -gt 0) {
                    $read = $original.Read($buffer, 0, [int][Math]::Min([long]$buffer.Length, $remaining))
                    if ($read -le 0) { throw 'Interrupted carrier source truncated' }
                    $out.Write($buffer, 0, $read)
                    $remaining -= $read
                    if ($remaining -gt 0 -and $out.Position -ge $nextSpaceCheck) {
                        Check-Space $remaining
                        $nextSpaceCheck = $out.Position + 256MB
                    }
                }
                $out.Flush($true)
            } finally { $out.Dispose() }
            $staged = $partial
        } else { $staged = $target }
        $verify = [IO.FileStream]::new($staged,'Open','Read','Read',4MB,'SequentialScan')
        try {
            if ($verify.Length -ne $size -or (Hash-Stream $verify) -cne $request.sha256) {
                throw 'Interrupted carrier target SHA-256 differs'
            }
        } finally { $verify.Dispose() }
        Check-Clock $source $request.source_ticks
        if ($staged -ceq $partial) {
            [IO.File]::SetLastWriteTimeUtc($partial, [datetime]::new([long]$request.source_ticks, 'Utc'))
            [IO.File]::Move($partial, $target)
        }
        @{bytes=$size; sha256=$request.sha256; verified=$true} | ConvertTo-Json -Compress
    } finally { $original.Dispose() }
} elseif ($request.action -ceq 'retire') {
    # A destination handle denies changes through the last source unlink.
    $verified = [IO.FileStream]::new($target,'Open','Read','Read')
    try {
        $original = [IO.FileStream]::new($source,'Open','Read','Delete')
        try {
            Check-Clock $source $request.source_ticks
            Check-Clock $target $request.target_ticks
            if ($original.Length -ne [long]$request.bytes -or $verified.Length -ne $original.Length) {
                throw 'Interrupted carrier generations changed before retirement'
            }
            [IO.File]::Delete($source)
        } finally { $original.Dispose() }
    } finally { $verified.Dispose() }
    if ([IO.File]::Exists($source)) { throw 'Interrupted carrier original name still present' }
    @{retired=$true} | ConvertTo-Json -Compress
} else { throw 'Unknown interrupted carrier operation' }
