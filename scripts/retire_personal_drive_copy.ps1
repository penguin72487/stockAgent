# Only the enrolled D local working copy can be retired with this protocol.
$ErrorActionPreference='Stop'
$ProgressPreference='SilentlyContinue'
[Console]::InputEncoding=[Text.UTF8Encoding]::new($false)
[Console]::OutputEncoding=[Text.UTF8Encoding]::new($false)
$root='D:\googlesync'
function Send-Event($value) {
    [Console]::WriteLine(($value | ConvertTo-Json -Compress))
    [Console]::Out.Flush()
}
Send-Event @{state='ready';protocol='private-drive-streams-v4'}
while ($null -ne ($line=[Console]::ReadLine())) {
    $row=ConvertFrom-Json -InputObject $line
    if ($row.action -eq 'finish') { break }
    if ($row.action -ceq 'source_check') {
        if ($row.token -cnotmatch '^[0-9a-f]{32}$' -or $row.folder_id -cnotmatch '^[A-Za-z0-9_-]{10,200}$') {
            throw 'invalid_source_check'
        }
        try {
            $observed = & py.exe -3 -c 'import base64,sys;prog=sys.argv.pop(1);exec(base64.b64decode(prog))' $stockAgentSourceCheck check $row.folder_id
            if ($LASTEXITCODE -ne 0) { throw 'source_check_failed' }
            $anchor = $observed | ConvertFrom-Json -ErrorAction Stop
            if ([string]::IsNullOrWhiteSpace($anchor.root_id)) { throw 'source_check_failed' }
        } catch {
            Send-Event @{state='source_check_failed';token=$row.token}
            continue
        }
        Send-Event @{state='source_checked';token=$row.token;root_id=$anchor.root_id}
        continue
    }
    $file=$null
    try {
        if ($row.action -cne 'check' -or $row.sha -cnotmatch '^[0-9a-f]{64}$' -or
            $row.file_id -cnotmatch '^[0-9a-f]{8}:[0-9a-f]{16}$' -or $row.token -cnotmatch '^[0-9a-f]{32}$') { throw 'invalid_request' }
        $parts=([string]$row.path).Split('/')
        if (($parts | Where-Object { !$_ -or $_ -eq '..' -or $_ -eq '.' -or $_ -match '[\x00-\x1f\\:<>|"?*]|[ .]$' }).Count -gt 0) { throw 'invalid_name' }
        $p=[IO.Path]::GetFullPath([IO.Path]::Combine($root, $row.path.Replace('/','\')))
        if (!$p.StartsWith($root+'\',[StringComparison]::OrdinalIgnoreCase)) { throw 'invalid_name' }
        $file=[StockAgentPinnedArchive]::new($p,[long]$row.size,[long]$row.ticks)
        $streams=@()
        if ($row.include_streams -eq $true) { $streams=@($file.PinPrivateDriveStreams($p)) }
        $file.CheckPrivateDriveSource($p)
        if ($file.FileIdentity -cne $row.file_id) { throw 'local_generation_changed' }
        $digest=if ($row.include_streams -eq $true -and $row.size -ge 1073741824) {
            $file.HashPrivateDrive([Action[long]]{param($done) Send-Event @{state='hashing';token=$row.token;bytes=$done}})
        } else { $file.Hash() }
        if ($digest -cne $row.sha) { throw 'sha_mismatch' }
        $allocated=$file.AllocationBytes()
        $readOnly=$file.IsPrivateCopyReadOnly()
        Send-Event @{state='verified';token=$row.token;allocated=$allocated;streams=$streams;read_only=$readOnly}
        $decision=[Console]::ReadLine()
        $commit=if ($readOnly) { 'commit-readonly ' } else { 'commit ' }
        if ($decision -ceq ($commit+$row.token)) {
            $file.RetirePrivateCopy($p,$readOnly)
            $file.Dispose()
            $file=$null
            if ([IO.File]::Exists($p)) { throw 'source_name_present' }
            Send-Event @{state='retired';token=$row.token;allocated=$allocated}
        } elseif ($decision -ceq ('retain '+$row.token)) {
            Send-Event @{state='retained';token=$row.token}
        } else { throw 'no_commit' }
    } catch {
        $cause=$_.Exception.GetBaseException()
        $why=$cause.Message
        if ($cause -is [ComponentModel.Win32Exception]) {
            $why=switch ($cause.NativeErrorCode) {
                5 {'local_access_denied'}
                32 {'local_open'}
                33 {'local_open'}
                19 {'local_volume_write_protected'}
                default {'local_windows_error'}
            }
        }
        if ($why -notin @('local_path_changed','special_attributes','streams_unavailable','alternate_streams','large_named_stream','stream_open_busy',
            'invalid_request','invalid_name','local_generation_changed','local_attributes_changed','sha_mismatch','source_name_present','no_commit',
            'local_access_denied','local_open','local_volume_write_protected','local_windows_error')) {
            $why='local_open_or_generation'
        }
        Send-Event @{state='protected';token=$row.token;reason=$why}
    } finally { if ($null -ne $file) { $file.Dispose() } }
}
