# Immutable CAS and explicitly scoped closed benchmark reports.
$ErrorActionPreference='Stop'
[Diagnostics.Process]::GetCurrentProcess().PriorityClass='Idle'
Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public static class ColdTierAllocation {
 public static string FullSha256(string path, long expected) {
   var buffer=new byte[1024*1024];
   using(var file=new System.IO.FileStream(path,System.IO.FileMode.Open,System.IO.FileAccess.Read,
           System.IO.FileShare.Read,buffer.Length,System.IO.FileOptions.SequentialScan))
   using(var hash=new System.Security.Cryptography.SHA256Cng()) {
     if(file.Length!=expected) throw new System.IO.IOException("Immutable size changed before hash");
     long total=0; int n;
     while((n=file.Read(buffer,0,buffer.Length))>0) {
       hash.TransformBlock(buffer,0,n,buffer,0); total+=n;
     }
     hash.TransformFinalBlock(buffer,0,0);
     if(total!=expected || file.Length!=expected) throw new System.IO.IOException("Incomplete immutable read");
     return BitConverter.ToString(hash.Hash).Replace("-","").ToLowerInvariant();
   }
 }
 [DllImport("Wofutil.dll", CharSet=CharSet.Unicode)]
 private static extern int WofIsExternalFile(string path, [MarshalAs(UnmanagedType.Bool)] out bool external,
   out uint provider, IntPtr info, ref uint length);
 public static string Codec(string path) {
   bool external; uint provider; uint length=64;
   IntPtr info=Marshal.AllocHGlobal((int)length);
   try {
     int status=WofIsExternalFile(path,out external,out provider,info,ref length);
     if(status<0) Marshal.ThrowExceptionForHR(status);
     if(!external) return "none";
     if(provider!=2 || length>64 || length<8) throw new InvalidOperationException("Unknown external backing");
     switch(Marshal.ReadInt32(info)) {
       case 0: return "XPRESS4K";
       case 1: return "LZX";
       case 2: return "XPRESS8K";
       case 3: return "XPRESS16K";
       default: throw new InvalidOperationException("Unknown file compression");
     }
   } finally { Marshal.FreeHGlobal(info); }
 }
 [DllImport("kernel32.dll", CharSet=CharSet.Unicode, SetLastError=true)]
 public static extern uint GetCompressedFileSizeW(string name, out uint high);
 [DllImport("kernel32.dll", CharSet=CharSet.Unicode, SetLastError=true)]
 private static extern bool GetDiskFreeSpaceW(string root, out uint sectors, out uint sectorBytes, out uint free, out uint total);
 public static long ClusterBytes(string root) {
   uint sectors, bytes, free, total;
   if(!GetDiskFreeSpaceW(root,out sectors,out bytes,out free,out total)) throw new System.ComponentModel.Win32Exception();
   return (long)sectors*bytes;
 }
 public static long RoundAllocation(long size,long cluster) { return checked((size+cluster-1)/cluster*cluster); }
 public static long Bytes(string name) {
   uint high; uint low=GetCompressedFileSizeW(name,out high);
   if(low==0xffffffff && Marshal.GetLastWin32Error()!=0) throw new System.ComponentModel.Win32Exception();
   return ((long)high<<32)|low;
 }
}
'@
function Invoke-ColdTierRequest($request) {
$results=@()
$benchmark=$request.purpose -ceq 'closed_benchmark_report_capacity'
$pressure=$request.purpose -ceq 'registered_archive_capacity' -or $benchmark
if($pressure){[Diagnostics.Process]::GetCurrentProcess().PriorityClass='BelowNormal'}
$verifyOnly=$pressure -and $request.verify_only -eq $true
$selectedCodec=if($pressure){'XPRESS16K'}else{'LZX'}
foreach($row in $request.objects){
  if($benchmark){
    $closedRoot = 'D:\.stockagent-workflow-speed-20261021\artifacts\benchmarks\'
    $closedReports = @(
      'round38\full_trial_2_candidate_original_view\evidence_manifest.json',
      'round61\selected_paths.jsonl','round61\candidate_paths.jsonl',
      'round78\full_trial_0_baseline\reported_metrics.csv','round78\full_trial_0_baseline\evidence_manifest.json',
      'round89\fixed_plan.json','round142\fixed_plan.json',
      'round128\observation.json','round131\observation.json',
      'round142\full_trial_0_baseline\evidence_manifest.json','round142\full_trial_0_baseline\benchmark_receipts.csv'
    )
    if(!$row.path.StartsWith($closedRoot,[StringComparison]::Ordinal)){throw 'Unregistered closed benchmark root'}
    $relativeReport = $row.path.Substring($closedRoot.Length)
    if(($closedReports -cnotcontains $relativeReport -and $relativeReport -cnotmatch '^round[1-9][0-9]{0,2}\\collection_full\\(?:speed_samples\.jsonl|evidence_manifest\.json|reported_metrics\.csv|benchmark_receipts\.csv|speed_summary\.csv)$') -or
       $row.sha256 -cnotmatch '^[0-9a-f]{64}$'){
      throw 'Unregistered closed benchmark report'
    }
  }elseif($row.path -cnotmatch '^D:\\stockagent-cold-primary\\packed\\(?:\.local-state\\private-history\\)?objects\\(?<family>blobs|packs)\\(?<prefix>[0-9a-f]{2})\\(?<sha>[0-9a-f]{64})\.(?<ext>blob|zip)$'){
    throw 'Noncanonical cold object'
  }elseif(($Matches.family -eq 'packs' -and (!$pressure -or $Matches.ext -ne 'zip')) -or
     ($Matches.family -eq 'blobs' -and $Matches.ext -ne 'blob') -or
     $Matches.sha -cne $row.sha256 -or $Matches.prefix -cne $row.sha256.Substring(0,2)){
    throw 'Cold object path identity differs'
  }
  $source=Get-Item -LiteralPath $row.path -Force
  if($source.PSIsContainer -or $source.Length -ne $row.bytes){throw 'Cold object size differs'}
  $mtime=$source.LastWriteTimeUtc.Ticks
  $before=[ColdTierAllocation]::Bytes($row.path)
  $previous=[ColdTierAllocation]::Codec($row.path)
  if($pressure){
    if(@($request.objects).Count -ne 1 -or $row.bytes -le 0 -or [long]$request.floor_bytes -le 0 -or
       $mtime -ne [long]$row.mtime_ticks -or [IO.Path]::GetFullPath($row.path) -cne $row.path){
      throw 'Capacity operation source generation differs'
    }
    $parent=$source.Directory
    while($null -ne $parent){
      if(!$parent.Exists -or ($parent.Attributes -band [IO.FileAttributes]::ReparsePoint)){throw 'Redirected cold directory'}
      $parent=$parent.Parent
    }
    if($previous -eq 'none' -and ($source.Attributes -band ([IO.FileAttributes]::ReparsePoint -bor [IO.FileAttributes]::Encrypted -bor [IO.FileAttributes]::SparseFile -bor [IO.FileAttributes]::Compressed))){
      throw 'Existing physical encoding requires its own owner'
    }
    $drive=[IO.DriveInfo]::new('D')
    # compact can keep a compressed representation while rebuilding the
    # original when savings fail the threshold. Budget both temporary writes.
    $allocation=[ColdTierAllocation]::RoundAllocation([long]$row.bytes,[ColdTierAllocation]::ClusterBytes('D:\'))
    $encodingRequired=[long]$request.floor_bytes+2*$allocation
    if(!$drive.IsReady -or $drive.DriveType -ne 'Fixed' -or $drive.DriveFormat -ne 'NTFS' -or
       (!$verifyOnly -and $previous -eq 'none' -and $drive.AvailableFreeSpace -lt $encodingRequired)){
      throw 'Insufficient reserved temporary encoding space'
    }
  }
  if($pressure -and !$verifyOnly -and $request.skip_stable -eq $true -and $previous -ne 'none'){
    $after=Get-Item -LiteralPath $row.path -Force
    if($after.Length -ne $row.bytes -or $after.LastWriteTimeUtc.Ticks -ne $mtime -or
       [ColdTierAllocation]::Codec($row.path) -cne $previous -or [ColdTierAllocation]::Bytes($row.path) -ne $before){
      throw 'Existing physical encoding changed during the probe'
    }
    $results+=@{sha256=$row.sha256;bytes=[long]$row.bytes;before_allocated_bytes=$before;
      after_allocated_bytes=$before;codec=$previous;previous_codec=$previous;already_stable=$true;
      stable_metadata_only=$true;native_full_sha_verified=$false;native_session=$capacitySessionIdentity}
    continue
  }
  $whole=[Diagnostics.Stopwatch]::StartNew()
  $sha=[ColdTierAllocation]::FullSha256($row.path,[long]$row.bytes)
  if($sha -ne $row.sha256){throw 'Original CAS SHA differs'}
  $originalHashSeconds=$whole.Elapsed.TotalSeconds
  $timer=[Diagnostics.Stopwatch]::StartNew()
  $stable=if($pressure){$previous -ne 'none'}else{$previous -eq 'LZX'}
  if(!$stable -and !$verifyOnly){
    if($pressure -and [IO.DriveInfo]::new('D').AvailableFreeSpace -lt $encodingRequired){
      throw 'Insufficient reserved temporary encoding space after source hash'
    }
    $details=& "$env:SystemRoot\System32\compact.exe" /C /F /A /Q "/EXE:$selectedCodec" $row.path 2>&1
    if($LASTEXITCODE -ne 0){throw 'Transparent compression rejected'}
  }
  $encoded=[ColdTierAllocation]::Bytes($row.path)
  $keep=($verifyOnly -or $stable -or ($before -gt 0 -and ($before-$encoded)/[double]$before -ge $request.minimum_saving_ratio))
  if(-not $keep){
    if($previous -eq 'none'){
      $details=& "$env:SystemRoot\System32\compact.exe" /U /A /Q /EXE $row.path 2>&1
    }else{
      $details=& "$env:SystemRoot\System32\compact.exe" /C /F /A /Q "/EXE:$previous" $row.path 2>&1
    }
    if($LASTEXITCODE -ne 0){throw 'Nonbeneficial compression rollback rejected'}
  }
  $codecSeconds=$timer.Elapsed.TotalSeconds
  if(!$stable -and !$verifyOnly){
    $sha=[ColdTierAllocation]::FullSha256($row.path,[long]$row.bytes)
  }
  $after=Get-Item -LiteralPath $row.path -Force
  if($sha -ne $row.sha256 -or $after.Length -ne $row.bytes -or $after.LastWriteTimeUtc.Ticks -ne $mtime){
    throw 'Original bytes or source clock changed'
  }
  $timer.Stop()
  $finalBytes=[ColdTierAllocation]::Bytes($row.path)
  $finalCodec=[ColdTierAllocation]::Codec($row.path)
  if($pressure){
    $expectedCodec=if(!$verifyOnly -and !$stable -and $keep){$selectedCodec}else{$previous}
    if($finalCodec -ne $expectedCodec){throw 'Physical encoding verification differs'}
    $cluster=[ColdTierAllocation]::ClusterBytes('D:\')
    $before=[ColdTierAllocation]::RoundAllocation($before,$cluster)
    $finalBytes=[ColdTierAllocation]::RoundAllocation($finalBytes,$cluster)
  }
  $results+=@{sha256=$row.sha256;bytes=[long]$row.bytes;before_allocated_bytes=$before;
    after_allocated_bytes=$finalBytes;codec=$finalCodec;
    previous_codec=$previous;already_stable=$stable;
    native_full_sha_verified=$true;seconds=$timer.Elapsed.TotalSeconds;
    original_hash_seconds=$originalHashSeconds;codec_seconds=$codecSeconds;
    final_hash_seconds=($timer.Elapsed.TotalSeconds-$codecSeconds);whole_seconds=$whole.Elapsed.TotalSeconds}
  if($stockagentCapacitySession -eq $true){$results[-1]['native_session']=$capacitySessionIdentity}
}
@{results=$results} | ConvertTo-Json -Compress -Depth 4
}
if($stockagentCapacitySession -eq $true){
  $capacitySessionIdentity=[Guid]::NewGuid().ToString('N')
  [Console]::Out.WriteLine('stockagent.ntfs.capacity.ready.v1')
  [Console]::Out.Flush()
  while($null -ne ($line=[Console]::In.ReadLine())){
    $request=$line | ConvertFrom-Json
    if($request.purpose -cnotin @('registered_archive_capacity','closed_benchmark_report_capacity')){
      throw 'Unregistered capacity request'
    }
    [Console]::Out.WriteLine((Invoke-ColdTierRequest $request))
    [Console]::Out.Flush()
  }
}else{
  Invoke-ColdTierRequest ([Console]::In.ReadToEnd() | ConvertFrom-Json)
}
