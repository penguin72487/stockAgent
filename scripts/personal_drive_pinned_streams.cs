public sealed partial class StockAgentPinnedArchive {
    [DllImport("kernel32.dll", SetLastError=true)]
    private static extern bool SetFileInformationByHandle(SafeFileHandle h, int kind, ref uint flags, uint size);
    public bool IsPrivateCopyReadOnly() { return (ReadInfo().attrs & 1u) != 0; }
    public void RetirePrivateCopy(string expectedPath, bool readOnlyRecorded) {
        CheckPrivateDriveSource(expectedPath);
        CheckPinnedGeneration();
        if (IsPrivateCopyReadOnly() != readOnlyRecorded)
            throw new IOException("local_attributes_changed");
        if (!readOnlyRecorded) {
            DeletePinnedSource();
            return;
        }
        // FileDispositionInfoEx acts on this exclusive handle. No pathname
        // chmod, ownership change, sharing override or ACL edit is needed.
        uint flags = 0x1u | 0x10u; // DELETE | IGNORE_READONLY_ATTRIBUTE
        if (!SetFileInformationByHandle(handle, 21, ref flags, sizeof(uint)))
            throw new Win32Exception(Marshal.GetLastWin32Error());
    }
    public string HashPrivateDrive(Action<long> progress) {
        source.Position=0;
        var timer=System.Diagnostics.Stopwatch.StartNew();
        var buffer=new byte[1024*1024];
        using (var sha=SHA256.Create()) {
            int n;
            while ((n=source.Read(buffer,0,buffer.Length))!=0) {
                sha.TransformBlock(buffer,0,n,null,0);
                if (timer.Elapsed.TotalSeconds>=15) {
                    progress(source.Position);
                    timer.Restart();
                }
            }
            sha.TransformFinalBlock(buffer,0,0);
            return Hex(sha.Hash);
        }
    }
    [DllImport("kernel32.dll", SetLastError=true)]
    private static extern bool GetFileInformationByHandleEx(SafeFileHandle h, int kind, IntPtr info, uint size);
    [DllImport("kernel32.dll", CharSet=CharSet.Unicode, SetLastError=true)]
    private static extern uint GetFinalPathNameByHandle(SafeFileHandle h, System.Text.StringBuilder path, uint size, uint flags);
    private void CheckPrivateDrivePath(string expectedPath) {
        var path = new System.Text.StringBuilder(32768);
        uint n = GetFinalPathNameByHandle(handle, path, (uint)path.Capacity, 0);
        if (n == 0 || n >= path.Capacity || !String.Equals(path.ToString(), @"\\?\" + expectedPath, StringComparison.OrdinalIgnoreCase))
            throw new IOException("local_path_changed");
        if ((ReadInfo().attrs & (0x400u | 0x1000u | 0x4000u | 0x40000u | 0x400000u)) != 0)
            throw new IOException("special_attributes");
    }
    private System.Collections.Generic.SortedDictionary<string,long> StreamSizes() {
        var entries = new System.Collections.Generic.SortedDictionary<string,long>(StringComparer.Ordinal);
        IntPtr streams = Marshal.AllocHGlobal(65536);
        try {
            if (!GetFileInformationByHandleEx(handle, 7, streams, 65536))
                throw new IOException("streams_unavailable");
            int offset = 0;
            while (offset <= 65536-24) {
                IntPtr item = IntPtr.Add(streams, offset);
                int next = Marshal.ReadInt32(item, 0), length = Marshal.ReadInt32(item, 4);
                long size = Marshal.ReadInt64(item, 8);
                if (size < 0 || length < 14 || length % 2 != 0 || length > 65536-offset-24)
                    throw new IOException("streams_unavailable");
                string name = Marshal.PtrToStringUni(IntPtr.Add(item, 24), length/2);
                if (name[0] != ':' || !name.EndsWith(":$DATA",StringComparison.Ordinal) || entries.ContainsKey(name))
                    throw new IOException("streams_unavailable");
                entries.Add(name,size);
                if (next == 0) break;
                if (next < 24+length || next > 65536-24-offset) throw new IOException("streams_unavailable");
                offset += next;
            }
            long main;
            if (!entries.TryGetValue("::$DATA", out main) || main != Size) throw new IOException("streams_unavailable");
            entries.Remove("::$DATA");
            return entries;
        } finally { Marshal.FreeHGlobal(streams); }
    }
    public sealed class NamedStream { public string name; public string data; public long size; }
    private System.Collections.Generic.Dictionary<string, FileStream> namedHandles =
        new System.Collections.Generic.Dictionary<string,FileStream>(StringComparer.Ordinal);
    public NamedStream[] PinPrivateDriveStreams(string expectedPath) {
        CheckPrivateDrivePath(expectedPath);
        var sizes = StreamSizes();
        var result = new System.Collections.Generic.List<NamedStream>();
        long total = 0;
        foreach (var pair in sizes) {
            if (pair.Value > 1024*1024-total || result.Count>=32) throw new IOException("large_named_stream");
            total += pair.Value;
            string name = pair.Key.Substring(1,pair.Key.Length-7);
            if (name.Length==0 || name.IndexOfAny(new char[]{':','/','\\','\0'})>=0) throw new IOException("streams_unavailable");
            var alternate = CreateFile(expectedPath+":"+name,0x80000000u,4,IntPtr.Zero,3,0x08200000u,IntPtr.Zero);
            if (alternate.IsInvalid) { alternate.Dispose(); throw new IOException("stream_open_busy"); }
            FileStream f;
            try {
                Info info;
                if (!GetFileInformationByHandle(alternate,out info) || info.volume!=initial.volume ||
                    info.indexLow!=initial.indexLow || info.indexHigh!=initial.indexHigh)
                    throw new IOException("local_generation_changed");
                f = new FileStream(alternate,FileAccess.Read);
            } catch { alternate.Dispose(); throw; }
            namedHandles.Add(pair.Key,f);
            if (f.Length!=pair.Value) throw new IOException("streams_unavailable");
            var bytes = new byte[(int)pair.Value];
            int pos=0;
            while (pos<bytes.Length) {
                int n=f.Read(bytes,pos,bytes.Length-pos);
                if(n==0) throw new EndOfStreamException();
                pos+=n;
            }
            result.Add(new NamedStream{name=name,size=bytes.Length,data=Convert.ToBase64String(bytes)});
        }
        return result.ToArray();
    }
    public void CheckPrivateDriveSource(string expectedPath) {
        CheckPrivateDrivePath(expectedPath);
        var sizes = StreamSizes();
        if (sizes.Count != namedHandles.Count) throw new IOException("alternate_streams");
        foreach (var pair in sizes) {
            FileStream f;
            if (!namedHandles.TryGetValue(pair.Key,out f) || f.Length!=pair.Value) throw new IOException("alternate_streams");
        }
    }
    partial void ReleasePrivateDriveStreams() {
        foreach (var f in namedHandles.Values) f.Dispose();
        namedHandles.Clear();
    }
}
