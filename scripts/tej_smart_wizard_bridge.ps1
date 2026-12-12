<#
One scoped, serial desktop query. Does not log in, read credentials/comments,
save settings, change Office/TEJ policies, write worksheets, or close a workbook.
Plan reads the vendor's current company/date axes. Download reads a bounded
complete native MSAA Preview grid, preserving exact VENDOR DISPLAY STRINGS.
This is not an Excel Value2 export or proof of underlying numeric precision.
All dates describe the Smart Wizard query grid, NOT proven native observations
or publication times. Run only against an explicitly selected scratch query.
#>
param(
    [Parameter(Mandatory=$true)][string]$Request,
    [Parameter(Mandatory=$true)][string]$Output,
    [Parameter(Mandatory=$true)][int]$TejProcessId,
    [Parameter(Mandatory=$true)][long]$ExpectedWindow,
    [Parameter(Mandatory=$true)][string]$ExpectedTitle,
    [Parameter(Mandatory=$true)][string]$ExpectedWorkbook,
    [Parameter(Mandatory=$true)][long]$ExpectedExcelWindow
)
$ErrorActionPreference='Stop'
$bridgeClock=[Diagnostics.Stopwatch]::StartNew()
[Console]::OutputEncoding=[Text.UTF8Encoding]::new($false)
Add-Type -AssemblyName UIAutomationClient
Add-Type -AssemblyName UIAutomationTypes
Add-Type -AssemblyName System.Windows.Forms
Add-Type -AssemblyName Accessibility
function Compile-TejNativeHelper([string]$AssemblyOutput) {
    $compileOptions=@{}
    if($AssemblyOutput){$compileOptions.OutputAssembly=$AssemblyOutput;$compileOptions.OutputType='Library'}
Add-Type -TypeDefinition @'
using System;
using System.Text;
using System.Runtime.InteropServices;
public static class TejBridgeNative {
    public const string InputContract="owned_edit_messages_acknowledged_date_model_no_foreground_v6";
    public const string SubmissionContract="owned_msaa_default_action_once_no_foreground_result_transition_v2";
    private static int previewStarted,previewActionState;
    public delegate bool ChildCallback(IntPtr h,IntPtr state);
    [StructLayout(LayoutKind.Sequential)] public struct Rect {public int Left,Top,Right,Bottom;}
    [StructLayout(LayoutKind.Sequential)] public struct Point {public int X,Y;public Point(int x,int y){X=x;Y=y;}}
    [StructLayout(LayoutKind.Sequential)] public struct Gui {public int Size;public uint Flags;public IntPtr Active,Focus,Capture,Menu,Move,Caret;public int L,T,R,B;}
    [StructLayout(LayoutKind.Sequential)] public struct NativeMsg {public IntPtr Hwnd;public uint Id;public UIntPtr WParam;public IntPtr LParam;public uint Time;public Point Position;public uint Private;}
    [DllImport("user32.dll")] public static extern bool IsChild(IntPtr p,IntPtr c);
    [DllImport("user32.dll")] public static extern bool IsWindow(IntPtr h);
    [DllImport("user32.dll")] private static extern bool EnumChildWindows(IntPtr h,ChildCallback callback,IntPtr state);
    [DllImport("user32.dll")] private static extern bool EnumWindows(ChildCallback callback,IntPtr state);
    [DllImport("user32.dll",CharSet=CharSet.Unicode)] private static extern int GetClassNameW(IntPtr h,StringBuilder value,int limit);
    [DllImport("user32.dll",CharSet=CharSet.Unicode)] private static extern int GetWindowTextW(IntPtr h,StringBuilder value,int limit);
    public static string WindowTitle(long h) {
        // Top-level captions only. Cross-process GetWindowText reads the
        // cached caption without waiting for a hung application or UIA proxy.
        var value=new StringBuilder(512);GetWindowTextW(new IntPtr(h),value,value.Capacity);return value.ToString();
    }
    public static string WindowClass(long h) {
        var value=new StringBuilder(256);GetClassNameW(new IntPtr(h),value,value.Capacity);return value.ToString();
    }
    public static void AssertControlScope(long root,long control,int expectedPid,string title) {
        // Fresh native identity on EVERY operation; never cache a mutable
        // ownership verdict. Avoid two redundant cross-process UIA properties
        // for the same pinned root on every list/control/message read.
        var r=new IntPtr(root);var c=new IntPtr(control);uint rp,cp;
        GetWindowThreadProcessId(r,out rp);GetWindowThreadProcessId(c,out cp);
        if(!IsWindow(r)||!IsWindow(c)||rp!=expectedPid||cp!=expectedPid||
           (c!=r&&!IsChild(r,c))||WindowTitle(root)!=title)
            throw new Exception("Query identity or control owner changed");
    }
    [DllImport("user32.dll")] public static extern bool IsWindowVisible(IntPtr h);
    [DllImport("user32.dll")] public static extern bool IsWindowEnabled(IntPtr h);
    [DllImport("user32.dll")] public static extern bool IsHungAppWindow(IntPtr h);
    [DllImport("user32.dll")] public static extern bool IsIconic(IntPtr h);
    [DllImport("user32.dll")] public static extern bool ShowWindow(IntPtr h,int c);
    [DllImport("user32.dll")] public static extern uint GetWindowThreadProcessId(IntPtr h,out uint p);
    [DllImport("user32.dll")] public static extern IntPtr GetParent(IntPtr h);
    [DllImport("user32.dll")] public static extern IntPtr GetWindow(IntPtr h,uint command);
    [DllImport("user32.dll",CharSet=CharSet.Unicode)] public static extern bool PostMessageW(IntPtr h,uint m,IntPtr w,IntPtr l);
    [DllImport("user32.dll")] public static extern int GetDlgCtrlID(IntPtr h);
    [DllImport("user32.dll")] public static extern int GetWindowLong(IntPtr h,int index);
    [DllImport("user32.dll")] public static extern bool GetWindowRect(IntPtr h,out Rect r);
    [DllImport("user32.dll")] public static extern IntPtr SetThreadDpiAwarenessContext(IntPtr c);
    [DllImport("user32.dll")] public static extern IntPtr GetForegroundWindow();
    [DllImport("user32.dll")] private static extern bool SetForegroundWindow(IntPtr h);
    [DllImport("user32.dll")] private static extern IntPtr SetFocus(IntPtr h);
    [DllImport("user32.dll")] private static extern bool AttachThreadInput(uint a,uint b,bool attach);
    [DllImport("user32.dll")] private static extern bool PeekMessageW(out NativeMsg message,IntPtr window,uint minimum,uint maximum,uint remove);
    [DllImport("kernel32.dll")] private static extern uint GetCurrentThreadId();
    [DllImport("user32.dll")] private static extern IntPtr WindowFromPoint(Point p);
    [DllImport("user32.dll")] private static extern IntPtr GetAncestor(IntPtr h,uint f);
    [DllImport("user32.dll")] private static extern bool GetGUIThreadInfo(uint thread,ref Gui info);
    [DllImport("user32.dll",CharSet=CharSet.Unicode)] private static extern IntPtr SendMessageTimeoutW(IntPtr h,uint m,IntPtr w,IntPtr l,uint f,uint t,out IntPtr r);
    [DllImport("user32.dll",CharSet=CharSet.Unicode,EntryPoint="SendMessageTimeoutW")] private static extern IntPtr ReadText(IntPtr h,uint m,IntPtr w,StringBuilder l,uint f,uint t,out IntPtr r);
    [DllImport("user32.dll",CharSet=CharSet.Unicode,EntryPoint="SendMessageTimeoutW")] private static extern IntPtr WriteText(IntPtr h,uint m,IntPtr w,string l,uint f,uint t,out IntPtr r);
    [DllImport("oleacc.dll")] private static extern int AccessibleObjectFromWindow(IntPtr h,uint id,ref Guid iid,[MarshalAs(UnmanagedType.Interface)]out Accessibility.IAccessible a);
    public static long Message(long h,uint m,long w,long l) {
        IntPtr r;if(SendMessageTimeoutW(new IntPtr(h),m,new IntPtr(w),new IntPtr(l),2,30000,out r)==IntPtr.Zero)
            throw new TimeoutException("Vendor UI timed out; outcome unknown; no action retry");
        return r.ToInt64();
    }
    public static void NotifyBinding(long parent,long control,long notify) {
        NotifyBinding(parent,control,notify,150000u);
    }
    public static void NotifyBinding(long parent,long control,long notify,uint timeoutMilliseconds) {
        // Wait for the ONE normal selection event to finish. Reading an
        // already-set combo index after PostMessage did not prove its source
        // company/date menus were refreshed; sent read messages can overtake
        // a posted event. Never repeat a timed-out metadata notification.
        if(timeoutMilliseconds!=150000u && timeoutMilliseconds!=600000u)
            throw new ArgumentOutOfRangeException("timeoutMilliseconds");
        IntPtr r;if(SendMessageTimeoutW(new IntPtr(parent),0x111,new IntPtr(notify),new IntPtr(control),2,timeoutMilliseconds,out r)==IntPtr.Zero)
            throw new TimeoutException("Binding event unresolved; no notification retry");
    }
    public static long[] Children(long root,string classPrefix) {
        var handles=new System.Collections.Generic.List<long>();
        bool exceeded=false;
        EnumChildWindows(new IntPtr(root),(h,state)=>{
            var name=new StringBuilder(256);GetClassNameW(h,name,256);
            if(name.ToString().StartsWith(classPrefix,StringComparison.Ordinal))handles.Add(h.ToInt64());
            if(handles.Count>512){exceeded=true;return false;}
            return true;
        },IntPtr.Zero);
        if(exceeded)throw new Exception("Native query control bound exceeded");
        return handles.ToArray();
    }
    public static long[] Dialogs(long root) {
        var handles=new System.Collections.Generic.HashSet<long>();
        foreach(long child in Children(root,"#32770"))
            if(IsWindowVisible(new IntPtr(child)))handles.Add(child);
        IntPtr source=new IntPtr(root);uint sourcePid;
        GetWindowThreadProcessId(source,out sourcePid);
        EnumWindows((h,state)=>{
            uint pid;GetWindowThreadProcessId(h,out pid);
            var name=new StringBuilder(256);GetClassNameW(h,name,256);
            if(pid==sourcePid&&IsWindowVisible(h)&&name.ToString()=="#32770"&&GetWindow(h,4)==source)
                handles.Add(h.ToInt64());
            return true;
        },IntPtr.Zero);
        foreach(long window in VisibleProcessWindows(root))
            if(IsUniqueOwnerlessModal(root,window))handles.Add(window);
        return new System.Collections.Generic.List<long>(handles).ToArray();
    }
    public static bool IsUniqueOwnerlessModal(long root,long dialog) {
        IntPtr r=new IntPtr(root),d=new IntPtr(dialog);uint rp,dp;
        uint rt=GetWindowThreadProcessId(r,out rp),dt=GetWindowThreadProcessId(d,out dp);
        if(root==dialog||rp==0||rp!=dp||rt!=dt||!IsWindow(r)||!IsWindow(d)||
           IsWindowEnabled(r)||!IsWindowVisible(r)||!IsWindowVisible(d)||!IsWindowEnabled(d)||GetWindow(d,4)!=IntPtr.Zero)
            return false;
        var name=new StringBuilder(256);GetClassNameW(d,name,256);
        if(name.ToString()!="#32770")return false;
        long[] windows=VisibleProcessWindows(root);
        return windows.Length==2&&Array.IndexOf(windows,root)>=0&&Array.IndexOf(windows,dialog)>=0;
    }
    public static void VerifyNormalEmptyDialog(long root,long dialog,long button) {
        IntPtr r=new IntPtr(root),d=new IntPtr(dialog),b=new IntPtr(button);uint rp,dp,bp;
        GetWindowThreadProcessId(r,out rp);uint dt=GetWindowThreadProcessId(d,out dp),bt=GetWindowThreadProcessId(b,out bp);
        if(rp==0||rp!=dp||rp!=bp||dt!=bt||!IsChild(d,b)||!IsWindowEnabled(b)||!IsWindowVisible(b)||
           (GetWindow(d,4)!=r&&!IsChild(r,d)&&!IsUniqueOwnerlessModal(root,dialog)))
            throw new Exception("Exact normal empty-dialog acknowledgement scope required");
        // Independently whitelist native captions; ownership alone NEVER
        // licenses closing permissions, login, quota or other error replies.
        int matching=0;
        foreach(long child in Children(dialog,"Static")) {
            string caption=Text(child).Trim();
            if(caption.Length==0)continue;
            if(!System.Text.RegularExpressions.Regex.IsMatch(caption,@"^ERROR1:No data !!\([a-zA-Z0-9_]{1,32}\)$"))
                throw new Exception("Unreviewed empty-dialog message; no acknowledgement");
            matching++;
        }
        long[] buttons=Children(dialog,"Button");
        if(matching!=1||buttons.Length!=1||buttons[0]!=button||Text(button)!="OK")
            throw new Exception("Ambiguous normal empty-dialog controls; no acknowledgement");
        Guid iid=new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");Accessibility.IAccessible a;
        Marshal.ThrowExceptionForHR(AccessibleObjectFromWindow(b,0xFFFFFFFCu,ref iid,out a));
        try {
            if(Convert.ToInt32(a.get_accRole(0))!=43||(a.get_accName(0)??"").Trim()!="OK"||
               a.get_accDefaultAction(0)!="Press"||((Convert.ToInt32(a.get_accState(0)))&0x18001)!=0)
                throw new Exception("Unreviewed normal empty button; no acknowledgement");
        }finally {if(Marshal.IsComObject(a))Marshal.ReleaseComObject(a);}
    }
    public static void AcknowledgeNormalEmptyDialog(long root,long dialog,long button) {
        VerifyNormalEmptyDialog(root,dialog,button);
        // Standard single-OK MessageBox control notification to its own parent.
        // Windows can use IDCANCEL (2) internally for the sole visible OK
        // button. Read its real control ID; never guess from the caption.
        // BM_CLICK/legacy MSAA can silently fail in a background Win32 dialog.
        // Only this exact terminal No-data reply is allowed; no activation,
        // force-enabling, Escape, WM_CLOSE or arbitrary command forwarding.
        int id=GetDlgCtrlID(new IntPtr(button));
        if(GetParent(new IntPtr(button))!=new IntPtr(dialog)||(id!=1&&id!=2))
            throw new Exception("Exact standard single-OK button ID required; no acknowledgement");
        Message(dialog,0x111u,id,button);
    }
    public static void AcknowledgeReviewedRuntimeDialog(long root,long dialog,long button,string code) {
        // Independently repeat the exact allowlist and native ownership at
        // the action boundary. Neither a caller-supplied caption nor an owned
        // arbitrary error is permission to close a modal.
        string expected;
        switch(code) {
            case "vendor_mysql_allocation_failed":expected="MySql:malloc";break;
            case "vendor_source_table_unresolved":expected="Cannot find table 0.";break;
            case "vendor_source_dns_resolution_failed":
                expected="MySql:request error : The remote name could not be resolved: 'pro-119.tej.com.tw'";break;
            case "vendor_source_metadata_http_503":
                expected="MySql:request error : The remote server returned an error: (503) Server Unavailable.";break;
            default:throw new Exception("Unreviewed runtime code; no acknowledgement");
        }
        IntPtr r=new IntPtr(root),d=new IntPtr(dialog),b=new IntPtr(button);uint rp,dp,bp;
        uint rt=GetWindowThreadProcessId(r,out rp),dt=GetWindowThreadProcessId(d,out dp),bt=GetWindowThreadProcessId(b,out bp);
        if(rp==0||rp!=dp||rp!=bp||rt!=dt||dt!=bt||!IsWindow(r)||!IsWindow(d)||!IsWindow(b)||
           GetWindow(d,4)!=r||GetParent(b)!=d||!IsChild(d,b)||IsWindowEnabled(r)||
           !IsWindowEnabled(d)||!IsWindowEnabled(b)||!IsWindowVisible(d)||!IsWindowVisible(b))
            throw new Exception("Exact owned runtime modal/control required");
        var name=new StringBuilder(256);GetClassNameW(d,name,256);
        if(name.ToString()!="#32770")throw new Exception("Unreviewed runtime modal class");
        if(code=="vendor_source_metadata_http_503"&&Text(dialog)!="TEJProConnector")
            throw new Exception("Unreviewed metadata service notice title");
        int matching=0;
        foreach(long child in Children(dialog,"Static")) {
            string caption=Text(child);
            if(caption.Length==0)continue;
            if(caption!=expected)throw new Exception("Changed runtime caption; no acknowledgement");
            matching++;
        }
        long[] buttons=Children(dialog,"Button");int id=GetDlgCtrlID(b);
        if(matching!=1||buttons.Length!=1||buttons[0]!=button||Text(button)!="OK"||(id!=1&&id!=2))
            throw new Exception("Ambiguous runtime single-OK controls");
        // One standard BN_CLICKED notification, using the actual control ID.
        // Do not depend on foreground activation or repeat after a timeout.
        Message(dialog,0x111u,id,button);
    }
    public static long[] VisibleProcessWindows(long root) {
        // Broad enumeration remains diagnostic only. The narrowly reviewed
        // ownerless modal predicate above separately proves thread, root
        // disablement and unique process windows, never force-enables controls.
        return ProcessWindows(root,true);
    }
    public static long[] ProcessWindows(long root,bool visibleOnly) {
        var handles=new System.Collections.Generic.List<long>();
        uint sourcePid;GetWindowThreadProcessId(new IntPtr(root),out sourcePid);
        if(sourcePid==0)throw new Exception("Missing diagnostic query owner");
        bool exceeded=false;
        EnumWindows((h,state)=>{
            uint pid;GetWindowThreadProcessId(h,out pid);
            if(pid==sourcePid&&(!visibleOnly||IsWindowVisible(h)))handles.Add(h.ToInt64());
            if(handles.Count>32){exceeded=true;return false;}
            return true;
        },IntPtr.Zero);
        if(exceeded)throw new Exception("Visible process window diagnostic bound exceeded");
        return handles.ToArray();
    }
    public static bool WindowResponds(long root) {
        // WM_NULL is a bounded responsiveness diagnostic, not input/query.
        IntPtr result;
        return SendMessageTimeoutW(new IntPtr(root),0,IntPtr.Zero,IntPtr.Zero,3,1000,out result)!=IntPtr.Zero;
    }
    public static string[] Items(long h,bool combo) {
        long rawCount=Message(h,combo?0x146u:0x18Bu,0,0);
        long n=SignedControlResult(rawCount);
        if(n<0||n>150000)throw new Exception("Catalog axis exceeds reviewed bound: count="+n+", raw="+rawCount+", combo="+combo);
        string[] items=new string[n];
        for(int i=0;i<n;i++) {
            long len=Message(h,combo?0x149u:0x18Au,i,0);
            if(len<0||len>4096)throw new Exception("Unexpected catalog text bound");
            StringBuilder b=new StringBuilder((int)len+1);IntPtr result;
            if(ReadText(new IntPtr(h),combo?0x148u:0x189u,new IntPtr(i),b,2,10000,out result)==IntPtr.Zero)
                throw new TimeoutException("Vendor catalog read timed out");
            items[i]=b.ToString();
        } return items;
    }
    public static string[] SampleLargeCompanyAxis(long root,long control,int expectedPid,string title) {
        // Read-only evidence for a vendor menu too large for the current
        // discovery contract. This never turns the sample into an accepted
        // universe or submits Preview. The live owner repeats its source
        // binding check before publishing the diagnostic sidecar.
        AssertControlScope(root,control,expectedPid,title);
        IntPtr h=new IntPtr(control);
        if(!IsWindowEnabled(new IntPtr(root))||!IsWindowEnabled(h)||!IsWindowVisible(h)||
           Dialogs(root).Length!=0||!WindowClass(control).StartsWith("WindowsForms10.LISTBOX.",StringComparison.Ordinal))
            throw new Exception("Large company-axis sample scope unavailable");
        long n=SignedControlResult(Message(control,0x18Bu,0,0));
        if(n<=150000||n>2000000)throw new Exception("Large company-axis sample count outside diagnostic bound");
        long[] anchors=new long[]{0,n/4,n/2,(3*n)/4,n-4};
        string[] result=new string[anchors.Length*4];
        for(int a=0;a<anchors.Length;a++)for(int j=0;j<4;j++) {
            long index=anchors[a]+j;
            long len=SignedControlResult(Message(control,0x18Au,index,0));
            if(len<1||len>4096)throw new Exception("Large company-axis sample text bound differs");
            var b=new StringBuilder((int)len+1);IntPtr r;
            if(ReadText(h,0x189u,new IntPtr(index),b,2,10000,out r)==IntPtr.Zero||
               SignedControlResult(r.ToInt64())!=len||b.Length!=len)
                throw new Exception("Large company-axis sample readback differs");
            result[4*a+j]=b.ToString();
        }
        AssertControlScope(root,control,expectedPid,title);
        if(!IsWindowEnabled(new IntPtr(root))||!IsWindowEnabled(h)||!IsWindowVisible(h)||
           Dialogs(root).Length!=0||SignedControlResult(Message(control,0x18Bu,0,0))!=n)
            throw new Exception("Large company-axis sample source changed");
        return result;
    }
    public static string[] ReadLargeCompanyAxisPage(long root,long control,int expectedPid,string title,
                                                    long expectedCount,long start,int length) {
        // Read one bounded page of the same live vendor list. A caller still
        // needs a complete source-bound capture, uniqueness/ordering checks,
        // and a separate admission contract; this method only reads labels.
        if(expectedCount<=150000||expectedCount>2000000||length<1||length>4096||
           start<0||start>expectedCount-length)
            throw new Exception("Large company-axis page range out of bounds");
        AssertControlScope(root,control,expectedPid,title);IntPtr h=new IntPtr(control);
        if(!IsWindowEnabled(new IntPtr(root))||!IsWindowEnabled(h)||!IsWindowVisible(h)||
           Dialogs(root).Length!=0||!WindowClass(control).StartsWith("WindowsForms10.LISTBOX.",StringComparison.Ordinal)||
           SignedControlResult(Message(control,0x18Bu,0,0))!=expectedCount)
            throw new Exception("Large company-axis page source unavailable");
        string[] result=new string[length];var b=new StringBuilder(128);
        for(int i=0;i<length;i++) {
            long index=start+i,n=SignedControlResult(Message(control,0x18Au,index,0));
            if(n<1||n>4096)throw new Exception("Large company-axis page text bound differs");
            b.Length=0;b.EnsureCapacity((int)n+1);IntPtr r;
            if(ReadText(h,0x189u,new IntPtr(index),b,2,10000,out r)==IntPtr.Zero||
               SignedControlResult(r.ToInt64())!=n||b.Length!=n)
                throw new Exception("Large company-axis page readback differs");
            result[i]=b.ToString();
        }
        AssertControlScope(root,control,expectedPid,title);
        if(!IsWindowEnabled(new IntPtr(root))||!IsWindowEnabled(h)||!IsWindowVisible(h)||
           Dialogs(root).Length!=0||SignedControlResult(Message(control,0x18Bu,0,0))!=expectedCount)
            throw new Exception("Large company-axis page source changed");
        return result;
    }
    public static void CaptureLargeCompanyAxis(long root,long control,int expectedPid,string title,
                                               long expectedCount,string stagedPath) {
        CaptureLargeCompanyAxis(root,control,expectedPid,title,expectedCount,stagedPath,null,null,null);
    }
    public static void CaptureLargeCompanyAxis(long root,long control,int expectedPid,string title,
                                               long expectedCount,string stagedPath,
                                               string progressPath,string task,string attempt) {
        // A complete menu observation, not a history plan or data query. Keep
        // only one page in memory, then independently compare a second full
        // live read with every stored label. The caller must recheck binding
        // and publish a separate source-bound manifest before it can be used.
        if(String.IsNullOrEmpty(stagedPath))throw new ArgumentException("Staged path required");
        const int pageSize=2048;const long maximumBytes=256L*1024*1024;
        var utf8=new UTF8Encoding(false,true);
        var progress=System.Diagnostics.Stopwatch.StartNew();
        using(var file=new System.IO.FileStream(stagedPath,System.IO.FileMode.CreateNew,
                System.IO.FileAccess.Write,System.IO.FileShare.None,65536))
        using(var writer=new System.IO.BinaryWriter(file,utf8)) {
            writer.Write("stockagent_tej_company_axis_binary_v1");writer.Write(expectedCount);
            for(long start=0;start<expectedCount;start+=pageSize) {
                int length=(int)Math.Min(pageSize,expectedCount-start);
                foreach(string label in ReadLargeCompanyAxisPage(root,control,expectedPid,title,expectedCount,start,length)) {
                    writer.Write(label);
                    if(file.Position>maximumBytes)throw new Exception("Large company-axis capture exceeds byte bound");
                }
                if(progress.Elapsed.TotalSeconds>=10) {
                    WriteScopeProgress(progressPath,task,attempt,"company_universe_and_lookup");progress.Restart();
                }
            }
            writer.Flush();file.Flush(true);
        }
        using(var file=new System.IO.FileStream(stagedPath,System.IO.FileMode.Open,
                System.IO.FileAccess.Read,System.IO.FileShare.Read,65536))
        using(var reader=new System.IO.BinaryReader(file,utf8)) {
            if(reader.ReadString()!="stockagent_tej_company_axis_binary_v1"||reader.ReadInt64()!=expectedCount)
                throw new Exception("Large company-axis capture header changed");
            for(long start=0;start<expectedCount;start+=pageSize) {
                int length=(int)Math.Min(pageSize,expectedCount-start);
                foreach(string label in ReadLargeCompanyAxisPage(root,control,expectedPid,title,expectedCount,start,length))
                    if(!String.Equals(reader.ReadString(),label,StringComparison.Ordinal))
                        throw new Exception("Large company-axis changed between complete reads");
                if(progress.Elapsed.TotalSeconds>=10) {
                    WriteScopeProgress(progressPath,task,attempt,"company_universe_and_lookup");progress.Restart();
                }
            }
            if(file.Position!=file.Length)throw new Exception("Large company-axis capture has trailing bytes");
        }
    }
    private static void ComboScope(long root,long control,bool editable) {
        var r=new IntPtr(root);var h=new IntPtr(control);uint rp,cp;
        uint rt=GetWindowThreadProcessId(r,out rp),ct=GetWindowThreadProcessId(h,out cp);
        if(!IsWindow(r)||!IsWindow(h)||!IsChild(r,h)||rp==0||rp!=cp||rt!=ct||
           !IsWindowVisible(h)||(editable&&(!IsWindowEnabled(r)||!IsWindowEnabled(h)))||
           !WindowClass(control).StartsWith("WindowsForms10.COMBOBOX.",StringComparison.Ordinal))
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: source combo scope unavailable");
    }
    private static string ComboItem(long control,long index) {
        long count=Message(control,0x146u,0,0);
        if(count<0||count>150000||index<0||index>=count)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: source combo index out of scope");
        long length=Message(control,0x149u,index,0);IntPtr result;
        if(length<0||length>4096)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: source combo text bound differs");
        var text=new StringBuilder((int)length+1);
        if(ReadText(new IntPtr(control),0x148u,new IntPtr(index),text,2,10000,out result)==IntPtr.Zero||result.ToInt64()<0)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: source combo text readback unresolved");
        return text.ToString();
    }
    public static long SignedControlResult(long value) {
        // A 32-bit vendor can zero-extend CB_ERR into a 64-bit LRESULT.
        // Normalize only that exact sentinel, never truncate valid handles.
        return value==0xFFFFFFFFL ? -1 : value;
    }
    public static string SelectedComboText(long root,long control) {
        // Exact no-data modal recovery must read the ORIGINAL disabled source
        // selections without enabling them. Read-only identity is not action
        // permission; source mutations keep their separate editable guards.
        ComboScope(root,control,false);long index=SignedControlResult(Message(control,0x147u,0,0));
        if(index<0)return null;
        string value=ComboItem(control,index);
        if(SignedControlResult(Message(control,0x147u,0,0))!=index)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: source combo changed during readback");
        return value;
    }
    public static int ExactComboIndex(long root,long control,string label) {
        ComboScope(root,control,true);
        if(String.IsNullOrEmpty(label)||label.Length>4096)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: source combo label bound differs");
        long count=Message(control,0x146u,0,0);IntPtr result;
        if(count<1||count>150000)return -1;
        if(WriteText(new IntPtr(control),0x158u,new IntPtr(-1),label,2,10000,out result)==IntPtr.Zero)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: exact combo lookup unresolved");
        long first=SignedControlResult(result.ToInt64()),index=first;int exact=-1;
        if(first<0)return -1;
        // CB_FINDSTRINGEXACT is case-insensitive. Independently compare the
        // actual Unicode text with Ordinal semantics, visit equivalent-case
        // labels and refuse duplicate exact names. Never select by prefix.
        for(long scanned=0;scanned<count;scanned++) {
            if(ComboItem(control,index)==label) {
                if(exact>=0)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: duplicate exact combo label");
                exact=(int)index;
            }
            if(WriteText(new IntPtr(control),0x158u,new IntPtr(index),label,2,10000,out result)==IntPtr.Zero)
                throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: combo duplicate check unresolved");
            index=SignedControlResult(result.ToInt64());
            if(index==first)return exact;
            if(index<0)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: combo menu changed during lookup");
        }
        throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: combo lookup did not wrap within count");
    }
    public static string Text(long h) {
        long n=Message(h,0xEu,0,0);
        if(n<0||n>256)throw new Exception("Unexpected date text bound");
        StringBuilder b=new StringBuilder((int)n+1);IntPtr result;
        if(ReadText(new IntPtr(h),0xDu,new IntPtr(n+1),b,2,10000,out result)==IntPtr.Zero)
            throw new TimeoutException("Date readback timed out");
        return b.ToString();
    }
    public static bool SameItems(string[] a,string[] b) {
        var seen=new System.Collections.Generic.HashSet<string>(a,StringComparer.Ordinal);
        return a.Length==b.Length&&seen.Count==a.Length&&seen.SetEquals(b);
    }
    public static int[] AccessibleState(long h) {
        Guid iid=new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");Accessibility.IAccessible a;
        Marshal.ThrowExceptionForHR(AccessibleObjectFromWindow(new IntPtr(h),0xFFFFFFFCu,ref iid,out a));
        try {return new int[]{Convert.ToInt32(a.get_accRole(0)),Convert.ToInt32(a.get_accState(0))};}
        finally {ReleaseAccessible(a);}
    }
    public static string AccessibleDefaultAction(long h) {
        Guid iid=new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");Accessibility.IAccessible a;
        Marshal.ThrowExceptionForHR(AccessibleObjectFromWindow(new IntPtr(h),0xFFFFFFFCu,ref iid,out a));
        try {return a.get_accDefaultAction(0)??"";}
        finally {if(Marshal.IsComObject(a))Marshal.ReleaseComObject(a);}
    }
    public static string AccessibleName(long h) {
        Guid iid=new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");Accessibility.IAccessible a;
        Marshal.ThrowExceptionForHR(AccessibleObjectFromWindow(new IntPtr(h),0xFFFFFFFCu,ref iid,out a));
        try {return (a.get_accName(0)??"").Trim();}
        finally {if(Marshal.IsComObject(a))Marshal.ReleaseComObject(a);}
    }
    public static long ExactButton(long root,long parent,string name,int minimumTop) {
        return ExactButton(root,parent,name,minimumTop,0);
    }
    public static long ExactButton(long root,long parent,string name,int minimumTop,int requiredRole) {
        // Search real owned widget names directly. Do not enumerate virtual
        // list rows, scroll a page, or cache a mutable result between queries.
        IntPtr r=new IntPtr(root),p=new IntPtr(parent);uint rp,pp;
        uint rt=GetWindowThreadProcessId(r,out rp),pt=GetWindowThreadProcessId(p,out pp);
        if(!IsWindow(r)||!IsWindow(p)||(r!=p&&!IsChild(r,p))||rp==0||rp!=pp||rt!=pt)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: button group identity changed");
        long found=0;
        foreach(long h in Children(parent,"WindowsForms10.BUTTON.")) {
            if(!IsWindowVisible(new IntPtr(h)))continue;
            uint hp;if(GetWindowThreadProcessId(new IntPtr(h),out hp)!=rt||hp!=rp)
                throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: button owner differs");
            Rect rect;if(!GetWindowRect(new IntPtr(h),out rect))
                throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: button geometry unresolved");
            if(rect.Top<minimumTop||Text(h).Trim()!=name)continue;
            if(requiredRole!=0&&AccessibleState(h)[0]!=requiredRole)continue;
            if(found!=0)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: ambiguous exact named button");
            found=h;
        }
        if(found==0)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: exact named button absent");
        return found;
    }
    public static void VerifyResolvedButton(long root,long parent,long button,int expectedPid,string title,string name) {
        // One managed boundary, the SAME fresh mutable checks per click.
        // Batching these checks does not cache an authorization verdict.
        AssertControlScope(root,parent,expectedPid,title);
        AssertControlScope(root,button,expectedPid,title);
        IntPtr p=new IntPtr(parent),b=new IntPtr(button);
        if(!IsChild(p,b)||!WindowClass(button).StartsWith("WindowsForms10.BUTTON.",StringComparison.Ordinal)||
           Text(button).Trim()!=name||Dialogs(root).Length!=0||!IsWindowEnabled(b)||!IsWindowVisible(b))
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: resolved button identity/state changed");
    }
    public static long ExactQueryGroup(long root,string name,int expectedPid,string title) {
        // Native GroupBox captions, NOT all widgets' cross-process UIA names.
        // Resolve every time; still reject missing/duplicate/foreign groups.
        AssertControlScope(root,root,expectedPid,title);
        long found=0;
        foreach(long h in Children(root,"WindowsForms10.")) {
            string cls=WindowClass(h);
            bool nativeGroup=cls.StartsWith("WindowsForms10.BUTTON.",StringComparison.Ordinal)&&(GetWindowLong(new IntPtr(h),-16)&0xF)==7;
            // WinForms uses a user-painted Window-class GroupBox as well as
            // native BS_GROUPBOX. Caption + GROUPING role certify both, never
            // assume its HWND class is BUTTON from the visual appearance.
            if(!IsWindowVisible(new IntPtr(h))||(!nativeGroup&&!cls.StartsWith("WindowsForms10.Window.",StringComparison.Ordinal)))continue;
            AssertControlScope(root,h,expectedPid,title);
            if(Text(h)!=name)continue;
            if(AccessibleState(h)[0]!=20)throw new Exception("Native query caption is not a grouping control");
            if(found!=0)throw new Exception("Missing/ambiguous native query group");
            found=h;
        }
        if(found==0)throw new Exception("Missing/ambiguous native query group");
        AssertControlScope(root,found,expectedPid,title);
        return found;
    }
    public static void VerifyPreviewAction(long root,long button) {
        IntPtr r=new IntPtr(root),b=new IntPtr(button);uint rp,bp;
        uint rt=GetWindowThreadProcessId(r,out rp),bt=GetWindowThreadProcessId(b,out bp);
        if(!IsWindow(r)||!IsChild(r,b)||rp!=bp||rt!=bt||
           !IsWindowEnabled(r)||!IsWindowVisible(r)||!IsWindowEnabled(b)||!IsWindowVisible(b)||Dialogs(root).Length!=0)
            throw new Exception("Owned Preview default action unavailable; no action sent");
        Guid iid=new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");Accessibility.IAccessible a;
        Marshal.ThrowExceptionForHR(AccessibleObjectFromWindow(b,0xFFFFFFFCu,ref iid,out a));
        try {
            if(Convert.ToInt32(a.get_accRole(0))!=43||((Convert.ToInt32(a.get_accState(0)))&0x18001)!=0||
               (a.get_accName(0)??"").Trim()!="Preview"||a.get_accDefaultAction(0)!="Press")
                throw new Exception("Unreviewed Preview role/name/default action; no action sent");
        }finally {if(Marshal.IsComObject(a))Marshal.ReleaseComObject(a);}
    }
    public static void BeginPreviewDefaultAction(long root,long button) {
        VerifyPreviewAction(root,button);
        if(System.Threading.Interlocked.CompareExchange(ref previewStarted,1,0)!=0)
            throw new Exception("Preview action already started; never submit again");
        // Some MSAA servers block until their modal reply is dismissed. Keep
        // polling/normal exact No-data acknowledgement on the caller thread;
        // ONE owned STA performs the action, with no BM_CLICK fallback.
        var thread=new System.Threading.Thread(()=> {
            Accessibility.IAccessible a=null;
            try {
                VerifyPreviewAction(root,button);
                Guid iid=new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");
                Marshal.ThrowExceptionForHR(AccessibleObjectFromWindow(new IntPtr(button),0xFFFFFFFCu,ref iid,out a));
                a.accDoDefaultAction(0);
                System.Threading.Interlocked.Exchange(ref previewActionState,1);
            }catch {System.Threading.Interlocked.Exchange(ref previewActionState,-1);}
            finally {if(a!=null&&Marshal.IsComObject(a))Marshal.ReleaseComObject(a);}
        });
        thread.IsBackground=true;thread.SetApartmentState(System.Threading.ApartmentState.STA);thread.Start();
    }
    public static int PreviewActionState() {return System.Threading.Interlocked.CompareExchange(ref previewActionState,0,0);}
    public static void Activate(long root) {
        SetThreadDpiAwarenessContext(new IntPtr(-4));IntPtr h=new IntPtr(root);uint pid;
        if(IsIconic(h))ShowWindow(h,9);
        uint current=GetCurrentThreadId(),fg=GetWindowThreadProcessId(GetForegroundWindow(),out pid),owner=GetWindowThreadProcessId(h,out pid);
        // A non-interactive PowerShell caller may have no input queue yet.
        // Inspect (PM_NOREMOVE) to initialize it before normal thread linking.
        // Never fabricate focus or type Alt to evade a refused foreground.
        NativeMsg message;PeekMessageW(out message,IntPtr.Zero,0,0,0);
        bool attached=fg!=0&&fg!=current&&AttachThreadInput(current,fg,true);
        bool attachedOwner=owner!=0&&owner!=current&&owner!=fg&&AttachThreadInput(current,owner,true);
        try{SetForegroundWindow(h);}finally{
            if(attachedOwner)AttachThreadInput(current,owner,false);
            if(attached)AttachThreadInput(current,fg,false);
        }
        for(int i=0;i<40&&GetForegroundWindow()!=h;i++)System.Threading.Thread.Sleep(50);
        if(GetForegroundWindow()!=h)throw new Exception("Foreground unavailable; no input sent");
    }
    public static bool IsActiveOwner(long root) {
        IntPtr h=new IntPtr(root);uint pid;uint thread=GetWindowThreadProcessId(h,out pid);
        Gui info=new Gui();info.Size=Marshal.SizeOf(info);
        return GetForegroundWindow()==h&&GetGUIThreadInfo(thread,ref info)&&info.Active==h;
    }
    public static int[] AccessibleRect(long control,int child) {
        Guid iid=new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");Accessibility.IAccessible a;
        Marshal.ThrowExceptionForHR(AccessibleObjectFromWindow(new IntPtr(control),0xFFFFFFFCu,ref iid,out a));
        int l,t,w,h;a.accLocation(out l,out t,out w,out h,child);return new int[]{l,t,w,h};
    }
    public static object[] Geometry(long control) {
        Rect r;GetWindowRect(new IntPtr(control),out r);int[] a=null;
        try{a=AccessibleRect(control,0);}catch{}
        IntPtr nativeHit=WindowFromPoint(new Point((r.Left+r.Right)/2,(r.Top+r.Bottom)/2));
        IntPtr accHit=a!=null?WindowFromPoint(new Point(a[0]+a[2]/2,a[1]+a[3]/2)):IntPtr.Zero;
        return new object[]{new int[]{r.Left,r.Top,r.Right,r.Bottom},a,
            new long[]{nativeHit.ToInt64(),GetAncestor(nativeHit,2).ToInt64(),accHit.ToInt64(),GetAncestor(accHit,2).ToInt64()}};
    }
    public static void SelectTab(long root,long tab,int index) {
        IntPtr h=new IntPtr(tab);
        if(!IsChild(new IntPtr(root),h)||!IsWindowVisible(h)||!IsWindowEnabled(h)||
           index<0||index>=4||Message(tab,0x1304,0,0)!=4||(GetWindowLong(h,-16)&0x100)!=0)
            throw new Exception("Unreviewed tab scope/count/style; no navigation");
        // TCM_SETCURFOCUS (no TCS_BUTTONS) emits the normal selection event.
        // TCM_SETCURSEL alone would omit it. Never use a coordinate fallback.
        if(Message(tab,0x130B,0,0)==index)return;
        Message(tab,0x1330,index,0);
        for(int i=0;i<40;i++) {
            if(Message(tab,0x130B,0,0)==index)return;
            System.Threading.Thread.Sleep(50);
        }
        throw new Exception("Tab selection did not resolve; action not repeated");
    }
    public static void SelectListItem(long root,long control,int index,string expectedName) {
        // Address one exact named item. UI/model and destination readback,
        // not the sent messages, certify selection before any Preview.
        IntPtr h=new IntPtr(control);
        if(!IsChild(new IntPtr(root),h)||!IsWindowVisible(h)||!IsWindowEnabled(h))
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: source list unavailable");
        long count=Message(control,0x18B,0,0);
        if(index<0||index>=count)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: item index out of scope");
        long length=Message(control,0x18A,index,0);IntPtr nativeResult;
        if(length<0||length>4096)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: item text bound differs");
        StringBuilder actualName=new StringBuilder((int)length+1);
        if(ReadText(h,0x189,new IntPtr(index),actualName,2,10000,out nativeResult)==IntPtr.Zero||actualName.ToString()!=expectedName)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: native item name differs");
        int style=GetWindowLong(h,-16);bool multi=(style&0x808)!=0;
        IntPtr parent=GetParent(h);
        if((style&1)==0||!IsChild(new IntPtr(root),parent))
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: unreviewed list notification scope");
        long afterClear=-1,afterSelect=-1,afterCaret=-1;
        if(multi) {
            if(Message(control,0x185,0,-1)<0)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: native clear refused");
            afterClear=Message(control,0x190,0,0);
            if(Message(control,0x185,1,index)<0)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: native selection refused");
            afterSelect=Message(control,0x190,0,0);
            if(Message(control,0x19E,index,0)<0)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: native caret refused");
            afterCaret=Message(control,0x190,0,0);
        } else if(Message(control,0x186,index,0)!=index)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: native selection refused");
        long notify=(GetDlgCtrlID(h)&65535)|65536;
        NotifyBinding(parent.ToInt64(),control,notify);
        for(int i=0;i<100;i++) {
            bool selected=multi ? Message(control,0x190,0,0)==1&&Message(control,0x187,index,0)>0
                                : Message(control,0x188,0,0)==index;
            if(selected)return;
            System.Threading.Thread.Sleep(20);
        }
        throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: native list selection did not resolve; expected="+index+
            " current="+Message(control,0x188,0,0)+" count="+(multi?Message(control,0x190,0,0):1)+
            " style="+style+" afterClear="+afterClear+" afterSelect="+afterSelect+" afterCaret="+afterCaret+
            "; no Select action sent");
    }
    private static long VerifyLookupList(long root,long control) {
        // Ask the real source list for one exact name, then independently read
        // it back. Downloads need <=32 companies, not 56,000 cross-process
        // text reads on every query. Discovery still inventories the full list.
        IntPtr r=new IntPtr(root),h=new IntPtr(control);uint rp,cp;
        uint rt=GetWindowThreadProcessId(r,out rp),ct=GetWindowThreadProcessId(h,out cp);
        if(!IsWindow(r)||!IsChild(r,h)||rp==0||rp!=cp||rt!=ct||
           !IsWindowEnabled(r)||!IsWindowEnabled(h)||!IsWindowVisible(h)||Dialogs(root).Length!=0)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: exact list lookup scope unavailable");
        var cls=new StringBuilder(256);GetClassNameW(h,cls,256);
        if(!cls.ToString().StartsWith("WindowsForms10.LISTBOX.",StringComparison.Ordinal))
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: unreviewed lookup control class");
        long count=Message(control,0x18B,0,0);
        // A finite lookup reads the named live item, not the complete list.
        // Keep the separate full-catalog admission limit unchanged.
        if(count<1||count>2000000)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: exact list count out of bounds");
        return count;
    }
    private static int ExactListIndexCore(long control,string label,long count,bool allowAbsent=false) {
        IntPtr h=new IntPtr(control),result;
        if(String.IsNullOrEmpty(label)||label.Length>4096)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: requested source label bound differs");
        if(count<1||count>2000000||WriteText(h,0x1A2u,new IntPtr(-1),label,2,10000,out result)==IntPtr.Zero)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: exact list lookup unresolved");
        long first=SignedControlResult(result.ToInt64()),index=first;int exact=-1;
        if(index<0) {
            if(allowAbsent&&index==-1)return -1;
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: requested source label absent");
        }
        if(index>=count)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: exact list index out of bounds");
        // LB_FINDSTRINGEXACT is case-insensitive too. Visit only equivalent
        // names, compare Unicode Ordinal and reject duplicate exact labels.
        for(long scanned=0;scanned<count;scanned++) {
            long length=Message(control,0x18A,index,0);
            if(length<0||length>4096)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: exact source label bound differs");
            var actual=new StringBuilder((int)length+1);
            if(ReadText(h,0x189,new IntPtr(index),actual,2,10000,out result)==IntPtr.Zero)
                throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: exact source label readback unresolved");
            if(actual.ToString()==label) {
                if(exact>=0)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: duplicate exact source label");
                exact=(int)index;
            }
            if(WriteText(h,0x1A2u,new IntPtr(index),label,2,10000,out result)==IntPtr.Zero)
                throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: list duplicate check unresolved");
            index=SignedControlResult(result.ToInt64());
            if(index==first) {
                if(exact<0)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: exact source label readback differs");
                return exact;
            }
            if(index<0||index>=count)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: list changed during search");
        }
        throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: exact list search did not wrap within count");
    }
    public static int ExactListIndex(long root,long control,string label) {
        return ExactListIndexCore(control,label,VerifyLookupList(root,control));
    }
    public static int[] LastAbsentLabelPositions=new int[0];
    public static long LastLookupListCount=-1;
    public static int[] ExactListIndices(long root,long control,string[] labels,int expectedPid,string title) {
        // Read-only batch: one before/after modal/owner check, not an EnumWindows
        // traversal for EVERY name. No selection authorization is cached; the
        // action path independently checks the live identity/state per item.
        LastAbsentLabelPositions=new int[0];LastLookupListCount=-1;
        AssertControlScope(root,control,expectedPid,title);
        long count=VerifyLookupList(root,control);
        if(labels==null||labels.Length<1||labels.Length>2000)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: lookup batch bound differs");
        var seen=new System.Collections.Generic.HashSet<string>(StringComparer.Ordinal);
        var indices=new int[labels.Length];
        var absent=new System.Collections.Generic.List<int>();
        for(int i=0;i<labels.Length;i++) {
            if(!seen.Add(labels[i]))throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: duplicate requested label");
            indices[i]=ExactListIndexCore(control,labels[i],count,true);
            if(indices[i]<0)absent.Add(i);
        }
        AssertControlScope(root,control,expectedPid,title);
        if(VerifyLookupList(root,control)!=count)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: list changed during batch lookup");
        if(absent.Count!=0) {
            // Publish only after the COMPLETE read-only batch and its owner,
            // modal and count fences. Never guess a renamed label or select it.
            LastAbsentLabelPositions=absent.ToArray();LastLookupListCount=count;
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: requested source label absent; complete batch verified");
        }
        return indices;
    }
    public static void SelectListBatch(long root,long parent,long source,long target,long button,
                                       int[] indices,string[] labels,int expectedPid,string title,bool companyGeometry) {
        if(indices==null||labels==null||indices.Length!=labels.Length||labels.Length<1||labels.Length>2000)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: selection batch bound differs");
        var seen=new System.Collections.Generic.HashSet<string>(StringComparer.Ordinal);
        foreach(string label in labels)
            if(String.IsNullOrEmpty(label)||!seen.Add(label))throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: duplicate/empty selection label");
        AssertControlScope(root,target,expectedPid,title);
        WaitSelectedList(root,target,0,null);
        if(TrySelectListBulk(root,parent,source,target,button,indices,labels,expectedPid,title,companyGeometry))return;
        for(int i=0;i<labels.Length;i++) {
            // All checks remain FRESH before each normal model event/action.
            AssertControlScope(root,source,expectedPid,title);
            AssertControlScope(root,target,expectedPid,title);
            VerifyResolvedButton(root,parent,button,expectedPid,title,"Select");
            if(!IsChild(new IntPtr(parent),new IntPtr(source))||!IsChild(new IntPtr(parent),new IntPtr(target))||
               !IsWindowEnabled(new IntPtr(root))||!IsWindowEnabled(new IntPtr(parent)))
                throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: selection lists changed parent/state");
            SelectListItem(root,source,indices[i],labels[i]);
            VerifyResolvedButton(root,parent,button,expectedPid,title,"Select");
            if(companyGeometry) {
                Rect listRect,buttonRect;
                if(!GetWindowRect(new IntPtr(source),out listRect)||!GetWindowRect(new IntPtr(button),out buttonRect)||buttonRect.Top<listRect.Bottom)
                    throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: company list button geometry changed");
            }
            Message(button,0xF5u,0,0); // Exactly ONE action, never a timeout fallback.
            WaitSelectedList(root,target,i+1,labels[i]);
        }
        AssertControlScope(root,target,expectedPid,title);
        if(!SameItems(Items(target,false),labels))
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: full selected batch differs");
    }
    public static void WaitSelectedList(long root,long control,int expectedCount,string appendedName) {
        // A normal Select button may enqueue the WinForms update. Sent read
        // messages can overtake it: do not select another source item until
        // this one action has appeared in the actual destination list.
        IntPtr h=new IntPtr(control);
        if(!IsChild(new IntPtr(root),h)||!IsWindowVisible(h)||!IsWindowEnabled(h))
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: destination list unavailable");
        long count=-1;
        for(int i=0;i<100;i++) {
            count=Message(control,0x18B,0,0);
            if(count==expectedCount) {
                // PowerShell binds $null to an empty C# string. Count-only
                // Clear All/Select All must not read item -1 from an empty list.
                if(expectedCount==0||String.IsNullOrEmpty(appendedName))return;
                long length=Message(control,0x18A,expectedCount-1,0);IntPtr result;
                if(length>4096)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: destination text bound differs");
                if(length<0){System.Threading.Thread.Sleep(20);continue;}
                StringBuilder text=new StringBuilder((int)length+1);
                if(ReadText(h,0x189,new IntPtr(expectedCount-1),text,2,10000,out result)!=IntPtr.Zero&&text.ToString()==appendedName)return;
            }
            if(count>expectedCount)break;
            System.Threading.Thread.Sleep(20);
        }
        throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: destination did not acknowledge one Select; expected="+
            expectedCount+" actual="+count+"; no repeated action or query");
    }
    public static string LastSelectionMethod="none";
    public static bool TrySelectListBulk(long root,long parent,long source,long target,long button,
                                         int[] indices,string[] labels,int expectedPid,string title,bool companyGeometry) {
        // Ctrl/Shift multiple selection is supported by the vendor. Use the
        // native multi-list model plus ONE normal Select, not per-field clicks.
        // Unsupported list styles/order return before any mutation. Once the
        // one action starts, failure NEVER falls back to a second Select.
        LastSelectionMethod="owned_single_item_acknowledged_batch_v1";
        if(indices==null||labels==null||indices.Length!=labels.Length||labels.Length<1||labels.Length>2000)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: bulk selection bound differs");
        AssertControlScope(root,source,expectedPid,title);
        long count=VerifyLookupList(root,source);int style=GetWindowLong(new IntPtr(source),-16);
        var seen=new System.Collections.Generic.HashSet<string>(StringComparer.Ordinal);
        for(int i=0;i<indices.Length;i++) {
            if(String.IsNullOrEmpty(labels[i])||!seen.Add(labels[i])||indices[i]<0||indices[i]>=count)
                throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: duplicate/invalid bulk selection");
            if(i>0&&indices[i]<=indices[i-1])return false; // Preserve caller's exact destination order.
        }
        if((style&0x808)==0||labels.Length<2)return false;
        // The vendor nests its listboxes in panels below the named group.
        // WM_COMMAND goes to the actual native parent, not that logical group.
        IntPtr nativeParent=GetParent(new IntPtr(source));
        AssertControlScope(root,parent,expectedPid,title);
        AssertControlScope(root,nativeParent.ToInt64(),expectedPid,title);
        if((style&1)==0||!IsChild(new IntPtr(parent),new IntPtr(source))||
           !IsChild(new IntPtr(parent),new IntPtr(target))||
           (nativeParent!=new IntPtr(parent)&&!IsChild(new IntPtr(parent),nativeParent))||
           !IsWindowEnabled(new IntPtr(parent))||!IsWindowEnabled(nativeParent))
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: bulk list parent/notification changed");
        AssertControlScope(root,target,expectedPid,title);
        VerifyResolvedButton(root,parent,button,expectedPid,title,"Select");
        WaitSelectedList(root,target,0,null);
        if(companyGeometry) {
            Rect listRect,buttonRect;
            if(!GetWindowRect(new IntPtr(source),out listRect)||!GetWindowRect(new IntPtr(button),out buttonRect)||buttonRect.Top<listRect.Bottom)
                throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: company list button geometry changed");
        }
        // Check ALL requested live names before altering the source selection.
        for(int i=0;i<indices.Length;i++) {
            long length=Message(source,0x18A,indices[i],0);IntPtr result;
            if(length<0||length>4096)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: bulk source label bound differs");
            var actual=new StringBuilder((int)length+1);
            if(ReadText(new IntPtr(source),0x189,new IntPtr(indices[i]),actual,2,10000,out result)==IntPtr.Zero||actual.ToString()!=labels[i])
                throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: bulk source name differs");
        }
        if(Message(source,0x185,0,-1)<0)throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: bulk clear refused");
        for(int i=0;i<indices.Length;i++) {
            AssertControlScope(root,source,expectedPid,title);
            if(!IsWindowEnabled(new IntPtr(source))||Message(source,0x185,1,indices[i])<0)
                throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: bulk selection refused");
        }
        if(Message(source,0x19E,indices[indices.Length-1],0)<0)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: bulk caret refused");
        // LB_SETSEL alone omits LBN_SELCHANGE. Finish the real normal parent
        // event so WinForms' SelectedItems cache agrees before its Select handler.
        NotifyBinding(nativeParent.ToInt64(),source,(GetDlgCtrlID(new IntPtr(source))&65535)|65536);
        AssertControlScope(root,source,expectedPid,title);
        AssertControlScope(root,target,expectedPid,title);
        if(GetParent(new IntPtr(source))!=nativeParent||VerifyLookupList(root,source)!=count||
           Message(source,0x190,0,0)!=indices.Length)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: bulk native selection changed");
        for(int i=0;i<indices.Length;i++)
            if(Message(source,0x187,indices[i],0)<=0)
                throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: bulk native membership differs");
        VerifyResolvedButton(root,parent,button,expectedPid,title,"Select");
        LastSelectionMethod="owned_multi_list_one_select_complete_readback_v1";
        Message(button,0xF5u,0,0); // The ONLY action. Never repeat on failed readback.
        WaitSelectedList(root,target,labels.Length,labels[labels.Length-1]);
        AssertControlScope(root,target,expectedPid,title);
        string[] actualTarget=Items(target,false);
        if(actualTarget.Length!=labels.Length)
            throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: full bulk destination count differs");
        for(int i=0;i<labels.Length;i++)
            if(actualTarget[i]!=labels[i])
                throw new Exception("LOCAL_SELECTION_BEFORE_QUERY: full bulk destination order/name differs");
        return true;
    }
    private static void DateScope(long root,long edit,long group) {
        IntPtr r=new IntPtr(root),e=new IntPtr(edit),g=new IntPtr(group);uint rp,ep,gp;
        uint rt=GetWindowThreadProcessId(r,out rp),et=GetWindowThreadProcessId(e,out ep),gt=GetWindowThreadProcessId(g,out gp);
        if(!IsWindow(r)||!IsChild(r,g)||!IsChild(g,e)||rp==0||rp!=ep||rp!=gp||rt!=et||rt!=gt||
           !IsWindowVisible(r)||!IsWindowVisible(g)||!IsWindowVisible(e)||
           !IsWindowEnabled(r)||!IsWindowEnabled(g)||!IsWindowEnabled(e)||(GetWindowLong(e,-16)&0x800)!=0||Dialogs(root).Length!=0)
            throw new Exception("Date input scope unavailable; no input or cached-date adoption");
        var className=new StringBuilder(256);GetClassNameW(e,className,256);
        if(!className.ToString().StartsWith("WindowsForms10.EDIT.",StringComparison.Ordinal))
            throw new Exception("Unreviewed date input control class; no input sent");
    }
    private static long VerifiedDateFocus(long root,long edit,long group) {
        DateScope(root,edit,group);
        IntPtr r=new IntPtr(root);uint pid,thread=GetWindowThreadProcessId(r,out pid);
        Gui info=new Gui();info.Size=Marshal.SizeOf(info);Rect target,focused;
        if(GetForegroundWindow()!=r||!GetGUIThreadInfo(thread,ref info)||info.Active!=r||
           !IsChild(new IntPtr(group),info.Focus)||!IsWindowVisible(info.Focus)||!IsWindowEnabled(info.Focus))return 0;
        var name=new StringBuilder(256);GetClassNameW(info.Focus,name,256);
        // The legacy yyyyMMdd mask is a sibling overlay, not a child of the
        // stable date box. Bounds validate its identity; they never locate a
        // click. Refuse every other edit, including the second date box.
        if(!name.ToString().StartsWith("WindowsForms10.EDIT.",StringComparison.Ordinal)||
           !GetWindowRect(new IntPtr(edit),out target)||!GetWindowRect(info.Focus,out focused)||
           target.Right<=target.Left||target.Bottom<=target.Top||focused.Right<=focused.Left||focused.Bottom<=focused.Top||
           focused.Left<target.Left||focused.Top<target.Top||focused.Right>target.Right||focused.Bottom>target.Bottom)return 0;
        return info.Focus.ToInt64();
    }
    public static long FocusDate(long root,long edit,long group) {
        DateScope(root,edit,group);Activate(root);
        uint pid,owner=GetWindowThreadProcessId(new IntPtr(root),out pid),current=GetCurrentThreadId();
        bool attached=owner!=current;
        // SetFocus is a real OS focus transition with normal WM_SETFOCUS /
        // WM_KILLFOCUS events, not a fabricated focus message. Attach only
        // to the verified owner queue, and detach even when the provider fails.
        if(attached&&!AttachThreadInput(current,owner,true))throw new Exception("DATE_FOCUS_AVAILABILITY_BEFORE_INPUT: Date focus queue unavailable; no input sent");
        try {
            if(!IsActiveOwner(root))throw new Exception("DATE_FOCUS_AVAILABILITY_BEFORE_INPUT: Date owner inactive; no input sent");
            SetFocus(new IntPtr(edit));
        } finally {if(attached)AttachThreadInput(current,owner,false);}
        for(int i=0;i<40;i++) {
            if(!IsActiveOwner(root))throw new Exception("DATE_FOCUS_AVAILABILITY_BEFORE_INPUT: Date owner changed; no keyboard input sent");
            long focused=VerifiedDateFocus(root,edit,group);
            if(focused!=0)return focused;
            System.Threading.Thread.Sleep(50);
        }
        throw new Exception("DATE_FOCUS_AVAILABILITY_BEFORE_INPUT: Exact date did not receive focus; no keyboard input sent");
    }
    public static string[] WriteDateText(long root,long edit,long group,string digits) {
        return WriteDateMessages(root,edit,group,digits);
    }
    public static void DateText(long root,long edit,long group,string digits) {
        // Always edit the actual masked model, not just WM_SETTEXT display.
        // Search and full selected-axis readback still certify query scope.
        WriteDateText(root,edit,group,digits);
    }
    public static string[] WriteDateMessages(long root,long edit,long group,string digits) {
        // Control-scoped input. Never activates a window, links
        // input queues or emits global keyboard input. Every synchronous
        // message targets this owner-verified edit and is acknowledged.
        DateTime parsed;
        if(!DateTime.TryParseExact(digits,"yyyyMMdd",System.Globalization.CultureInfo.InvariantCulture,
                                  System.Globalization.DateTimeStyles.None,out parsed))throw new Exception("Invalid date input");
        DateScope(root,edit,group);
        string before=Text(edit);
        Message(edit,0xB1,0,-1); // EM_SETSEL, exact edit only.
        Message(edit,0x303,0,0); // WM_CLEAR follows the control's masked model.
        string cleared=Text(edit);
        if(cleared==before&&before!=""&&before!="________"&&before!="____/__/__")
            throw new Exception("Scoped date clear not acknowledged; no characters sent");
        Message(edit,0xB1,0,0);
        foreach(char c in digits) {
            DateScope(root,edit,group);
            string previous=Text(edit);long caret=Message(edit,0xB0,0,0);
            Message(edit,0x100,c,1); // WM_KEYDOWN initializes the control's key handler.
            Message(edit,0x102,c,1); // WM_CHAR is addressed, never global keyboard input.
            Message(edit,0x101,c,0xC0000001L);
            long after=Message(edit,0xB0,0,0);
            if(Text(edit)==previous&&(after&65535)<=(caret&65535))
                throw new Exception("Scoped date character not acknowledged; no further input");
        }
        string result=Text(edit);
        if(result.Replace("/","").Replace("-","")!=digits)
            throw new Exception("Scoped date readback differs; no query");
        return new string[]{before,cleared,result,result};
    }
    public static string[] PreviewHeader(long grid,int maxColumns) {
        Guid iid=new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");Accessibility.IAccessible a;
        Marshal.ThrowExceptionForHR(AccessibleObjectFromWindow(new IntPtr(grid),0xFFFFFFFCu,ref iid,out a));
        try {
            if(a.accChildCount<1)return new string[0];
            var row=a.get_accChild(1) as Accessibility.IAccessible;
            try {
                if(row==null)return new string[0];
                int columns=row.accChildCount;
                if(columns>maxColumns+2)return new string[0];
                var cells=new System.Collections.Generic.List<string>();
                for(int c=1;c<=columns;c++) {
                    var cell=row.get_accChild(c) as Accessibility.IAccessible;
                    try {cells.Add(cell!=null?cell.get_accName(0):row.get_accName(c));}
                    finally {ReleaseAccessible(cell);}
                }
                return cells.ToArray();
            }finally {ReleaseAccessible(row);}
        }finally {ReleaseAccessible(a);}
    }
    public static int[] PreviewShape(long grid) {
        // Metadata only. A wide/different or empty result must not all look
        // like an empty header diagnostic; never read data-cell values here.
        Guid iid=new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");Accessibility.IAccessible a;
        Marshal.ThrowExceptionForHR(AccessibleObjectFromWindow(new IntPtr(grid),0xFFFFFFFCu,ref iid,out a));
        try {
            int rows=a.accChildCount;if(rows<1)return new int[]{rows,0};
            var header=a.get_accChild(1) as Accessibility.IAccessible;
            try {return new int[]{rows,header==null?0:header.accChildCount};}
            finally {ReleaseAccessible(header);}
        }finally {ReleaseAccessible(a);}
    }
    public static int PreviewRowLowerBound(long grid,int stopAfter) {
        // Metadata only: stop once overflow is proved, not at the end of a
        // potentially huge result. This is a lower bound, NOT an exact count.
        // Release every cross-process COM reference even on a malformed grid.
        Guid iid=new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");Accessibility.IAccessible a;
        Marshal.ThrowExceptionForHR(AccessibleObjectFromWindow(new IntPtr(grid),0xFFFFFFFCu,ref iid,out a));
        try {
            int children=a.accChildCount,rows=0;
            if(children<1||children>1000000||stopAfter<1||stopAfter>1000000)
                throw new Exception("Unreviewed Preview dimension bound");
            for(int i=1;i<=children&&rows<stopAfter;i++) {
                var child=a.get_accChild(i) as Accessibility.IAccessible;
                if(child==null)throw new Exception("Missing native row during capacity readback");
                try {
                    int role=Convert.ToInt32(child.get_accRole(0));
                    if(role==28)rows++;
                    else if(role!=3)throw new Exception("Unreviewed native row role during capacity readback");
                } finally {if(Marshal.IsComObject(child))Marshal.ReleaseComObject(child);}
            }
            if(a.accChildCount!=children)throw new Exception("Preview dimensions changed during capacity readback");
            return rows;
        } finally {if(Marshal.IsComObject(a))Marshal.ReleaseComObject(a);}
    }
    public static string PreviewSignature(long grid) {
        // Constant bounded leading/trailing sample, not SourceRows/full-grid
        // traversal on every poll. Private hash detects a previous result;
        // identical or unproved outcomes stay unknown rather than fabricated.
        Guid iid=new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");Accessibility.IAccessible a;
        Marshal.ThrowExceptionForHR(AccessibleObjectFromWindow(new IntPtr(grid),0xFFFFFFFCu,ref iid,out a));
        var text=new StringBuilder();int count=a.accChildCount;text.Append(count).Append(':');
        var indices=new System.Collections.Generic.SortedSet<int>(new int[]{1,2,3,count-2,count-1,count});
        foreach(int i in indices) {
            if(i<1||i>count)continue;
            var row=a.get_accChild(i) as Accessibility.IAccessible;if(row==null)continue;
            try {
                int role=Convert.ToInt32(row.get_accRole(0)),n=row.accChildCount;
                text.Append(i).Append(':').Append(role).Append(':').Append(n).Append(':');
                if(role!=28||n>32)continue;
                for(int c=1;c<=n;c++) {
                    string value;
                    try {value=i==1?row.get_accName(c):row.get_accValue(c);}
                    catch(COMException e) {
                        if(e.ErrorCode!=unchecked((int)0x80020003)&&e.ErrorCode!=unchecked((int)0x80070057))throw;
                        var cell=row.get_accChild(c) as Accessibility.IAccessible;
                        try {value=cell==null?"":i==1?cell.get_accName(0):cell.get_accValue(0);}
                        finally {if(cell!=null&&Marshal.IsComObject(cell))Marshal.ReleaseComObject(cell);}
                    }
                    value=value??"";text.Append(value.Length).Append(':').Append(value.Substring(0,Math.Min(256,value.Length))).Append(';');
                }
            }finally {if(Marshal.IsComObject(row))Marshal.ReleaseComObject(row);}
        }
        if(Marshal.IsComObject(a))Marshal.ReleaseComObject(a);
        using(var sha=System.Security.Cryptography.SHA256.Create())
            return BitConverter.ToString(sha.ComputeHash(Encoding.UTF8.GetBytes(text.ToString()))).Replace("-","").ToLowerInvariant();
    }
    private static Accessibility.IAccessible[] SourceRows(long grid,int maxRows) {
        Guid iid=new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");Accessibility.IAccessible a;
        Marshal.ThrowExceptionForHR(AccessibleObjectFromWindow(new IntPtr(grid),0xFFFFFFFCu,ref iid,out a));
        int children=a.accChildCount;
        if(children<1||children>maxRows+4)throw new Exception("Preview row bound exceeded");
        var rows=new System.Collections.Generic.List<Accessibility.IAccessible>();
        for(int i=1;i<=children;i++) {
            var child=a.get_accChild(i) as Accessibility.IAccessible;
            if(child==null)throw new Exception("Missing accessible grid child");
            int role=Convert.ToInt32(child.get_accRole(0));
            if(role==28)rows.Add(child); // ROLE_SYSTEM_ROW, including the header.
            else if(role!=3)throw new Exception("Unexpected non-row grid child role="+role);
            // ROLE_SYSTEM_SCROLLBAR has five children, not five market cells.
        }
        if(rows.Count>maxRows+2)throw new Exception("Source row bound exceeded");
        return rows.ToArray();
    }
    [DllImport("oleacc.dll")]
    private static extern int AccessibleChildren(Accessibility.IAccessible container,int start,int count,
        [Out,MarshalAs(UnmanagedType.LPArray,ArraySubType=UnmanagedType.Struct,SizeParamIndex=2)] object[] children,
        out int obtained);
    public const string ReadbackContract="owned_mta4_shared_row_complete_stability_v7";
    private static void ReleaseAccessible(object value) {
        if(value!=null&&Marshal.IsComObject(value))Marshal.ReleaseComObject(value);
    }
    private static void ReleaseRows(Accessibility.IAccessible[] rows) {
        if(rows!=null)foreach(var row in rows)ReleaseAccessible(row);
    }
    private static Accessibility.IAccessible[] SourceRowsBatched(long grid,int maxRows) {
        // The documented MSAA API returns child IDs or IDispatch objects in
        // one bounded call. Read and validate EVERY row role; never treat
        // scrollbars as records or use an estimated count as observations.
        Guid iid=new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");Accessibility.IAccessible a;
        Marshal.ThrowExceptionForHR(AccessibleObjectFromWindow(new IntPtr(grid),0xFFFFFFFCu,ref iid,out a));
        var rows=new System.Collections.Generic.List<Accessibility.IAccessible>();
        object[] children=null;
        try {
            int count=a.accChildCount;
            if(count<1||count>maxRows+4)throw new Exception("Preview row bound exceeded");
            children=new object[count];int obtained;
            int hr=AccessibleChildren(a,0,count,children,out obtained);
            // A transport error must stop, not silently adopt a partial tree.
            Marshal.ThrowExceptionForHR(hr);
            if(obtained!=count)throw new Exception("Incomplete native row enumeration");
            for(int i=0;i<count;i++) {
                var child=children[i] as Accessibility.IAccessible;
                if(child==null&&children[i] is int)child=a.get_accChild(children[i]) as Accessibility.IAccessible;
                if(child==null)throw new Exception("Missing accessible grid child");
                children[i]=null; // The local row reference now owns this COM acquisition.
                bool retained=false;
                try {
                    int role=Convert.ToInt32(child.get_accRole(0));
                    if(role==28){rows.Add(child);retained=true;}
                    else if(role!=3)throw new Exception("Unexpected non-row grid child role="+role);
                }finally {if(!retained)ReleaseAccessible(child);}
            }
            if(a.accChildCount!=count)throw new Exception("Preview dimensions changed during row enumeration");
            if(rows.Count>maxRows+2)throw new Exception("Source row bound exceeded");
            return rows.ToArray();
        }catch {ReleaseRows(rows.ToArray());throw;}
        finally {
            if(children!=null)foreach(var child in children)ReleaseAccessible(child);
            ReleaseAccessible(a);
        }
    }
    public static object[] Preview(long grid,int maxRows,int maxColumns) {
        var sourceRows=SourceRows(grid,maxRows);
        try {return PreviewRows(sourceRows,maxColumns);}
        finally {ReleaseRows(sourceRows);}
    }
    private static void VerifyPreviewRowStability(long grid,int maxRows,int expectedRows) {
        // Recheck EVERY current child role through the standard MSAA child-ID
        // property, not thousands of new IDispatch/RCW objects. Dimensions,
        // role allowlist and exact record-row count are all still checked.
        // Unsupported child IDs alone use the original complete enumeration.
        Guid iid=new Guid("618736E0-3C3D-11CF-810C-00AA00389B71");Accessibility.IAccessible a;
        Marshal.ThrowExceptionForHR(AccessibleObjectFromWindow(new IntPtr(grid),0xFFFFFFFCu,ref iid,out a));
        bool unsupported=false;
        try {
            int count=a.accChildCount,rows=0;
            if(count<1||count>maxRows+4)throw new Exception("Preview row bound exceeded");
            for(int i=1;i<=count;i++) {
                object value;
                try {value=a.get_accRole(i);}
                catch(COMException error) {
                    if(error.ErrorCode!=unchecked((int)0x80020003)&&error.ErrorCode!=unchecked((int)0x80070057))throw;
                    unsupported=true;break;
                }
                if(!(value is int))throw new Exception("Unreviewed native child-role type");
                int role=(int)value;
                if(role==28)rows++;
                else if(role!=3)throw new Exception("Unexpected non-row grid child role="+role);
            }
            if(!unsupported&&(a.accChildCount!=count||rows!=expectedRows))
                throw new Exception("Source grid changed during readback");
        }finally {ReleaseAccessible(a);}
        if(unsupported) {
            var verifiedRows=SourceRowsBatched(grid,maxRows);
            try {if(verifiedRows.Length!=expectedRows)throw new Exception("Source grid changed during readback");}
            finally {ReleaseRows(verifiedRows);}
        }
    }
    private static object[] PreviewRows(Accessibility.IAccessible[] sourceRows,int maxColumns) {
        var result=new System.Collections.Generic.List<object>();
        // Read header and bounded leading/trailing rows before export clears it.
        for(int i=1;i<=sourceRows.Length;i++) {
            if(i>4&&i<sourceRows.Length-2)continue;
            var row=sourceRows[i-1];
            int columns=row.accChildCount;
            if(columns>maxColumns+2)throw new Exception("Preview column bound exceeded");
            var cells=new System.Collections.Generic.List<string>();
            for(int c=1;c<=columns;c++) {
                Accessibility.IAccessible cell=row.get_accChild(c) as Accessibility.IAccessible;
                try {
                    cells.Add(i==1?(cell!=null?cell.get_accName(0):row.get_accName(c)):
                        (cell!=null?cell.get_accValue(0):row.get_accValue(c)));
                }finally {ReleaseAccessible(cell);}
            }
            result.Add(new object[]{i,cells.ToArray()});
        }
        return new object[]{sourceRows.Length,result.ToArray()};
    }
    private static string lastProgressPath;
    private static int lastScanned=-1,lastTotal=-1;
    [DllImport("kernel32.dll",EntryPoint="MoveFileExW",CharSet=CharSet.Unicode,SetLastError=true)]
    private static extern bool MoveProgressFile(string existing,string destination,uint flags);
    public static void WriteArtifact(string path,string text) {
        // Source actions are NEVER retried here. Retry only local publication;
        // a canceled UNC write must not truncate a visible stage/response.
        for(int attempt=0;;attempt++) {
            string temporary=path+"."+Guid.NewGuid().ToString("N")+".tmp";
            try {
                using(var stream=new System.IO.FileStream(temporary,System.IO.FileMode.CreateNew,
                        System.IO.FileAccess.Write,System.IO.FileShare.None,65536)) {
                    using(var writer=new System.IO.StreamWriter(stream,new UTF8Encoding(false),65536,true)) {
                        writer.Write(text);writer.Flush();
                    }
                    stream.Flush(true);
                }
                // File.Replace is unsupported on WSL UNC. Flush the complete
                // sibling first, then atomically publish without a truncation.
                if(!MoveProgressFile(temporary,path,1u))throw new System.IO.IOException(
                    "Atomic TEJ artifact publication failed",new System.ComponentModel.Win32Exception(Marshal.GetLastWin32Error()));
                return;
            }catch(System.IO.IOException) {
                if(attempt>=2)throw;
                System.Threading.Thread.Sleep(attempt==0?25:100);
            }finally {
                try{if(System.IO.File.Exists(temporary))System.IO.File.Delete(temporary);}
                catch(System.IO.IOException){}catch(UnauthorizedAccessException){}
            }
        }
    }
    public static void WriteProgress(string path,string task,string attempt,string stage,int scanned,int total) {
        WriteProgressCore(path,task,attempt,stage,scanned,total,null);
    }
    public static void WriteScopeProgress(string path,string task,string attempt,string phase) {
        if(phase!="context_and_source_binding"&&phase!="field_selection"&&
           phase!="company_universe_and_lookup"&&phase!="date_model_and_lookup"&&
           phase!="company_selection_and_verification"&&phase!="date_selection_and_verification"&&
           phase!="final_source_and_preview_guards")return;
        WriteProgressCore(path,task,attempt,"preparing_scope",-1,-1,phase);
    }
    private static void WriteProgressCore(string path,string task,string attempt,string stage,int scanned,int total,string phase) {
        // Display-only, bounded metadata. No values, HWND, account or private
        // exception strings; no UI calls and no query-deadline renewal.
        if(String.IsNullOrEmpty(path)||!path.EndsWith(".json.progress.json")||
           !System.Text.RegularExpressions.Regex.IsMatch(task??"","^[0-9a-f]{24}$")||
           !System.Text.RegularExpressions.Regex.IsMatch(attempt??"","^"+task+"-[0-9a-f]{32}$")||
           (stage!="preparing_scope"&&stage!="awaiting_preview"&&stage!="reading_preview"&&stage!="response_saved"))return;
        if(scanned<0&&stage=="response_saved"&&path==lastProgressPath){scanned=lastScanned;total=lastTotal;}
        if(scanned>=0&&scanned<=total&&total<=10001){lastScanned=scanned;lastTotal=total;lastProgressPath=path;}
        string slots=scanned>=0&&scanned<=total&&total<=10001?
            ",\"scanned_row_slots\":"+scanned+",\"total_row_slots\":"+total:"";
        if(phase!=null)slots+=",\"scope_phase\":\""+phase+"\"";
        string json="{\"contract\":\"tej_native_readback_progress_v1\",\"task_id\":\""+task+
            "\",\"attempt_id\":\""+attempt+"\",\"stage\":\""+stage+
            "\",\"observed_at_utc\":\""+DateTime.UtcNow.ToString("o")+"\""+slots+"}";
        string temporary=path+".tmp";
        try {
            System.IO.File.WriteAllText(temporary,json,new UTF8Encoding(false));
            // ReplaceFile/File.Replace is unsupported by WSL's UNC provider.
            // A same-directory rename with REPLACE_EXISTING works on NTFS and
            // the verified WSL path, without a non-atomic truncate fallback.
            MoveProgressFile(temporary,path,1u);
        }catch(System.IO.IOException){}catch(UnauthorizedAccessException){}
        // A failed progress write must never fail or repeat an acquisition.
    }
    public static object[][] FullPreview(long grid,int maxRows,int maxColumns,out int objectFallbackCells) {
        return FullPreview(grid,maxRows,maxColumns,out objectFallbackCells,null,null,null);
    }
    public static object[][] FullPreview(long grid,int maxRows,int maxColumns,out int objectFallbackCells,
                                        string progressPath,string task,string attempt) {
        var sourceRows=SourceRows(grid,maxRows);
        try {return FullPreviewRows(grid,maxRows,maxColumns,sourceRows,false,out objectFallbackCells,progressPath,task,attempt);}
        finally {ReleaseRows(sourceRows);}
    }
    public static object[][] CaptureFullPreview(long grid,int maxRows,int maxColumns,out int objectFallbackCells,
                                                out object[] sample,out double[] timing,
                                                string progressPath,string task,string attempt) {
        // Only HWND/bounds/strings cross apartments. The worker acquires and
        // releases its OWN public COM interfaces; no UI actions or queries.
        object[][] result=null;object[] workerSample=null;double[] workerTiming=null;
        int fallback=0;Exception error=null;
        var worker=new System.Threading.Thread(()=>{
            try {result=CaptureFullPreviewCore(grid,maxRows,maxColumns,out fallback,
                out workerSample,out workerTiming,progressPath,task,attempt);}
            catch(Exception failure){error=failure;}
        });
        worker.IsBackground=true;worker.SetApartmentState(System.Threading.ApartmentState.MTA);worker.Start();
        if(!worker.Join(300000))throw new TimeoutException("Owned readback worker unresolved; preserve source attempt, no query repeat");
        if(error!=null)throw new Exception("Owned complete readback failed",error);
        objectFallbackCells=fallback;sample=workerSample;timing=workerTiming;return result;
    }
    private static object[][] CaptureFullPreviewCore(long grid,int maxRows,int maxColumns,out int objectFallbackCells,
                                                out object[] sample,out double[] timing,
                                                string progressPath,string task,string attempt) {
        // Share the first validated enumeration between the independent
        // object-path sample and child-ID full readback. Retain a SECOND full
        // role/count read for post-readback stability. No omitted verification,
        // cached source values across attempts, parallel UI actions or queries.
        var clock=System.Diagnostics.Stopwatch.StartNew();
        var sourceRows=SourceRowsBatched(grid,maxRows);double enumeration=clock.Elapsed.TotalSeconds;
        try {
            clock.Restart();sample=PreviewRows(sourceRows,maxColumns);double sampleSeconds=clock.Elapsed.TotalSeconds;
            clock.Restart();var result=FullPreviewRows(grid,maxRows,maxColumns,sourceRows,true,
                out objectFallbackCells,progressPath,task,attempt);
            timing=new double[]{enumeration,sampleSeconds,clock.Elapsed.TotalSeconds};
            return result;
        }finally {ReleaseRows(sourceRows);}
    }
    private static object[][] FullPreviewRows(long grid,int maxRows,int maxColumns,
                                        Accessibility.IAccessible[] sourceRows,bool batchedVerification,
                                        out int objectFallbackCells,string progressPath,string task,string attempt) {
        if(batchedVerification&&sourceRows.Length>=512&&
           System.Threading.Thread.CurrentThread.GetApartmentState()==System.Threading.ApartmentState.MTA)
            return ParallelPreviewRows(grid,maxRows,maxColumns,sourceRows,out objectFallbackCells,progressPath,task,attempt);
        objectFallbackCells=0;
        int count=sourceRows.Length;
        if(count<2)throw new Exception("Source Preview has no rows");
        var rows=new System.Collections.Generic.List<object[]>();long totalCharacters=0;
        var progressClock=System.Diagnostics.Stopwatch.StartNew();
        WriteProgress(progressPath,task,attempt,"reading_preview",0,count-1);
        for(int i=1;i<=count;i++) {
            bool blank;
            var cells=ReadPreviewRow(sourceRows[i-1],i,maxColumns,ref totalCharacters,ref objectFallbackCells,out blank);
            if(i==count&&blank)continue; // DataGridView's empty new-row affordance.
            rows.Add(cells);
            // No new COM reads for progress, and no disk write per cell/row.
            if(progressClock.ElapsedMilliseconds>=2000) {
                WriteProgress(progressPath,task,attempt,"reading_preview",i-1,count-1);
                progressClock.Restart();
            }
        }
        if(batchedVerification)VerifyPreviewRowStability(grid,maxRows,count);
        else {
            var verifiedRows=SourceRows(grid,maxRows);
            try {if(verifiedRows.Length!=count)throw new Exception("Source grid changed during readback");}
            finally {ReleaseRows(verifiedRows);}
        }
        WriteProgress(progressPath,task,attempt,"reading_preview",count-1,count-1);
        return rows.ToArray();
    }
    private static object[][] ParallelPreviewRows(long grid,int maxRows,int maxColumns,
                                        Accessibility.IAccessible[] sourceRows,out int objectFallbackCells,
                                        string progressPath,string task,string attempt) {
        // All RCWs originate and remain in the process MTA. Workers ONLY read
        // disjoint complete rows; the query and every UI action stay serial.
        // The final fresh whole-grid role/count verification is unchanged.
        int count=sourceRows.Length,fallback=0,completed=0;long characters=0;
        var result=new object[count][];
        var progressClock=System.Diagnostics.Stopwatch.StartNew();var progressGuard=new object();
        WriteProgress(progressPath,task,attempt,"reading_preview",0,count-1);
        System.Threading.Tasks.Parallel.For(0,count,
            new System.Threading.Tasks.ParallelOptions{MaxDegreeOfParallelism=4},i=>{
            if(System.Threading.Thread.CurrentThread.GetApartmentState()!=System.Threading.ApartmentState.MTA)
                throw new Exception("Unreviewed readback apartment; no partial adoption");
            bool blank;
            var cells=ReadPreviewRow(sourceRows[i],i+1,maxColumns,ref characters,ref fallback,out blank);
            if(i!=count-1||!blank)result[i]=cells;
            if(i>0)System.Threading.Interlocked.Increment(ref completed);
            lock(progressGuard) {
                if(progressClock.ElapsedMilliseconds>=2000) {
                    WriteProgress(progressPath,task,attempt,"reading_preview",completed,count-1);
                    progressClock.Restart();
                }
            }
        });
        if(completed!=count-1)throw new Exception("Incomplete parallel row readback; no partial adoption");
        VerifyPreviewRowStability(grid,maxRows,count);
        var rows=new System.Collections.Generic.List<object[]>();
        for(int i=0;i<count;i++) {
            if(result[i]==null) {
                if(i!=count-1)throw new Exception("Missing complete parallel row; no partial adoption");
            }else rows.Add(result[i]);
        }
        WriteProgress(progressPath,task,attempt,"reading_preview",count-1,count-1);
        objectFallbackCells=fallback;return rows.ToArray();
    }
    private static object[] ReadPreviewRow(Accessibility.IAccessible row,int rowNumber,int maxColumns,
                                         ref long totalCharacters,ref int fallback,out bool blank) {
        // One shared value/shape/error contract for serial and parallel modes.
        // The header can have one extra corner; prove EACH data row's layout.
        // Preserve exact BSTR/null values, never parse/round financial numbers.
        int columns=row.accChildCount,skip=columns-maxColumns;
        if(skip<0||skip>1)throw new Exception("Unexpected full Preview row schema at index "+rowNumber+": columns="+columns);
        var cells=new object[maxColumns];blank=true;
        for(int c=skip+1;c<=columns;c++) {
            string value;
            if(rowNumber==1) {
                var cell=row.get_accChild(c) as Accessibility.IAccessible;
                try {value=cell!=null?cell.get_accName(0):row.get_accName(c);}
                finally {ReleaseAccessible(cell);}
            }else {
                try {value=row.get_accValue(c);}
                catch(COMException error) {
                    // Unsupported property/ID alone uses the original path.
                    // RPC, disconnection and unknown errors stop adoption.
                    if(error.ErrorCode!=unchecked((int)0x80020003)&&error.ErrorCode!=unchecked((int)0x80070057))throw;
                    var cell=row.get_accChild(c) as Accessibility.IAccessible;
                    try {value=cell!=null?cell.get_accValue(0):row.get_accValue(c);System.Threading.Interlocked.Increment(ref fallback);}
                    finally {ReleaseAccessible(cell);}
                }
            }
            if(value!=null&&System.Threading.Interlocked.Add(ref totalCharacters,value.Length)>64000000)
                throw new Exception("Source display text exceeds reviewed memory bound; preserve result for scoped recovery");
            cells[c-skip-1]=value;if(!String.IsNullOrEmpty(value))blank=false;
        }
        return cells;
    }
}
'@ -ReferencedAssemblies @([Accessibility.IAccessible].Assembly.Location,[Windows.Forms.SendKeys].Assembly.Location) @compileOptions
}
function Initialize-TejNativeHelper([string]$BridgeFile,[string]$CacheDirectory) {
    # Cache CODE only. No source selection, COM object, query outcome, data,
    # authorization verdict or mutable helper state survives a PowerShell run.
    # Bind every generated DLL to the exact bridge, C# and compiler/runtime/
    # reference bytes. All generations and rejected manifests are retained.
    $cacheClock=[Diagnostics.Stopwatch]::StartNew();$cacheTimings=@{}
    $nativeText=[regex]::Match([IO.File]::ReadAllText($BridgeFile),"(?s)Add-Type -TypeDefinition @'\r?\n(.*?)\r?\n'@")
    if(-not $nativeText.Success){throw 'Canonical native helper source missing'}
    function Digest-Text([string]$value) {
        $sha=[Security.Cryptography.SHA256]::Create()
        try{return ([BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($value)))).Replace('-','').ToLowerInvariant()}
        finally{$sha.Dispose()}
    }
    function Digest-File([string]$path) {
        $sha=[Security.Cryptography.SHA256]::Create();$stream=$null
        try {
            # SHA256.ComputeHash reads small blocks. Keep the exact byte check,
            # but coalesce the physical reads and let Windows prefetch this
            # sequential pass; do not memoize mutable runtime file metadata.
            $stream=[IO.FileStream]::new($path,[IO.FileMode]::Open,[IO.FileAccess]::Read,
                [IO.FileShare]::Read,1048576,[IO.FileOptions]::SequentialScan)
            return ([BitConverter]::ToString($sha.ComputeHash($stream))).Replace('-','').ToLowerInvariant()
        } finally {if($null -ne $stream){$stream.Dispose()};$sha.Dispose()}
    }
    $runtime=[Runtime.InteropServices.RuntimeEnvironment]::GetRuntimeDirectory()
    $references=@([Accessibility.IAccessible].Assembly.Location,[Windows.Forms.SendKeys].Assembly.Location,
                  [string].Assembly.Location,[Uri].Assembly.Location,[Linq.Enumerable].Assembly.Location)
    $environment=[ordered]@{powershell=$PSVersionTable.PSVersion.ToString();clr=[Environment]::Version.ToString();
        process_64bit=[Environment]::Is64BitProcess;
        compiler_sha256=Digest-File (Join-Path $runtime 'csc.exe');
        references=@($references|ForEach-Object{Digest-File $_})}
    $bridgeHash=Digest-File $BridgeFile
    $sourceHash=Digest-Text $nativeText.Groups[1].Value
    $fingerprint=Digest-Text (([ordered]@{bridge=$bridgeHash;source=$sourceHash;environment=$environment})|ConvertTo-Json -Depth 5 -Compress)
    $cacheTimings.fingerprint_seconds=$cacheClock.Elapsed.TotalSeconds
    $directory=Join-Path $CacheDirectory $fingerprint
    [void][IO.Directory]::CreateDirectory($directory)
    if(([IO.File]::GetAttributes($directory) -band [IO.FileAttributes]::ReparsePoint) -ne 0){throw 'Native cache directory cannot redirect ownership'}
    $gate=[Threading.Mutex]::new($false,('Local\StockAgentTEJNativeCompile-'+$fingerprint));$owns=$false
    try {
        $owns=$gate.WaitOne(10000);if(-not $owns){throw 'Native compilation owner unavailable'}
        $manifest=Join-Path $directory 'active.json';$dll=$null;$cacheState='built';$rejection=$null
        if(Test-Path -LiteralPath $manifest) {
            try {
                $info=Get-Item -LiteralPath $manifest
                if($info.Length -gt 16384 -or ($info.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0){throw 'manifest_bound_or_redirect'}
                $saved=Get-Content -LiteralPath $manifest -Raw -Encoding UTF8|ConvertFrom-Json
                if($saved.contract -cne 'exact_native_code_compilation_cache_v1' -or $saved.fingerprint -cne $fingerprint -or
                   $saved.bridge_sha256 -cne $bridgeHash -or $saved.source_sha256 -cne $sourceHash -or
                   (($saved.environment|ConvertTo-Json -Depth 5 -Compress) -cne ($environment|ConvertTo-Json -Depth 5 -Compress)) -or
                   $saved.dll -cnotmatch '^[0-9a-f]{32}\.dll$' -or $saved.dll_sha256 -cnotmatch '^[0-9a-f]{64}$'){
                    throw 'manifest_identity'
                }
                $candidate=Join-Path $directory $saved.dll;$binary=Get-Item -LiteralPath $candidate
                if($binary.Length -lt 1 -or $binary.Length -gt 2097152 -or
                   ($binary.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0 -or
                   (Digest-File $candidate) -cne $saved.dll_sha256){throw 'binary_bound_or_digest'}
                $dll=$candidate;$cacheState='hit'
            }catch{$rejection='cache_identity_or_bytes_rejected';$cacheState='rebuilt';$dll=$null}
        }
        if($null -eq $dll) {
            $name=[Guid]::NewGuid().ToString('N')+'.dll';$dll=Join-Path $directory $name
            Compile-TejNativeHelper $dll
            $saved=[ordered]@{contract='exact_native_code_compilation_cache_v1';fingerprint=$fingerprint;
                bridge_sha256=$bridgeHash;source_sha256=$sourceHash;environment=$environment;dll=$name;
                dll_sha256=Digest-File $dll;
                built_at_utc=[DateTime]::UtcNow.ToString('o');rejection=$rejection}
            $temporary=Join-Path $directory ([Guid]::NewGuid().ToString('N')+'.prepared.json')
            [IO.File]::WriteAllText($temporary,($saved|ConvertTo-Json -Depth 5 -Compress),[Text.UTF8Encoding]::new($false))
            if(Test-Path -LiteralPath $manifest){[IO.File]::Replace($temporary,$manifest,($manifest+'.'+[Guid]::NewGuid().ToString('N')+'.retained.json'))}
            else{[IO.File]::Move($temporary,$manifest)}
        }
        # Add-Type -OutputAssembly emits without loading on Windows PowerShell.
        # Each fresh worker loads exactly one immutable, checked generation.
        $cacheTimings.prepare_or_compile_seconds=$cacheClock.Elapsed.TotalSeconds-$cacheTimings.fingerprint_seconds
        if(-not ('TejBridgeNative' -as [type])){Add-Type -LiteralPath $dll}
        $loaded=('TejBridgeNative' -as [type]).Assembly.Location
        if([IO.Path]::GetFullPath($loaded) -cne [IO.Path]::GetFullPath($dll) -or
           (Digest-File $dll) -cne $saved.dll_sha256){throw 'Loaded native code differs from its generation'}
        $cacheTimings.load_and_verify_seconds=$cacheClock.Elapsed.TotalSeconds-$cacheTimings.fingerprint_seconds-$cacheTimings.prepare_or_compile_seconds
        return @{contract='exact_native_code_compilation_cache_v1';state=$cacheState;fingerprint=$fingerprint;
            bridge_sha256=$bridgeHash;source_sha256=$sourceHash;dll_sha256=$saved.dll_sha256;rejection=$rejection;timings=$cacheTimings}
    } finally {if($owns){$gate.ReleaseMutex()};$gate.Dispose()}
}
$nativeCache=Initialize-TejNativeHelper $PSCommandPath (Join-Path ([Environment]::GetFolderPath('LocalApplicationData')) 'StockAgent\TEJSmartWizard\NativeHelpers')

if(Test-Path -LiteralPath $Output){throw 'Refusing to overwrite bridge evidence'}
$requestDoc=Get-Content -LiteralPath $Request -Raw -Encoding UTF8 | ConvertFrom-Json
if($requestDoc.desktop_input_contract -and $requestDoc.desktop_input_contract -cne [TejBridgeNative]::InputContract){throw 'Incompatible desktop input contract'}
if($requestDoc.contract_version -ne 4 -or $requestDoc.action -notin @('inspect','inspect_notices','inspect_source_binding','repair_source_binding','inspect_date_input','inspect_query_runtime','preserve_unbound_preview','probe_date_focus','probe_date_input','confirm_metadata_error_cleared','plan','recover_plan','resume_plan_empty_fields','download','resolve_empty','recover_preview','ack_excel_error','ack_source_memory_error','ack_preview_column_limit')){throw 'Unsupported request contract'}
$titlePrefix='TEJ Smart Wizard (Version 4.1.1.7) -- '
if($ExpectedTitle -cne ($titlePrefix+$ExpectedWorkbook) -and
   (-not $ExpectedTitle.StartsWith($titlePrefix,[StringComparison]::Ordinal) -or
    -not $ExpectedTitle.EndsWith(('\'+$ExpectedWorkbook),[StringComparison]::Ordinal))){throw 'Unreviewed wizard version or workbook'}
if($requestDoc.fields.Count -lt 1 -or $requestDoc.fields.Count -gt 2000){throw 'Unreviewed field bound'}
if($requestDoc.max_cells -lt 100 -or $requestDoc.max_cells -gt 400000 -or $requestDoc.max_rows -lt 1 -or $requestDoc.max_rows -gt 10000){throw 'Unreviewed output bound'}
$scopeRowBudget=[int]$requestDoc.max_rows
if($null -ne $requestDoc.max_scope_rows -or $null -ne $requestDoc.query_scope_contract) {
    if($requestDoc.query_scope_contract -cne 'bounded_scope_geometry_independent_native_readback_v1' -or
       ($requestDoc.max_scope_rows -isnot [int] -and $requestDoc.max_scope_rows -isnot [long]) -or
       $requestDoc.max_scope_rows -lt 1 -or $requestDoc.max_scope_rows -gt 50000) {
        throw 'Unreviewed independent source scope budget'
    }
    if($requestDoc.source_key_mode -notin @(1,3)){$scopeRowBudget=[int]$requestDoc.max_scope_rows}
}
$mutex=[Threading.Mutex]::new($false,'Local\StockAgentTEJSmartWizardOwner')
$owns=$false
$querySubmissionPossible=$false
$sourceKeyMode=$null
$excel=$null;$book=$null;$sheet=$null;$range=$null
$progressPath=Join-Path (Join-Path ([IO.Path]::GetDirectoryName([IO.Path]::GetDirectoryName($Output))) 'progress') ([IO.Path]::GetFileName($Output)+'.progress.json')
function Write-DownloadProgress([string]$stage) {
    [TejBridgeNative]::WriteProgress($progressPath,[string]$requestDoc.task_id,
        [IO.Path]::GetFileNameWithoutExtension($Output),$stage,-1,-1)
}
function Write-ScopeProgress([string]$phase) {
    if($requestDoc.action -in @('download','plan')) {
        [TejBridgeNative]::WriteScopeProgress($progressPath,[string]$requestDoc.task_id,
            [IO.Path]::GetFileNameWithoutExtension($Output),$phase)
    }
}
$scopeClock=[Diagnostics.Stopwatch]::StartNew();$scopeLast=0.0;$scopeTimings=@{}
$companyMembershipProof=$null
$initializationSeconds=$bridgeClock.Elapsed.TotalSeconds
$flowTimings=@{initialization_compile_seconds=$initializationSeconds}
function Write-FlowTiming {
    # Separate optional telemetry, never part of source adoption/retry proof.
    try {
        $flow=@{contract='tej_monotonic_windows_full_flow_v1';task_id=$requestDoc.task_id;
            query_attempt_id=$requestDoc.query_attempt_id;action=$requestDoc.action;
            observed_at_utc=[DateTime]::UtcNow.ToString('o');phases=$flowTimings;
            native_helper_cache=$nativeCache;
            prebridge_timing=$tejBridgeWrapperTiming;
            windows_bridge_seconds=$bridgeClock.Elapsed.TotalSeconds;
            windows_cpu_seconds=[Diagnostics.Process]::GetCurrentProcess().TotalProcessorTime.TotalSeconds}
        [TejBridgeNative]::WriteArtifact(($Output+'.flow.json'),($flow|ConvertTo-Json -Depth 4 -Compress))
    } catch {} # A telemetry failure must not repeat or invalidate the query.
}
function Stamp-ScopeTiming([string]$name) {
    $now=$scopeClock.Elapsed.TotalSeconds
    $scopeTimings[$name]=$now-$script:scopeLast;$script:scopeLast=$now
}
function Get-TejPreparationFailureCode([string]$message,[bool]$noticesAbsent) {
    # Pure classification. Never inspect/acknowledge a dialog, repeat input or
    # infer whether Preview was submitted. The catch's exact boundary does that.
    if($message -cmatch 'SOURCE_BINDING_BEFORE_QUERY:'){return 'local_source_binding_failed_before_preview'}
    if($message -cmatch 'DESKTOP_CONTEXT_BEFORE_QUERY:'){return 'desktop_context_unavailable_before_preview'}
    if($message -cmatch 'DATE_INPUT_BEFORE_QUERY:') {
        if($message -cmatch 'Foreground unavailable; no input sent|DATE_FOCUS_AVAILABILITY_BEFORE_INPUT:'){
            return 'desktop_foreground_unavailable_before_preview'
        }
        return 'local_date_input_failed_before_preview'
    }
    if($noticesAbsent -and $message -cmatch 'LOCAL_SELECTION_BEFORE_QUERY:'){return 'local_list_selection_failed_before_preview'}
    if($noticesAbsent -and $message -cmatch 'QUERY_ACTIVATION_BEFORE_QUERY:'){return 'local_query_activation_failed_before_preview'}
    return 'local_query_preparation_failed_before_preview'
}
try {
    $owns=$mutex.WaitOne(0)
    if(-not $owns){throw 'Another StockAgent desktop query owns this session'}
    Write-ScopeProgress 'context_and_source_binding'
    try {
        [TejBridgeNative]::AssertControlScope($ExpectedWindow,$ExpectedWindow,$TejProcessId,$ExpectedTitle)
        $root=[Windows.Automation.AutomationElement]::FromHandle([IntPtr]$ExpectedWindow)
    }catch {throw 'DESKTOP_CONTEXT_BEFORE_QUERY: exact owned query window unavailable before source preparation'}
    function Assert-Scope([long]$h) {
        [TejBridgeNative]::AssertControlScope($ExpectedWindow,$h,$TejProcessId,$ExpectedTitle)
    }
    if($root.Current.Name -cne $ExpectedTitle -or $root.Current.ProcessId -ne $TejProcessId){throw 'DESKTOP_CONTEXT_BEFORE_QUERY: exact query scope changed'}
    # ActiveWorkbook/Application.Hwnd follow the user's current Excel view,
    # not the independent Wizard's pinned workbook. Read ONLY its exact named
    # book/window; never activate a workbook or select another Excel instance.
    try {
        $excel=[Runtime.InteropServices.Marshal]::GetActiveObject('Excel.Application')
        $book=$excel.Workbooks.Item($ExpectedWorkbook)
        if($null -eq $book -or $book.Name -cne $ExpectedWorkbook -or $book.Windows.Count -ne 1 -or
           $book.Windows.Item(1).Hwnd -ne $ExpectedExcelWindow -or
           -not [TejBridgeNative]::IsWindow([IntPtr]$ExpectedExcelWindow) -or
           ($ExpectedTitle -cne ($titlePrefix+$book.Name) -and $ExpectedTitle -cne ($titlePrefix+$book.FullName))) {
            throw 'Pinned workbook/window unavailable'
        }
    } catch {throw ('DESKTOP_CONTEXT_BEFORE_QUERY: '+$_.Exception.Message)}
    if($requestDoc.action -eq 'inspect_notices') {
        # Exact-owner, bounded diagnostic only. Text stays in the private
        # acquisition directory; no acknowledgement, source/input or query.
        $notices=@(foreach($handle in [TejBridgeNative]::Dialogs($ExpectedWindow)) {
            $notice=[Windows.Automation.AutomationElement]::FromHandle([IntPtr]$handle)
            if($notice.Current.ProcessId -ne $TejProcessId){throw 'Foreign notice owner'}
            $nodes=$notice.FindAll([Windows.Automation.TreeScope]::Descendants,[Windows.Automation.Condition]::TrueCondition)
            if($nodes.Count -gt 64){throw 'Notice diagnostic bound exceeded'}
            @{handle=$handle;name=$notice.Current.Name;owner=[TejBridgeNative]::GetWindow([IntPtr]$handle,4).ToInt64();
              controls=@($nodes|ForEach-Object {@{class=$_.Current.ClassName;name=$_.Current.Name;enabled=$_.Current.IsEnabled;handle=$_.Current.NativeWindowHandle}})}
        })
        $processWindows=@(foreach($handle in [TejBridgeNative]::VisibleProcessWindows($ExpectedWindow)) {
            $window=[Windows.Automation.AutomationElement]::FromHandle([IntPtr]$handle)
            if($window.Current.ProcessId -ne $TejProcessId){throw 'Diagnostic window owner changed'}
            # Names and exact handles remain private, like notice text. No
            # text-box values, credentials or workbook cells are inspected.
            $labels=@();$childControlCount=$null;$childClasses=@();$childControlTypes=@()
            if($handle -ne $ExpectedWindow -and $window.Current.ClassName -ceq '#32770') {
                $nodes=$window.FindAll([Windows.Automation.TreeScope]::Descendants,[Windows.Automation.Condition]::TrueCondition)
                if($nodes.Count -gt 64){throw 'Auxiliary dialog diagnostic bound exceeded'}
                $childControlCount=$nodes.Count
                $childClasses=@($nodes|ForEach-Object {$_.Current.ClassName})
                $childControlTypes=@($nodes|ForEach-Object {$_.Current.ControlType.ProgrammaticName})
                # Legacy connector controls can be exposed as unnamed Pane
                # elements rather than UIA Text/Button. Read only native
                # Static/Button captions, never Edit controls or credentials.
                $labels=@(foreach($class in @('Static','Button')) {
                    foreach($child in [TejBridgeNative]::Children($handle,$class)) {
                        $captionOwner=[uint32]0
                        [void][TejBridgeNative]::GetWindowThreadProcessId([IntPtr]$child,[ref]$captionOwner)
                        if($captionOwner -ne $TejProcessId -or -not [TejBridgeNative]::IsChild([IntPtr]$handle,[IntPtr]$child)){throw 'Auxiliary caption owner changed'}
                        @{class=$class;native_caption=[TejBridgeNative]::Text($child);
                          enabled=[TejBridgeNative]::IsWindowEnabled([IntPtr]$child);handle=$child}
                    }
                })
                if($labels.Count -gt 64){throw 'Auxiliary native caption bound exceeded'}
            }
            @{handle=$handle;name=$window.Current.Name;class=$window.Current.ClassName;
              owner=[TejBridgeNative]::GetWindow([IntPtr]$handle,4).ToInt64();
              enabled=[TejBridgeNative]::IsWindowEnabled([IntPtr]$handle);labels=$labels;
              child_control_count=$childControlCount;child_classes=$childClasses;child_control_types=$childControlTypes}
        })
        $process=Get-Process -Id $TejProcessId
        $owner=[uint32]0;$thread=[TejBridgeNative]::GetWindowThreadProcessId([IntPtr]$ExpectedWindow,[ref]$owner)
        if($owner -ne $TejProcessId){throw 'Diagnostic query owner changed'}
        $threadState=@($process.Threads|Where-Object {$_.Id -eq $thread}|ForEach-Object {
            @{state=[string]$_.ThreadState;reason=$(if($_.ThreadState -eq 'Wait'){[string]$_.WaitReason}else{$null})}})
        $payload=@{contract_version=4;provider='tej_smart_wizard';action='inspect_notices';task_id=$requestDoc.task_id;notices=$notices;
                   observed_at_utc=[DateTime]::UtcNow.ToString('o');
                   root_enabled=[TejBridgeNative]::IsWindowEnabled([IntPtr]$ExpectedWindow);
                   root_visible=[TejBridgeNative]::IsWindowVisible([IntPtr]$ExpectedWindow);
                   root_automation_enabled=$root.Current.IsEnabled;process_windows=$processWindows;
                   normal_message_completed=[TejBridgeNative]::WindowResponds($ExpectedWindow);
                   hung_window=[TejBridgeNative]::IsHungAppWindow([IntPtr]$ExpectedWindow);
                   process_name=$process.ProcessName;process_private_bytes=$process.PrivateMemorySize64;
                   process_working_set_bytes=$process.WorkingSet64;query_thread_state=$threadState;
                   data_query_repeated=$false;notice_acknowledged=$false;credentials_read=$false}
        [TejBridgeNative]::WriteArtifact($Output,($payload|ConvertTo-Json -Depth 5 -Compress))
        Write-Output 'Owned notices inspected; nothing acknowledged';exit
    }
    if($requestDoc.action -eq 'ack_preview_column_limit') {
        $h=[long]$requestDoc.error_window
        # Key=3/event formats can exceed 30 even with 28 selected features.
        # The exact owned E8033 is the rejection proof, not guessed key width.
        if($h -le 0 -or $h -notin [TejBridgeNative]::Dialogs($ExpectedWindow)){throw 'Exact rejected Preview and inspected HWND required'}
        $notice=[Windows.Automation.AutomationElement]::FromHandle([IntPtr]$h)
        if($notice.Current.ProcessId -ne $TejProcessId -or [TejBridgeNative]::GetWindow([IntPtr]$h,4).ToInt64() -ne $ExpectedWindow){throw 'Wrong Preview limit notice owner'}
        $nodes=$notice.FindAll([Windows.Automation.TreeScope]::Descendants,[Windows.Automation.Condition]::TrueCondition)
        $texts=@($nodes|Where-Object {$_.Current.ClassName -ceq 'Static' -and -not [string]::IsNullOrEmpty($_.Current.Name)})
        $buttons=@($nodes|Where-Object {$_.Current.ClassName -ceq 'Button'})
        if($texts.Count -ne 1 -or $texts[0].Current.Name -cne '(E8033) Too many columns,  the system only provides 30-column preview !!' -or
           $buttons.Count -ne 1 -or $buttons[0].Current.Name -cne 'OK' -or -not $buttons[0].Current.IsEnabled -or
           -not [TejBridgeNative]::IsChild([IntPtr]$h,[IntPtr]$buttons[0].Current.NativeWindowHandle)){throw 'Unreviewed Preview limit layout; nothing acknowledged'}
        [TejBridgeNative]::Activate($h)
        [void][TejBridgeNative]::Message($buttons[0].Current.NativeWindowHandle,0xF5,0,0)
        $deadline=[DateTime]::UtcNow.AddSeconds(5)
        while([TejBridgeNative]::IsWindow([IntPtr]$h) -and [DateTime]::UtcNow -lt $deadline){Start-Sleep -Milliseconds 100}
        if([TejBridgeNative]::IsWindow([IntPtr]$h)){throw 'Exact Preview limit acknowledgement did not close; no repeat'}
        $payload=@{contract_version=4;provider='tej_smart_wizard';action='ack_preview_column_limit';task_id=$requestDoc.task_id;
            type=$requestDoc.type;smart_id=$requestDoc.smart_id;table=$requestDoc.table;observed_at_utc=[DateTime]::UtcNow.ToString('o');
            error_code='vendor_preview_30_column_limit';source_query_rejected=$true;data_query_repeated=$false;credentials_read=$false}
        [TejBridgeNative]::WriteArtifact($Output,($payload|ConvertTo-Json -Depth 3 -Compress))
        Write-Output 'Exact Preview column-limit rejection acknowledged; no new query';exit
    }
    if($requestDoc.action -eq 'ack_source_memory_error') {
        # Exact reviewed runtime recovery. The canonical caller must first
        # prove its original metadata/pre-Preview action finished. Closing a
        # notice alone never proves non-submission or authorizes a new query.
        $h=[long]$requestDoc.error_window
        if($h -le 0 -or $h -notin [TejBridgeNative]::Dialogs($ExpectedWindow)){throw 'Exact inspected memory-error HWND required'}
        $notice=[Windows.Automation.AutomationElement]::FromHandle([IntPtr]$h)
        if($notice.Current.ProcessId -ne $TejProcessId -or
           [TejBridgeNative]::GetWindow([IntPtr]$h,4).ToInt64() -ne $ExpectedWindow){throw 'Wrong memory-error owner'}
        $nodes=$notice.FindAll([Windows.Automation.TreeScope]::Descendants,[Windows.Automation.Condition]::TrueCondition)
        $texts=@($nodes|Where-Object {$_.Current.ClassName -ceq 'Static' -and -not [string]::IsNullOrEmpty($_.Current.Name)})
        $buttons=@($nodes|Where-Object {$_.Current.ClassName -ceq 'Button'})
        $knownMessage=@{
            'vendor_mysql_allocation_failed'='MySql:malloc';
            'vendor_source_table_unresolved'='Cannot find table 0.';
            'vendor_source_dns_resolution_failed'="MySql:request error : The remote name could not be resolved: 'pro-119.tej.com.tw'";
            'vendor_source_metadata_http_503'='MySql:request error : The remote server returned an error: (503) Server Unavailable.'
        }[[string]$requestDoc.error_code]
        if([string]::IsNullOrEmpty($knownMessage) -or $texts.Count -ne 1 -or $texts[0].Current.Name -cne $knownMessage -or
           ($requestDoc.error_code -ceq 'vendor_source_metadata_http_503' -and $notice.Current.Name -cne 'TEJProConnector') -or
           $buttons.Count -ne 1 -or $buttons[0].Current.Name -cne 'OK' -or -not $buttons[0].Current.IsEnabled){throw 'Unreviewed memory-error layout; nothing acknowledged'}
        if(-not [TejBridgeNative]::IsChild([IntPtr]$h,[IntPtr]$buttons[0].Current.NativeWindowHandle)){throw 'Wrong memory-error acknowledgement owner'}
        [TejBridgeNative]::AcknowledgeReviewedRuntimeDialog($ExpectedWindow,$h,$buttons[0].Current.NativeWindowHandle,[string]$requestDoc.error_code)
        $deadline=[DateTime]::UtcNow.AddSeconds(5)
        while([TejBridgeNative]::IsWindow([IntPtr]$h) -and [DateTime]::UtcNow -lt $deadline){Start-Sleep -Milliseconds 100}
        if([TejBridgeNative]::IsWindow([IntPtr]$h)){throw 'Exact memory-error notice did not close; no repeat'}
        $payload=@{contract_version=4;provider='tej_smart_wizard';action='ack_source_memory_error';task_id=$requestDoc.task_id;
            type=$requestDoc.type;smart_id=$requestDoc.smart_id;table=$requestDoc.table;
            observed_at_utc=[DateTime]::UtcNow.ToString('o');data_query_repeated=$false;
            error_code=$requestDoc.error_code;source_axes_require_revalidation=$true;credentials_read=$false;
            acknowledgement_contract='exact_reviewed_runtime_single_ok_no_foreground_v2'}
        [TejBridgeNative]::WriteArtifact($Output,($payload|ConvertTo-Json -Depth 3 -Compress))
        Write-Output 'Exact reviewed source runtime error acknowledged; no new data query';exit
    }
    if($requestDoc.action -eq 'ack_excel_error') {
        # Explicit operator recovery ONLY. Never called by the download loop.
        # Acknowledge the known runtime failure, not an entitlement/security
        # prompt. No retry, Office policy modification or COM repair is made.
        if([long]$requestDoc.error_window -le 0 -or [long]$requestDoc.error_window -eq $ExpectedWindow){throw 'Operator recovery requires an exact independently inspected error HWND'}
        $windows=[Windows.Automation.AutomationElement]::RootElement.FindAll([Windows.Automation.TreeScope]::Children,
            [Windows.Automation.PropertyCondition]::new([Windows.Automation.AutomationElement]::ProcessIdProperty,$TejProcessId))
        $found=[Collections.Generic.List[object]]::new()
        foreach($window in $windows) {
            # The vendor's error form is owned by a hidden add-in form, not
            # the query HWND. Require an explicit inspected exact error HWND
            # in addition to the process, version and exact failure text.
            if($window.Current.NativeWindowHandle -ne [long]$requestDoc.error_window){continue}
            $children=$window.FindAll([Windows.Automation.TreeScope]::Descendants,[Windows.Automation.Condition]::TrueCondition)
            $texts=@($children|Where-Object {$_.Current.ClassName -ceq 'Static' -and
                $_.Current.Name.StartsWith("Export To Excel`r`nCannot create ActiveX component.`r`n",[StringComparison]::Ordinal)})
            $version=@($children|Where-Object {$_.Current.Name -ceq 'Version 4.1.1.7'})
            if($texts.Count -eq 1 -and $version.Count -eq 1){$found.Add($window)}
        }
        if($found.Count -ne 1){throw 'No unique owned known Excel runtime failure; nothing acknowledged'}
        $dialogs=@($found[0].FindAll([Windows.Automation.TreeScope]::Descendants,[Windows.Automation.Condition]::TrueCondition)|Where-Object {
            $_.Current.ClassName -ceq '#32770' -and $_.Current.Name -ceq 'TEJAddin' -and $_.Current.IsEnabled})
        if($dialogs.Count -ne 1){throw 'Wrong known failure acknowledgement layout'}
        $ok=@($dialogs[0].FindAll([Windows.Automation.TreeScope]::Descendants,[Windows.Automation.Condition]::TrueCondition)|Where-Object {
            $_.Current.ClassName -ceq 'Button' -and $_.Current.Name -ceq 'OK' -and $_.Current.IsEnabled})
        if($ok.Count -ne 1 -or -not [TejBridgeNative]::IsChild([IntPtr]$dialogs[0].Current.NativeWindowHandle,[IntPtr]$ok[0].Current.NativeWindowHandle)){throw 'Wrong failure acknowledgement owner'}
        # Standard BM_CLICK can fail on an inactive dialog. Activate only this
        # exact inspected vendor dialog, then verify it actually went away.
        [TejBridgeNative]::Activate($dialogs[0].Current.NativeWindowHandle)
        [void][TejBridgeNative]::Message($ok[0].Current.NativeWindowHandle,0xF5,0,0)
        $deadline=[DateTime]::UtcNow.AddSeconds(5)
        while([TejBridgeNative]::IsWindow([IntPtr]$dialogs[0].Current.NativeWindowHandle) -and [DateTime]::UtcNow -lt $deadline){Start-Sleep -Milliseconds 100}
        if([TejBridgeNative]::IsWindow([IntPtr]$dialogs[0].Current.NativeWindowHandle)){throw 'Known failure acknowledgement did not close the exact dialog'}
        $payload=@{contract_version=4;provider='tej_smart_wizard';action='ack_excel_error';task_id=$requestDoc.task_id;
            observed_at_utc=[DateTime]::UtcNow.ToString('o');data_query_repeated=$false;error_code='vendor_excel_com_initialization_failed';credentials_read=$false}
        [TejBridgeNative]::WriteArtifact($Output,($payload|ConvertTo-Json -Depth 3 -Compress))
        Write-Output 'Known Excel runtime failure acknowledged; no new data query';exit
    }
    function Find-QueryGroup([string]$name) {
        $handle=[TejBridgeNative]::ExactQueryGroup($ExpectedWindow,$name,$TejProcessId,$ExpectedTitle)
        $node=[Windows.Automation.AutomationElement]::FromHandle([IntPtr]$handle)
        if($node.Current.NativeWindowHandle -ne $handle -or $node.Current.Name -cne $name){throw ('Query group identity differs: '+$name)}
        Assert-Scope $handle;return $node
    }
    function Verify-EditableScope([switch]$BindingReadback) {
        if([TejBridgeNative]::Dialogs($ExpectedWindow).Count -ne 0){throw 'Vendor notice blocks source preparation; nothing acknowledged'}
        $companyGroup=Find-QueryGroup 'Company Setting';$dateGroup=Find-QueryGroup 'Date Setting'
        if(-not $root.Current.IsEnabled -or -not $companyGroup.Current.IsEnabled -or
           ($sourceKeyMode -ne 1 -and -not $dateGroup.Current.IsEnabled)){throw 'Source company/date groups disabled; no cached axes or input adopted'}
        if($BindingReadback) {
            foreach($pair in @(@('Type',$requestDoc.type),@('SmartID',$requestDoc.smart_id),@('Data',$requestDoc.table))) {
                $h=Control $source $pair[0] '*COMBOBOX*'
                if([TejBridgeNative]::SelectedComboText($ExpectedWindow,$h) -cne $pair[1]){throw 'Final source binding changed; no axes/query adoption'}
            }
            $selection=Lists $source
            if($selection.Count -ne 2 -or ((Items $selection[1].Current.NativeWindowHandle) -join "`t") -cne (@($requestDoc.fields) -join "`t")){throw 'Final selected schema changed'}
        }
        $proof=@{contract='editable_source_scope_v1';company_group_enabled=$true;date_group_enabled=[bool]$dateGroup.Current.IsEnabled;vendor_notices_absent=$true;binding_readback_verified=[bool]$BindingReadback}
        if($sourceKeyMode -eq 1){$proof.source_key_mode=1;$proof.date_axis_not_used=$true}
        return $proof
    }
    function Verify-SourceSelectors {
        if([TejBridgeNative]::Dialogs($ExpectedWindow).Count -ne 0 -or -not $root.Current.IsEnabled){throw 'Vendor notice/disabled root blocks source selection'}
        foreach($name in @('Type','SmartID','Data')) {
            $h=Control $source $name '*COMBOBOX*'
            if(-not [TejBridgeNative]::IsWindowEnabled([IntPtr]$h)){throw 'Source selector disabled; no binding change'}
        }
    }
    # Native tab enumeration never expands a previous result's virtual cells.
    $tabs=[TejBridgeNative]::Children($ExpectedWindow,'WindowsForms10.SysTabControl32.')
    if($tabs.Count -ne 1){throw 'Unexpected query tab layout'};Assert-Scope $tabs[0]
    [TejBridgeNative]::SelectTab($ExpectedWindow,$tabs[0],0)
    $source=Find-QueryGroup 'Data Source'
    function Native-Controls($group,[string]$prefix) {
        # Only enumerate real widgets, not virtual company/date list items or
        # the previous Preview's cells. Names/layout/state still come from UIA.
        $parent=$group.Current.NativeWindowHandle;Assert-Scope $parent
        foreach($handle in [TejBridgeNative]::Children($parent,$prefix)) {
            Assert-Scope $handle
            if(-not [TejBridgeNative]::IsWindowVisible([IntPtr]$handle)){continue}
            $node=[Windows.Automation.AutomationElement]::FromHandle([IntPtr]$handle)
            if($node.Current.NativeWindowHandle -ne $handle){throw 'Native widget identity differs'}
            $node
        }
    }
    function Control($group,[string]$name,[string]$class) {
        if($class -ceq '*BUTTON*') {
            $h=[TejBridgeNative]::ExactButton($ExpectedWindow,$group.Current.NativeWindowHandle,$name,[int]::MinValue)
            Assert-Scope $h;return $h
        }
        if($class -ceq '*COMBOBOX*') {
            # Fresh native enumeration + exact UIA Name. A CacheRequest candidate
            # improved isolated lookup but did NOT pass complete-workflow speed
            # acceptance; retain its immutable benchmark, not a production flag.
            # MSAA accName is not interchangeable with this provider's UIA Name.
            $parent=$group.Current.NativeWindowHandle;Assert-Scope $parent
            $matches=@(Native-Controls $group 'WindowsForms10.COMBOBOX.'|Where-Object {
                ([string]$_.Current.Name).Trim() -ceq $name
            })
            if($matches.Count -ne 1){throw ('Ambiguous control: '+$name)}
            $found=[long]$matches[0].Current.NativeWindowHandle
            Assert-Scope $found
            if(-not [TejBridgeNative]::IsChild([IntPtr]$parent,[IntPtr]$found) -or
               -not [TejBridgeNative]::IsWindowVisible([IntPtr]$found)){throw 'Native widget scope changed'}
            return $found
        }
        throw 'Unreviewed native control class'
    }
    function Message([long]$h,[uint32]$m,[long]$w=0,[long]$l=0) {Assert-Scope $h;return [TejBridgeNative]::Message($h,$m,$w,$l)}
    function Items([long]$h,[bool]$combo=$false) {Assert-Scope $h;return ,[TejBridgeNative]::Items($h,$combo)}
    function Select-Combo([long]$h,[string]$name,[bool]$notifyEvenIfSelected=$false,[uint32]$notificationTimeoutMs=150000) {
        if([TejBridgeNative]::Dialogs($ExpectedWindow).Count -ne 0 -or
           -not ([Windows.Automation.AutomationElement]::FromHandle([IntPtr]$h)).Current.IsEnabled){throw 'Notice/disabled source selector; no binding change'}
        $deadline=[DateTime]::UtcNow.AddSeconds(150);$i=-1
        do {
            try{$i=[TejBridgeNative]::ExactComboIndex($ExpectedWindow,$h,$name)}catch{if([DateTime]::UtcNow -ge $deadline){throw}}
            if($i -ge 0){break};Start-Sleep -Milliseconds 250
        }while([DateTime]::UtcNow -lt $deadline)
        if($i -lt 0){throw ('SOURCE_BINDING_BEFORE_QUERY: catalog binding unavailable; selection not sent; expected='+$name+'; count='+(Message $h 0x146))}
        if((Message $h 0x147) -eq $i -and -not $notifyEvenIfSelected){return}
        if([TejBridgeNative]::Dialogs($ExpectedWindow).Count -ne 0 -or
           -not [TejBridgeNative]::IsWindowEnabled([IntPtr]$ExpectedWindow) -or
           -not [TejBridgeNative]::IsWindowEnabled([IntPtr]$h)){throw 'LOCAL_SELECTION_BEFORE_QUERY: combo changed before one binding event'}
        [void](Message $h 0x14E $i);$p=[TejBridgeNative]::GetParent([IntPtr]$h).ToInt64()
        $notify=(([TejBridgeNative]::GetDlgCtrlID([IntPtr]$h) -band 65535) -bor 65536)
        [TejBridgeNative]::NotifyBinding($p,$h,$notify,$notificationTimeoutMs)
        # The option-universe probe can spend longer in the one synchronous
        # callback than the original pre-selection deadline. Bound its
        # post-callback readback separately; a timeout still never re-sends.
        if($notificationTimeoutMs -eq 600000){$deadline=[DateTime]::UtcNow.AddSeconds(30)}
        do {
            try{if((Message $h 0x147) -eq $i -and [TejBridgeNative]::SelectedComboText($ExpectedWindow,$h) -ceq $name){return}}catch{if([DateTime]::UtcNow -ge $deadline){throw}}
            Start-Sleep -Milliseconds 25
        }while([DateTime]::UtcNow -lt $deadline)
        throw 'SOURCE_BINDING_BEFORE_QUERY: catalog selection unresolved; notification never repeated'
    }
    function Prepare-SourceBinding {
        # An unchanged parent can retain an empty OR stale nonempty dependent
        # menu after a vendor metadata refresh. Only a native exact-name miss
        # permits re-notifying that same selected parent once, not the Preview.
        # A notification timeout exits immediately; never repeat that event.
        $pairs=@(@('Type',$requestDoc.type),@('SmartID',$requestDoc.smart_id),@('Data',$requestDoc.table))
        for($index=0;$index -lt $pairs.Count;$index++) {
            Verify-SourceSelectors
            $h=Control $source $pairs[$index][0] '*COMBOBOX*'
            if($index -gt 0 -and [TejBridgeNative]::ExactComboIndex($ExpectedWindow,$h,$pairs[$index][1]) -lt 0) {
                $parentPair=$pairs[$index-1];$parent=Control $source $parentPair[0] '*COMBOBOX*'
                if([TejBridgeNative]::SelectedComboText($ExpectedWindow,$parent) -ceq $parentPair[1]) {
                    Select-Combo $parent $parentPair[1] $true
                }
            }
            Select-Combo $h $pairs[$index][1]
        }
    }
    function Click-Button($group,[string]$name) {
        $h=Control $group $name '*BUTTON*'
        if([TejBridgeNative]::Dialogs($ExpectedWindow).Count -ne 0 -or -not [TejBridgeNative]::IsWindowEnabled([IntPtr]$h)){throw 'Notice/disabled button; no action sent'}
        [void](Message $h 0xF5)
    }
    function Click-ResolvedButton($group,[long]$h,[string]$name) {
        # Per-batch resolution only; never cache mutable source selections.
        # Every click still reads the exact owned control's identity/state,
        # and every destination list still acknowledges this one action.
        $parent=$group.Current.NativeWindowHandle
        [TejBridgeNative]::VerifyResolvedButton($ExpectedWindow,$parent,$h,$TejProcessId,$ExpectedTitle,$name)
        [void](Message $h 0xF5)
    }
    function Select-FieldList([string]$name,[long]$target,[int]$expectedCount) {
        $h=Control $source $name '*BUTTON*'
        if([TejBridgeNative]::Dialogs($ExpectedWindow).Count -ne 0 -or -not [TejBridgeNative]::IsWindowEnabled([IntPtr]$h)){throw 'Notice/disabled schema selector; no action sent'}
        # Large schema selection can take longer than SendMessage's normal
        # read timeout. Submit ONCE, then only read count until it completes.
        if(-not [TejBridgeNative]::PostMessageW([IntPtr]$h,0xF5,[IntPtr]::Zero,[IntPtr]::Zero)){throw 'Field selection action not queued'}
        $deadline=[DateTime]::UtcNow.AddSeconds(150)
        do {
            try{$actual=Message $target 0x18B}catch{if([DateTime]::UtcNow -ge $deadline){throw};continue}
            if($actual -eq $expectedCount){return}
            Start-Sleep -Milliseconds 25
        }while([DateTime]::UtcNow -lt $deadline)
        throw 'Field selection readback deadline exceeded; action never repeated'
    }
    function Set-Checkbox($group,[string]$name,[bool]$checked) {
        $h=[TejBridgeNative]::ExactButton($ExpectedWindow,$group.Current.NativeWindowHandle,$name,[int]::MinValue,44)
        Assert-Scope $h;$roleState=[TejBridgeNative]::AccessibleState($h)
        if($roleState[0] -ne 44){throw ('Missing/ambiguous checkbox: '+$name)}
        $state=$roleState[1]
        if(($state -band 33) -ne 0){throw 'Checkbox is disabled or indeterminate'}
        if((($state -band 16) -ne 0) -ne $checked){[void](Message $h 0xF5)}
        $state=([TejBridgeNative]::AccessibleState($h))[1]
        if((($state -band 16) -ne 0) -ne $checked){throw ('Checkbox readback differs: '+$name)}
        return $h
    }
    function Company-SelectButton {
        # Company Setting has TWO "Select" buttons: text-search selection and
        # the list-to-selected-list action. Use the one below the actual list.
        $bottom=$companyLists[2].Current.BoundingRectangle.Bottom
        $h=[TejBridgeNative]::ExactButton($ExpectedWindow,$company.Current.NativeWindowHandle,'Select',[int]$bottom)
        Assert-Scope $h;return $h
    }
    function Select-Company([long]$resolvedButton) {
        $node=[Windows.Automation.AutomationElement]::FromHandle([IntPtr]$resolvedButton)
        if($node.Current.BoundingRectangle.Top -lt $companyLists[2].Current.BoundingRectangle.Bottom){
            throw 'LOCAL_SELECTION_BEFORE_QUERY: company list button geometry changed'
        }
        Click-ResolvedButton $company $resolvedButton 'Select'
    }
    function Lists($group) {
        return @(Native-Controls $group 'WindowsForms10.LISTBOX.'|Sort-Object {$_.Current.BoundingRectangle.Y},{$_.Current.BoundingRectangle.X})
    }
    function Read-SourceKeyMode {
        $labels=@(Native-Controls $source 'WindowsForms10.STATIC.'|Where-Object {$_.Current.Name -cmatch '^Key=([123])\s*$'})
        if($labels.Count -ne 1){throw 'Unique source Key=1/2/3 format label required'}
        [void]($labels[0].Current.Name -cmatch '^Key=([123])\s*$')
        return [int]$Matches[1]
    }
    if($requestDoc.action -eq 'inspect_source_binding') {
        # Read-only diagnosis also works when a selector has no selection or
        # an empty menu. Such a state is not a verified source binding.
        $selectors=@(foreach($pair in @(@('Type',$requestDoc.type),@('SmartID',$requestDoc.smart_id),@('Data',$requestDoc.table))) {
            $h=Control $source $pair[0] '*COMBOBOX*'
            $items=Items $h $true;$selected=[TejBridgeNative]::SignedControlResult((Message $h 0x147))
            @{name=$pair[0];enabled=[TejBridgeNative]::IsWindowEnabled([IntPtr]$h);
              item_count=$items.Count;native_selected_index=$selected;
              selected_text=$(if($selected -ge 0 -and $selected -lt $items.Count){$items[$selected]}else{$null});
              requested_label=$pair[1];requested_exact_matches=@($items|Where-Object {$_ -ceq $pair[1]}).Count;
              items=$items}
        })
        $payload=@{contract_version=4;provider='tej_smart_wizard';action='inspect_source_binding';task_id=$requestDoc.task_id;
            observed_at_utc=[DateTime]::UtcNow.ToString('o');selectors=$selectors;
            root_enabled=[TejBridgeNative]::IsWindowEnabled([IntPtr]$ExpectedWindow);
            vendor_notices_absent=([TejBridgeNative]::Dialogs($ExpectedWindow).Count -eq 0);
            market_data_query_submitted=$false;source_binding_changed=$false;credentials_read=$false}
        [TejBridgeNative]::WriteArtifact($Output,($payload|ConvertTo-Json -Depth 5 -Compress))
        Write-Output 'Source selector metadata inspected; no binding event or query';exit
    }
    if($requestDoc.action -eq 'repair_source_binding'){Prepare-SourceBinding}
    if($requestDoc.action -in @('repair_source_binding','confirm_metadata_error_cleared','inspect_date_input','inspect_query_runtime','probe_date_focus','probe_date_input')) {
        # Settlement/inspection is read-only. The explicit binding repair
        # above changes metadata selectors only, never Preview/query axes.
        # Focus/same-value input probes below also do not submit source queries.
        Verify-SourceSelectors
        $actualBinding=@{};$bindingSame=$true
        foreach($pair in @(@('Type',$requestDoc.type),@('SmartID',$requestDoc.smart_id),@('Data',$requestDoc.table))) {
            $h=Control $source $pair[0] '*COMBOBOX*'
            $actualBinding[$pair[0]]=[TejBridgeNative]::SelectedComboText($ExpectedWindow,$h)
            if($null -eq $actualBinding[$pair[0]]){throw 'Source selector readback unavailable; no settlement'}
            if($actualBinding[$pair[0]] -cne $pair[1]){$bindingSame=$false}
        }
        # A second read-only pass must be stable before another table uses
        # the shared interface. No selection notification is repeated.
        Start-Sleep -Milliseconds 300
        Verify-SourceSelectors
        foreach($name in @('Type','SmartID','Data')) {
            $h=Control $source $name '*COMBOBOX*'
            if([TejBridgeNative]::SelectedComboText($ExpectedWindow,$h) -cne $actualBinding[$name]){throw 'Source binding still changing; no metadata isolation'}
        }
        $payload=@{contract_version=4;provider='tej_smart_wizard';action=$requestDoc.action;task_id=$requestDoc.task_id;
            desktop_input_contract=[TejBridgeNative]::InputContract;
            type=$requestDoc.type;smart_id=$requestDoc.smart_id;table=$requestDoc.table;
            observed_at_utc=[DateTime]::UtcNow.ToString('o');vendor_notices_absent=$true;
            actual_binding=$actualBinding;binding_matches_failed_plan=$bindingSame;source_axes_adopted=$false;source_binding_stable=$true;
            current_field_lists=@(
                $fieldAxes=Lists $source
                for($axis=0;$axis -lt $fieldAxes.Count;$axis++) {
                    $handle=$fieldAxes[$axis].Current.NativeWindowHandle
                    @{items=$(if($requestDoc.action -ne 'inspect_query_runtime' -or $axis -eq 1){Items $handle}else{$null});
                      item_count=(Message $handle 0x18B);style=[TejBridgeNative]::GetWindowLong([IntPtr]$handle,-16)}
                }
            );
            source_selectors_enabled=$true;company_group_enabled=(Find-QueryGroup 'Company Setting').Current.IsEnabled;
            date_group_enabled=(Find-QueryGroup 'Date Setting').Current.IsEnabled;market_data_query_submitted=$false;credentials_read=$false}
        if($requestDoc.action -in @('inspect_date_input','inspect_query_runtime','probe_date_focus','probe_date_input')) {
            $payload.date_input_controls=@(Native-Controls (Find-QueryGroup 'Date Setting') 'WindowsForms10.EDIT.'|ForEach-Object {
                $value=$null;$supportsValue=$_.TryGetCurrentPattern([Windows.Automation.ValuePattern]::Pattern,[ref]$value)
                @{handle=$_.Current.NativeWindowHandle;native_text=[TejBridgeNative]::Text($_.Current.NativeWindowHandle);
                  enabled=$_.Current.IsEnabled;keyboard_focusable=$_.Current.IsKeyboardFocusable;offscreen=$_.Current.IsOffscreen;
                  supports_value_pattern=$supportsValue;value_readonly=$(if($supportsValue){$value.Current.IsReadOnly}else{$null});
                  native_style=[TejBridgeNative]::GetWindowLong([IntPtr]$_.Current.NativeWindowHandle,-16);
                  supported_patterns=@($_.GetSupportedPatterns()|ForEach-Object {$_.ProgrammaticName})}
            })
        }
        if($requestDoc.action -eq 'inspect_query_runtime') {
            # Capability/readback only: no default action is performed, no
            # source event/input/query is sent and no queue state is changed.
            $h=Control $root 'Preview' '*BUTTON*'
            $node=[Windows.Automation.AutomationElement]::FromHandle([IntPtr]$h)
            $invoke=$null;$supportsInvoke=$node.TryGetCurrentPattern([Windows.Automation.InvokePattern]::Pattern,[ref]$invoke)
            $payload.preview_button=@{handle=$h;enabled=$node.Current.IsEnabled;visible=[TejBridgeNative]::IsWindowVisible([IntPtr]$h);
                accessible_role_state=@([TejBridgeNative]::AccessibleState($h));default_action=[TejBridgeNative]::AccessibleDefaultAction($h);
                supports_invoke_pattern=$supportsInvoke;supported_patterns=@($node.GetSupportedPatterns()|ForEach-Object {$_.ProgrammaticName})}
            $payload.inspection_axes_contract='exact_selected_axes_catalog_counts_only_v1'
            $payload.current_query_axes=@(foreach($g in @((Find-QueryGroup 'Company Setting'),(Find-QueryGroup 'Date Setting'))){
                $axes=Lists $g
                for($axis=0;$axis -lt $axes.Count;$axis++){
                    $list=$axes[$axis]
                    @{handle=$list.Current.NativeWindowHandle;
                    items=$(if($axis -eq $axes.Count-1){Items $list.Current.NativeWindowHandle}else{$null});
                    item_count=(Message $list.Current.NativeWindowHandle 0x18B);
                    native_style=[TejBridgeNative]::GetWindowLong([IntPtr]$list.Current.NativeWindowHandle,-16);
                    native_current_index=(Message $list.Current.NativeWindowHandle 0x188);
                    native_selected_count=(Message $list.Current.NativeWindowHandle 0x190)}}
            })
            $payload.source_binding_unchanged=$true;$payload.date_text_input_sent=$false;
            $payload.query_button_invoked=$false;$payload.source_rows_adopted=$false
            $ownedProcess=Get-Process -Id $TejProcessId -ErrorAction Stop
            $payload.owned_desktop_process_start_utc=$ownedProcess.StartTime.ToUniversalTime().ToString('o')
            $payload.source_key_labels=@(Native-Controls $source 'WindowsForms10.STATIC.'|ForEach-Object {
                @{name=$_.Current.Name;handle=$_.Current.NativeWindowHandle}
            })
            $payload.source_key_mode=Read-SourceKeyMode
            # Read dimensions only. Third-key event tables can return many
            # records per company/day; the selected grid is not a row bound.
            # This diagnostic never traverses values or submits a Preview.
            $payload.current_preview_grids=@(foreach($handle in [TejBridgeNative]::Children($ExpectedWindow,'WindowsForms10.Window.')) {
                $candidate=[Windows.Automation.AutomationElement]::FromHandle([IntPtr]$handle)
                if($candidate.Current.Name -ceq 'DataGridView') {
                    Assert-Scope $handle
                    @{handle=$handle;native_shape=[TejBridgeNative]::PreviewShape($handle);
                      source_headers=@([TejBridgeNative]::PreviewHeader($handle,30))}
                }
            })
        }
        if($requestDoc.action -eq 'probe_date_focus') {
            if(-not $bindingSame){throw 'Focus probe requires exact current source; no focus change'}
            $dateGroup=Find-QueryGroup 'Date Setting'
            $outer=@($payload.date_input_controls|Where-Object {$_.native_text -cmatch '^\d{4}/\d{2}/\d{2}$'}|Sort-Object {([Windows.Automation.AutomationElement]::FromHandle([IntPtr]$_.handle)).Current.BoundingRectangle.X})
            if($outer.Count -ne 2){throw 'Focus probe requires two stable date boxes'}
            $payload.date_focus_results=@(foreach($edit in $outer) {
                $focus=[TejBridgeNative]::FocusDate($ExpectedWindow,$edit.handle,$dateGroup.Current.NativeWindowHandle)
                @{target_handle=$edit.handle;focus_handle=$focus;target_text_after=[TejBridgeNative]::Text($edit.handle);
                  focus_text=[TejBridgeNative]::Text($focus);verified_exact_box=$true}
            })
            $payload.date_text_input_sent=$false
        }
        if($requestDoc.action -eq 'probe_date_input') {
            # Operator-only input acceptance, never called by the scheduler.
            # Re-enter only the SAME two dates, with no Search/Preview or
            # source changes. Do not accept the production no-op fast path as
            # evidence that a real keyboard write has worked.
            if(-not $bindingSame){throw 'Input probe requires exact current source; no date change'}
            $dateForegroundBefore=[TejBridgeNative]::GetForegroundWindow().ToInt64()
            $dateGroup=Find-QueryGroup 'Date Setting';$companyGroup=Find-QueryGroup 'Company Setting'
            $outer=@($payload.date_input_controls|Where-Object {$_.native_text -cmatch '^\d{4}/\d{2}/\d{2}$'}|Sort-Object {([Windows.Automation.AutomationElement]::FromHandle([IntPtr]$_.handle)).Current.BoundingRectangle.X})
            if($outer.Count -ne 2 -or $outer[0].native_text.Replace('/','-') -cne $requestDoc.start -or
               $outer[1].native_text.Replace('/','-') -cne $requestDoc.end -or
               ($payload.current_field_lists[-1].items -join "`t") -cne (@($requestDoc.fields) -join "`t")){
                throw 'Input probe requires original dates/schema; no date change'
            }
            $axes=@(foreach($g in @($companyGroup,$dateGroup)){foreach($list in (Lists $g)){
                @{handle=$list.Current.NativeWindowHandle;items=(Items $list.Current.NativeWindowHandle)}
            }})
            $payload.date_input_results=@(foreach($edit in $outer) {
                $trace=[TejBridgeNative]::WriteDateText($ExpectedWindow,$edit.handle,$dateGroup.Current.NativeWindowHandle,$edit.native_text.Replace('/',''))
                $actual=[TejBridgeNative]::Text($edit.handle)
                if($actual -cne $edit.native_text){throw 'Input probe did not preserve exact original date format; no query'}
                @{same_value_write=$true;target_text_before=$edit.native_text;target_text_after=$actual;verified_exact_box=$true;
                  input_trace=@($trace);intermediate_edit_observed=($trace[0] -cne $trace[1])}
            })
            foreach($axis in $axes){
                $actualItems=Items $axis.handle
                if(($actualItems -join "`t") -cne ($axis.items -join "`t")){throw 'Input probe changed cached axes; no query'}
            }
            foreach($name in @('Type','SmartID','Data')) {
                $h=Control $source $name '*COMBOBOX*'
                if([TejBridgeNative]::SelectedComboText($ExpectedWindow,$h) -cne $actualBinding[$name]){throw 'Input probe source changed; no query'}
            }
            $finalLists=Lists $source;$finalFields=Items $finalLists[-1].Current.NativeWindowHandle
            if(($finalFields -join "`t") -cne (@($requestDoc.fields) -join "`t")){throw 'Input probe schema changed; no query'}
            if(@($payload.date_input_results|Where-Object {-not $_.intermediate_edit_observed}).Count -ne 0){throw 'Input probe did not observe a real date edit; no query'}
            $payload.date_text_input_sent=$true;$payload.query_axes_unchanged=$true;$payload.source_binding_unchanged=$true;
            $payload.field_selection_unchanged=$true;$payload.early_noop_path_used=$false
            $payload.global_keyboard_input_sent=$false;$payload.date_foreground_required=$false
            $payload.date_input_foreground_unchanged=([TejBridgeNative]::GetForegroundWindow().ToInt64() -eq $dateForegroundBefore)
            $payload.date_input_started_in_background=($dateForegroundBefore -ne $ExpectedWindow)
        }
        [TejBridgeNative]::WriteArtifact($Output,($payload|ConvertTo-Json -Depth 6 -Compress))
        Write-Output 'Failed metadata context settled; no new query or scope adoption';exit
    }
    function Sector-Control($group) {
        # Bond layouts mislabel a numeric Unit/Thousand/Million dropdown as
        # "Sector" too. Identify the actual universe filter by its ALL menu.
        $visible=@(Native-Controls $group 'WindowsForms10.COMBOBOX.')
        if($visible.Count -eq 0){return [long]0} # Bond series hide the inapplicable sector filter.
        $matches=@($visible|Where-Object {
            ([string]$_.Current.Name).Trim() -ceq 'Sector' -and 'ALL' -cin (Items $_.Current.NativeWindowHandle $true)
        })
        if($matches.Count -ne 1){throw 'No unique ALL-sector universe filter'}
        return [long]$matches[0].Current.NativeWindowHandle
    }
    function NumericScale-Control {
        # Unit scale has five exact labels. A large Data/Sector catalog cannot
        # be this control: inspect count BEFORE reading a complete menu. Still
        # verify every plausible candidate and reject duplicates, no handle cache.
        $matches=@(foreach($handle in [TejBridgeNative]::Children($ExpectedWindow,'WindowsForms10.COMBOBOX.')) {
            Assert-Scope $handle
            if(-not [TejBridgeNative]::IsWindowVisible([IntPtr]$handle)){continue}
            if((Message $handle 0x146) -eq 5 -and
               ((Items $handle $true) -join "`t") -ceq "-`tUnit`tThousand`tMillion`tBillion"){$handle}
        })
        if($matches.Count -gt 1){throw 'Ambiguous vendor numeric-scale selector'}
        if($matches.Count -eq 0){return [long]0}
        return [long]$matches[0]
    }
    function Read-NumericScale {
        $h=NumericScale-Control
        if($h -eq 0){return 'no_visible_scale_selector_unverified'}
        $labels=Items $h $true
        $i=Message $h 0x147
        if($i -lt 0 -or $i -ge $labels.Count){throw 'Vendor numeric scale selection unavailable'}
        if($labels[$i] -ceq '-'){return 'vendor_default_dash_not_all_units_verified'}
        return 'vendor_scale_'+$labels[$i]+'_units_require_source_review'
    }
    function Set-NumericScaleDefault {
        $h=NumericScale-Control
        if($h -ne 0){Select-Combo $h '-'}
        $selection=Read-NumericScale
        if($h -ne 0 -and $selection -cne 'vendor_default_dash_not_all_units_verified'){throw 'Vendor default numeric scale did not apply'}
        return $selection
    }
    function Test-NativeFeatureHeaders([string[]]$actual,[string[]]$expected) {
        if($actual.Count -ne $expected.Count){return $false}
        if(($actual -join "`t") -ceq ($expected -join "`t")){return $true}
        $mapped=[Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
        $native=[Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
        for($i=0;$i -lt $expected.Count;$i++) {
            $caption=$expected[$i].Replace(',',' ')
            if(-not $mapped.Add($caption) -or -not $native.Add($actual[$i]) -or
               ($actual[$i] -cne $expected[$i] -and $actual[$i] -cne $caption)){return $false}
        }
        return $true
    }
    function Matching-Preview {
        # The vendor has two controls named DataGridView: data and notes.
        # Identify the data grid by its actual source schema, not screen order.
        $expected=@($requestDoc.fields)
        $keysCount=$(if($requestDoc.source_key_mode -eq 1 -and $requestDoc.key_layout_contract -ceq 'native_company_observed_snapshot_key1_v1'){1}elseif($requestDoc.source_key_mode -eq 3 -and $requestDoc.key_layout_contract -ceq 'native_company_period_record_key3_v1'){3}else{2})
        $found=[Collections.Generic.List[object]]::new()
        $diagnostic=[Collections.Generic.List[object]]::new()
        # UIA IsOffscreen can be false for the vendor's natively hidden
        # controls (reproduced on the stale sector menu). A previous table's
        # same-schema grid must not be adopted while Main Page is still active.
        if((Message $tabs[0] 0x130B) -ne 3){return @()}
        # Enumerate real HWND containers, not every virtual data cell. A
        # TrueCondition UIA traversal here materialized the entire result grid
        # on each poll, duplicating the full cell read and inflating CPU/RAM.
        foreach($handle in [TejBridgeNative]::Children($ExpectedWindow,'WindowsForms10.Window.')) {
            if(-not [TejBridgeNative]::IsWindowVisible([IntPtr]$handle)){continue}
            $candidate=[Windows.Automation.AutomationElement]::FromHandle([IntPtr]$handle)
            if($candidate.Current.Name -cne 'DataGridView'){continue}
            Assert-Scope $candidate.Current.NativeWindowHandle
            $header=[TejBridgeNative]::PreviewHeader($candidate.Current.NativeWindowHandle,$expected.Count+$keysCount)
            if($header.Count -eq $expected.Count+$keysCount+1 -and $header[0] -cin @('','Top Left Header Cell')){$header=$header[1..($header.Count-1)]}
            $diagnostic.Add(@{handle=$candidate.Current.NativeWindowHandle;offscreen=$candidate.Current.IsOffscreen;
                header=@($header);expected=@($expected);expected_count=$expected.Count;
                native_shape=[TejBridgeNative]::PreviewShape($candidate.Current.NativeWindowHandle)})
            if($candidate.Current.IsOffscreen){continue}
            if($header.Count -ne ($expected.Count+$keysCount) -or [string]::IsNullOrEmpty($header[0]) -or [string]::IsNullOrEmpty($header[1])){continue}
            if(-not (Test-NativeFeatureHeaders $header[$keysCount..($header.Count-1)] $expected)){continue}
            $found.Add($candidate)
        }
        if($found.Count -ne 1) {
            [TejBridgeNative]::WriteArtifact(($Output+'.preview-scope.json'),($diagnostic.ToArray()|ConvertTo-Json -Depth 4 -Compress))
        }
        return $found.ToArray()
    }
    function Show-ExistingPreview {
        $tabs=[TejBridgeNative]::Children($ExpectedWindow,'WindowsForms10.SysTabControl32.')
        if($tabs.Count -ne 1){throw 'Unexpected existing Preview tab layout'}
        $h=$tabs[0];Assert-Scope $h
        # Verified v4.1.1.7 tabs: Main Page, Transformation, Style Format,
        # Preview. The initial source readback navigated to Main Page, hiding
        # the preserved result controls; recovery returns to Preview (3).
        # Standard TCM_SETCURFOCUS sends the normal selection notification.
        # Unlike the Preview BUTTON this changes only the visible tab; it
        # does not send a data query or alter the verified query selections.
        [TejBridgeNative]::SelectTab($ExpectedWindow,$h,3)
        Start-Sleep -Milliseconds 250
    }
    function Capture-Preview($grid) {
        Assert-Scope $grid.Current.NativeWindowHandle
        $keysCount=$(if($requestDoc.source_key_mode -eq 1 -and $requestDoc.key_layout_contract -ceq 'native_company_observed_snapshot_key1_v1'){1}elseif($requestDoc.source_key_mode -eq 3 -and $requestDoc.key_layout_contract -ceq 'native_company_period_record_key3_v1'){3}else{2})
        $columns=$requestDoc.fields.Count+$keysCount
        $shape=[TejBridgeNative]::PreviewShape($grid.Current.NativeWindowHandle)
        if($shape[0] -gt ($requestDoc.max_rows+4) -or (($shape[0]-4)*$columns) -gt $requestDoc.max_cells) {
            $stopAfter=[Math]::Min($requestDoc.max_rows+3,[Math]::Floor($requestDoc.max_cells/$columns)+2)
            $nativeRows=[TejBridgeNative]::PreviewRowLowerBound($grid.Current.NativeWindowHandle,$stopAfter)
            # At most one header and one new-row affordance are not data.
            # An over-bound response is known, but NOT ingested or complete.
            if($nativeRows -gt ($requestDoc.max_rows+2) -or (($nativeRows-1)*$columns) -gt $requestDoc.max_cells) {
                if(-not $freshPreviewTransitionVerified){throw 'Capacity response has no proved fresh query transition'}
                $signature=[TejBridgeNative]::PreviewSignature($grid.Current.NativeWindowHandle)
                return @{contract_version=4;provider='tej_smart_wizard';action='download';
                    observed_at_utc=[DateTime]::UtcNow.ToString('o');task_id=$requestDoc.task_id;
                    query_attempt_id=$requestDoc.query_attempt_id;preview_submission_contract=[TejBridgeNative]::SubmissionContract;
                    fresh_preview_transition_verified=$true;preview_signature=$signature;
                    source_outcome='verified_preview_capacity_exceeded';capacity_contract='native_row_capacity_replanning_v1';
                    type=$requestDoc.type;smart_id=$requestDoc.smart_id;table=$requestDoc.table;fields=@($requestDoc.fields);
                    company_labels=@($requestDoc.company_labels);date_labels=@($requestDoc.date_labels);
                    source_key_mode=$requestDoc.source_key_mode;key_layout_contract=$requestDoc.key_layout_contract;
                    native_rows_lower_bound=$nativeRows;native_rows_upper_bound=$shape[0];native_columns=$columns;
                    requested_capacity=@{max_rows=$requestDoc.max_rows;max_cells=$requestDoc.max_cells};
                    source_scope_proof=$sourceScopeProof;universe_scope='exact_type_smart_id_all_sectors';
                    calendar_date_mode=$false;checkbox_verification_method='msaa_role44_state_flags';
                    date_axis='requested_smart_wizard_grid_not_native_observation_dates';
                    market_data_query_repeated=$false;source_rows_adopted=$false;credentials_read=$false;query_comments_read=$false}
            }
        }
        $sample=$null;$readbackTiming=$null;$fallbackCells=0
        $rows=[TejBridgeNative]::CaptureFullPreview($grid.Current.NativeWindowHandle,$requestDoc.max_rows,$columns,[ref]$fallbackCells,
            [ref]$sample,[ref]$readbackTiming,
            $progressPath,[string]$requestDoc.task_id,[IO.Path]::GetFileNameWithoutExtension($Output))
        if($rows.Count -lt 2 -or $rows.Count*$columns -gt $requestDoc.max_cells){throw 'Source grid cell bound exceeded'}
        if(-not $selectedFieldOrderVerified -or
           -not (Test-NativeFeatureHeaders $rows[0][$keysCount..($columns-1)] @($requestDoc.fields))){throw 'Native header/source field order correspondence not verified'}
        return @{contract_version=4;provider='tej_smart_wizard';action='download';observed_at_utc=[DateTime]::UtcNow.ToString('o');
            query_attempt_id=$requestDoc.query_attempt_id;preview_submission_contract=$(if($requestDoc.action -eq 'download' -or $requestDoc.query_attempt_id){[TejBridgeNative]::SubmissionContract}else{$null});
            fresh_preview_transition_verified=[bool]$freshPreviewTransitionVerified;
            task_id=$requestDoc.task_id;type=$requestDoc.type;smart_id=$requestDoc.smart_id;table=$requestDoc.table;fields=@($requestDoc.fields);
            source_key_headers=@($rows[0][0..($keysCount-1)]);source_key_mode=$requestDoc.source_key_mode;
            key_layout_contract=$requestDoc.key_layout_contract;cells=$rows;preview=$sample;
            preview_header_mapping_contract='injective_literal_comma_to_space_preview_headers_v1';
            selected_field_order_readback_verified=$true;
            universe_scope='exact_type_smart_id_all_sectors';calendar_date_mode=$(if($keysCount -eq 1){$null}else{$false});
            checkbox_verification_method='msaa_role44_state_flags';
            capture_method='native_msaa_preview_full';source_value_representation='vendor_display_strings_not_underlying_excel_values';
            msaa_value_read_path='row_child_id_with_bounded_object_path_parity';msaa_object_fallback_cells=$fallbackCells;
            native_readback_contract=[TejBridgeNative]::ReadbackContract;
            native_readback_timing=@{enumerate_rows_seconds=$readbackTiming[0];sample_seconds=$readbackTiming[1];full_values_and_stability_seconds=$readbackTiming[2]};
            vendor_numeric_scale_selection=$numericScale;
            vendor_numeric_scale_readback_basis=$(if($requestDoc.action -eq 'recover_preview'){'current_ui_only_original_query_setting_unverified'}else{'prepreview_readback_for_this_query'});
            sector_filter_applicable=$sectorFilterApplicable;
            source_scope_proof=$sourceScopeProof;
            source_grid_rows=$rows.Count-1;source_grid_columns=$columns;
            date_axis=$(if($keysCount -eq 1){'observed_source_snapshot_no_historical_date_claim'}else{'requested_smart_wizard_grid_not_native_observation_dates'});provider_http_requests=$null;credentials_read=$false;query_comments_read=$false}
    }
    function Empty-Response {
        $dialogs=@(foreach($handle in [TejBridgeNative]::Dialogs($ExpectedWindow)) {
            [Windows.Automation.AutomationElement]::FromHandle([IntPtr]$handle)
        })
        if($dialogs.Count -eq 0){return $null}
        if($dialogs.Count -ne 1){throw 'Multiple vendor dialogs; no acknowledgement or query retry'}
        $dialog=$dialogs[0];$h=$dialog.Current.NativeWindowHandle
        $owner=[TejBridgeNative]::GetWindow([IntPtr]$h,4).ToInt64()
        $uniqueOwnerless=[TejBridgeNative]::IsUniqueOwnerlessModal($ExpectedWindow,$h)
        if($dialog.Current.ProcessId -ne $TejProcessId -or ($owner -ne $ExpectedWindow -and -not [TejBridgeNative]::IsChild([IntPtr]$ExpectedWindow,[IntPtr]$h) -and -not $uniqueOwnerless)){throw 'Dialog owner differs'}
        $children=$dialog.FindAll([Windows.Automation.TreeScope]::Descendants,[Windows.Automation.Condition]::TrueCondition)
        if($children.Count -gt 64){throw 'Owned dialog diagnostic bound exceeded; no acknowledgement'}
        $texts=@($children|Where-Object {$_.Current.ClassName -ceq 'Static' -and $_.Current.Name -cmatch '^ERROR1:No data !!\([a-zA-Z0-9_]{1,32}\)\s*$'})
        if($texts.Count -ne 1) {
            # A transient notice may disappear before an operator can inspect
            # it. Save only exact-owner Static/Button captions, not Edit values,
            # before stopping. This is evidence, not an acknowledgement or a
            # licence to treat progress/authentication/quota errors as empty.
            $captions=@(foreach($class in @('Static','Button')) {
                foreach($child in [TejBridgeNative]::Children($h,$class)) {
                    $captionOwner=[uint32]0
                    [void][TejBridgeNative]::GetWindowThreadProcessId([IntPtr]$child,[ref]$captionOwner)
                    if($captionOwner -ne $TejProcessId -or -not [TejBridgeNative]::IsChild([IntPtr]$h,[IntPtr]$child)){throw 'Unknown notice caption owner changed'}
                    $caption=[TejBridgeNative]::Text($child)
                    if($caption.Length -gt 4096){throw 'Unknown notice caption bound exceeded'}
                    @{class=$class;text=$caption;enabled=[TejBridgeNative]::IsWindowEnabled([IntPtr]$child)}
                }
            })
            if($captions.Count -gt 64){throw 'Unknown notice control bound exceeded'}
            $noticeProof=@{contract='exact_owned_unknown_notice_no_acknowledgement_v1';
                task_id=$requestDoc.task_id;query_attempt_id=$requestDoc.query_attempt_id;
                observed_at_utc=[DateTime]::UtcNow.ToString('o');handle=$h;owner=$owner;
                class=$dialog.Current.ClassName;controls=$captions;
                notice_acknowledged=$false;data_query_repeated=$false;credentials_read=$false}
            [TejBridgeNative]::WriteArtifact(($Output+'.notice.json'),($noticeProof|ConvertTo-Json -Depth 5 -Compress))
            throw 'Unrecognized vendor dialog; permission/quota/errors are never dismissed automatically'
        }
        $ok=@($children|Where-Object {$_.Current.ClassName -ceq 'Button' -and $_.Current.Name -ceq 'OK'})
        if($ok.Count -ne 1 -or -not $ok[0].Current.IsEnabled){throw 'No unique normal empty-response acknowledgement'}
        $messageText=$texts[0].Current.Name.Trim()
        $ack=$ok[0].Current.NativeWindowHandle
        if(-not [TejBridgeNative]::IsChild([IntPtr]$h,[IntPtr]$ack)){throw 'Wrong empty-response acknowledgement owner'}
        # This acknowledges a normal, exact empty query response. It NEVER
        # dismisses a permission, quota, login, server-error or unknown notice.
        [TejBridgeNative]::AcknowledgeNormalEmptyDialog($ExpectedWindow,$h,$ack)
        $closedBy=[DateTime]::UtcNow.AddSeconds(5)
        while([TejBridgeNative]::IsWindow([IntPtr]$h) -and [DateTime]::UtcNow -lt $closedBy){Start-Sleep -Milliseconds 100}
        if([TejBridgeNative]::IsWindow([IntPtr]$h)){throw 'Exact normal empty acknowledgement did not close; no repeat'}
        return @{contract_version=4;provider='tej_smart_wizard';action='download';task_id=$requestDoc.task_id;
                 source_key_mode=$requestDoc.source_key_mode;key_layout_contract=$requestDoc.key_layout_contract;
                 query_attempt_id=$requestDoc.query_attempt_id;preview_submission_contract=$(if($requestDoc.action -eq 'download' -or $requestDoc.query_attempt_id){[TejBridgeNative]::SubmissionContract}else{$null});
                 observed_at_utc=[DateTime]::UtcNow.ToString('o');type=$requestDoc.type;smart_id=$requestDoc.smart_id;table=$requestDoc.table;
                 fields=@($requestDoc.fields);universe_scope='exact_type_smart_id_all_sectors';calendar_date_mode=$(if($requestDoc.source_key_mode -eq 1){$null}else{$false});
                 checkbox_verification_method='msaa_role44_state_flags';date_axis=$(if($requestDoc.source_key_mode -eq 1){'observed_source_snapshot_no_historical_date_claim'}else{'requested_smart_wizard_grid_not_native_observation_dates'});
                 source_outcome='explicit_empty_scope';source_message=$messageText;capture_method='owned_vendor_empty_dialog';
                 empty_dialog_ownership_contract=$(if($uniqueOwnerless){'unique_same_thread_ownerless_modal_v1'}else{'exact_owned_modal_v1'});
                 empty_acknowledgement_contract='normal_ok_control_notification_no_foreground_v1';
                 vendor_numeric_scale_selection=$numericScale;sector_filter_applicable=$sectorFilterApplicable;
                 source_scope_proof=$sourceScopeProof;
                 vendor_numeric_scale_readback_basis=$(if($requestDoc.action -eq 'resolve_empty'){'current_ui_only_original_query_setting_unverified'}else{'prepreview_readback_for_this_query'});
                 provider_http_requests=$null;credentials_read=$false;query_comments_read=$false}
    }
    if($requestDoc.action -eq 'preserve_unbound_preview') {
        # An unstaged surviving result cannot be attributed to a historical
        # request. Preserve its complete native display values independently;
        # this action supplies neither query-scope proof nor an ingest receipt.
        if($requestDoc.query_attempt_id -or $requestDoc.original_query_scope_proof -or $requestDoc.original_query_stage){throw 'Unbound preservation cannot claim an original query'}
        foreach($pair in @(@('Type',$requestDoc.type),@('SmartID',$requestDoc.smart_id),@('Data',$requestDoc.table))) {
            $h=Control $source $pair[0] '*COMBOBOX*'
            if([TejBridgeNative]::SelectedComboText($ExpectedWindow,$h) -cne $pair[1]){throw 'Unbound preservation source binding differs'}
        }
        $fieldLists=Lists $source
        if($fieldLists.Count -ne 2 -or (Read-SourceKeyMode) -ne $requestDoc.source_key_mode){throw 'Unbound preservation schema differs'}
        $selectedFieldOrderVerified=((Items $fieldLists[1].Current.NativeWindowHandle) -join "`t") -ceq (@($requestDoc.fields) -join "`t")
        if(-not $selectedFieldOrderVerified){throw 'Unbound preservation selected field order differs'}
        $numericScale=Read-NumericScale
        $sectorFilterApplicable=$null;$sourceScopeProof=$null;$freshPreviewTransitionVerified=$false
        if([TejBridgeNative]::Dialogs($ExpectedWindow).Count -ne 0){throw 'Vendor notice blocks unbound preservation'}
        Show-ExistingPreview
        $grids=@(Matching-Preview)
        if($grids.Count -ne 1){throw 'No unique schema-matched unbound Preview'}
        $gridHandle=$grids[0].Current.NativeWindowHandle
        $beforeShape=[TejBridgeNative]::PreviewShape($gridHandle)
        $beforeHeaders=@([TejBridgeNative]::PreviewHeader($gridHandle,30))
        $beforeSignature=[TejBridgeNative]::PreviewSignature($gridHandle)
        $payload=Capture-Preview $grids[0]
        $afterShape=[TejBridgeNative]::PreviewShape($gridHandle)
        $afterSignature=[TejBridgeNative]::PreviewSignature($gridHandle)
        if(($beforeShape -join ',') -cne ($afterShape -join ',') -or $beforeSignature -cne $afterSignature){throw 'Unbound Preview changed during full preservation'}
        $payload.action='preserve_unbound_preview'
        $payload.preservation_contract='surviving_unstaged_preview_preservation_v1'
        $payload.grid=@{handle=$gridHandle;native_shape=$beforeShape;source_headers=$beforeHeaders}
        $payload.preview_signature_before=$beforeSignature;$payload.preview_signature_after=$afterSignature
        $payload.owned_desktop_process_start_utc=(Get-Process -Id $TejProcessId -ErrorAction Stop).StartTime.ToUniversalTime().ToString('o')
        $payload.vendor_numeric_scale_readback_basis='current_ui_only_original_query_setting_unverified'
        $payload.date_axis='unattributed_current_preview_not_original_observation'
        $payload.original_query_result_claimed=$false;$payload.source_rows_adopted=$false
        $payload.market_data_query_submitted=$false;$payload.date_text_input_sent=$false;$payload.query_button_invoked=$false
        [TejBridgeNative]::WriteArtifact($Output,($payload|ConvertTo-Json -Depth 8 -Compress))
        Write-Output 'Unbound Preview fully preserved; original outcome remains unknown';exit
    }
    if($requestDoc.action -in @('resolve_empty','recover_preview')) {
        # Readback reconciles the ONE pending preview's actual selections; no
        # new Preview or source request is sent to discover its outcome.
        foreach($pair in @(@('Type',$requestDoc.type),@('SmartID',$requestDoc.smart_id),@('Data',$requestDoc.table))) {
            $h=Control $source $pair[0] '*COMBOBOX*'
            if([TejBridgeNative]::SelectedComboText($ExpectedWindow,$h) -cne $pair[1]){throw 'Empty-response source binding changed'}
        }
        $fieldLists=Lists $source;$company=Find-QueryGroup 'Company Setting';$dates=Find-QueryGroup 'Date Setting'
        $companyLists=Lists $company;$dateLists=Lists $dates
        if($fieldLists.Count -ne 2 -or $companyLists.Count -ne 4 -or $dateLists.Count -ne 2){throw 'Response context layout differs'}
        $sector=Sector-Control $company;$sectorFilterApplicable=$sector -ne 0
        if($sectorFilterApplicable) {
            $sectorNames=Items $sector $true
            if($sectorNames[(Message $sector 0x147)] -cne 'ALL'){throw 'Empty-response company universe changed'}
        }
        # Existing results MUST retain their actual scale; read it without
        # changing a selector or claiming older results used today's default.
        $numericScale=Read-NumericScale
        if($requestDoc.source_key_mode -ne 1) {
            $calendar=Control $dates 'Calendar Date' '*BUTTON*'
            $calendarState=[TejBridgeNative]::AccessibleState($calendar)
            if($calendarState[0] -ne 44 -or ($calendarState[1] -band 48) -ne 0){throw 'Empty-response calendar mode changed'}
        }
        $selectionChecks=@(@($fieldLists[1].Current.NativeWindowHandle,$requestDoc.fields),@($companyLists[3].Current.NativeWindowHandle,$requestDoc.company_labels))
        if($requestDoc.source_key_mode -ne 1){$selectionChecks+=,@($dateLists[1].Current.NativeWindowHandle,$requestDoc.date_labels)}
        foreach($check in $selectionChecks) {
            if(-not [TejBridgeNative]::SameItems([string[]](Items $check[0]),[string[]]$check[1])){throw 'Empty-response selections changed'}
        }
        $selectedFieldOrderVerified=((Items $fieldLists[1].Current.NativeWindowHandle) -join "`t") -ceq (@($requestDoc.fields) -join "`t")
        if(-not $selectedFieldOrderVerified){throw 'Existing-response selected field order changed; no adoption'}
        # Modal No-data replies may temporarily disable the current UI. Adopt
        # only the ONE original pre-Preview scope attestation, not today's mode.
        $sourceScopeProof=$requestDoc.original_query_scope_proof
        if($null -eq $sourceScopeProof -or $sourceScopeProof.contract -cne 'editable_source_scope_v1' -or
           $sourceScopeProof.company_group_enabled -ne $true -or
           ($requestDoc.source_key_mode -ne 1 -and $sourceScopeProof.date_group_enabled -ne $true) -or
           $sourceScopeProof.vendor_notices_absent -ne $true -or $sourceScopeProof.binding_readback_verified -ne $true){throw 'Exact original query scope proof missing; no new query'}
        if($requestDoc.action -eq 'resolve_empty') {
            $payload=Empty-Response
            if($null -eq $payload){throw 'No exact empty response to reconcile'}
        } else {
            if([TejBridgeNative]::Dialogs($ExpectedWindow).Count -ne 0){throw 'Vendor notice blocks existing-result recovery'}
            Show-ExistingPreview
            $grids=@(Matching-Preview)
            if($grids.Count -ne 1){throw 'No unique schema-matched existing Preview; no new query'}
            if($requestDoc.query_attempt_id) {
                $original=$requestDoc.original_query_stage
                $signature=[TejBridgeNative]::PreviewSignature($grids[0].Current.NativeWindowHandle)
                if($original.query_attempt_id -cne $requestDoc.query_attempt_id -or
                   $original.preview_submission_contract -cne [TejBridgeNative]::SubmissionContract -or
                   $null -eq $original.before_preview_signatures -or $signature -cin $original.before_preview_signatures){
                    throw 'Existing result has no proved transition from its original attempt; no adoption'
                }
                $freshPreviewTransitionVerified=$true
            }
            $payload=Capture-Preview $grids[0]
        }
        [TejBridgeNative]::WriteArtifact($Output,($payload|ConvertTo-Json -Depth 8 -Compress))
        Write-Output 'Exact existing response reconciled; no new data query';exit
    }
    # A failed previous table can disable its company/date widgets while the
    # normal Type/SmartID/Data selectors remain usable. Prepare the new source
    # normally; certify its query dimensions only AFTER that binding resolves.
    if($requestDoc.action -ne 'inspect'){Verify-SourceSelectors}
    # Normal acquisition uses the supported editable query mode. The vendor
    # disables company/date controls when New Table is unchecked, while its
    # stale lists remain readable; those lists cannot authorize date input.
    # Existing-response recovery above must preserve its original UI state.
    $queryEditModeChanged=$false
    if($requestDoc.action -in @('plan','download')) {
        $modeHandle=Control $root 'New Table' '*BUTTON*'
        $modeWasSelected=(([TejBridgeNative]::AccessibleState($modeHandle))[1] -band 16) -ne 0
        [void](Set-Checkbox $root 'New Table' $true)
        $queryEditModeChanged=-not $modeWasSelected
    }
    $bindingAlreadyMatches=$true
    foreach($pair in @(@('Type',$requestDoc.type),@('SmartID',$requestDoc.smart_id),@('Data',$requestDoc.table))) {
        $h=Control $source $pair[0] '*COMBOBOX*'
        if([TejBridgeNative]::SelectedComboText($ExpectedWindow,$h) -cne $pair[1]){$bindingAlreadyMatches=$false}
    }
    if($requestDoc.action -in @('recover_plan','resume_plan_empty_fields')) {
        foreach($pair in @(@('Type',$requestDoc.type),@('SmartID',$requestDoc.smart_id),@('Data',$requestDoc.table))) {
            $h=Control $source $pair[0] '*COMBOBOX*'
            if([TejBridgeNative]::SelectedComboText($ExpectedWindow,$h) -cne $pair[1]){throw 'Plan recovery source binding changed; no repeated selection'}
        }
    } else {Prepare-SourceBinding}
    $sourceKeyMode=Read-SourceKeyMode
    Stamp-ScopeTiming 'context_and_source_binding'
    Write-ScopeProgress 'field_selection'
    if($requestDoc.action -eq 'download') {
        $plannedKeyMode=$(if($requestDoc.source_key_mode){[int]$requestDoc.source_key_mode}else{2})
        if($sourceKeyMode -ne $plannedKeyMode -or ($sourceKeyMode -eq 1 -and
           ($requestDoc.key_layout_contract -cne 'native_company_observed_snapshot_key1_v1' -or $requestDoc.fields.Count+1 -gt 30 -or $requestDoc.date_labels.Count -ne 0)) -or ($sourceKeyMode -eq 3 -and
           ($requestDoc.key_layout_contract -cne 'native_company_period_record_key3_v1' -or $requestDoc.fields.Count+3 -gt 30))){
            throw 'SOURCE_KEY_LAYOUT_BEFORE_QUERY: actual source format differs; no Preview sent'
        }
    }
    if($requestDoc.action -ne 'inspect'){[void](Verify-EditableScope)}
    $fieldLists=Lists $source
    if($fieldLists.Count -ne 2){throw 'Wrong field list layout'}
    $schemaDeadline=[DateTime]::UtcNow.AddSeconds(150)
    do {
        try{$fieldMenu=Items $fieldLists[0].Current.NativeWindowHandle}catch{if([DateTime]::UtcNow -ge $schemaDeadline){throw};continue}
        if(($fieldMenu -join "`t") -ceq (@($requestDoc.catalog_fields) -join "`t")){break}
        Start-Sleep -Milliseconds 250
    }while([DateTime]::UtcNow -lt $schemaDeadline)
    if(($fieldMenu -join "`t") -cne (@($requestDoc.catalog_fields) -join "`t")){throw 'Source schema did not resolve to catalog; no query'}
    $selectionAlreadyMatches=$bindingAlreadyMatches -and
        ((Items $fieldLists[1].Current.NativeWindowHandle) -join "`t") -ceq (@($requestDoc.fields) -join "`t")
    if($requestDoc.action -eq 'resume_plan_empty_fields') {
        if((Items $fieldLists[1].Current.NativeWindowHandle).Count -ne 0){throw 'Operator empty-field recovery requires an actually empty selection'}
        if([TejBridgeNative]::Dialogs($ExpectedWindow).Count -ne 0){throw 'Vendor notice blocks empty-field recovery'}
        Select-FieldList 'Select All' $fieldLists[1].Current.NativeWindowHandle $fieldMenu.Count
    } elseif($requestDoc.action -ne 'recover_plan' -and -not $selectionAlreadyMatches) {
        Select-FieldList 'Clear All' $fieldLists[1].Current.NativeWindowHandle 0
        if($requestDoc.fields.Count -eq $fieldMenu.Count -and (@($requestDoc.fields) -join "`t") -ceq ($fieldMenu -join "`t")) {
            Select-FieldList 'Select All' $fieldLists[1].Current.NativeWindowHandle $fieldMenu.Count
        } else {
            $fieldSelectButton=Control $source 'Select' '*BUTTON*'
            $fieldIndices=[int[]]@(foreach($field in $requestDoc.fields) {
                $index=[Array]::IndexOf($fieldMenu,$field);if($index -lt 0){throw 'Field disappeared'};$index
            })
            [TejBridgeNative]::SelectListBatch($ExpectedWindow,$source.Current.NativeWindowHandle,
                $fieldLists[0].Current.NativeWindowHandle,$fieldLists[1].Current.NativeWindowHandle,$fieldSelectButton,
                $fieldIndices,[string[]]$requestDoc.fields,$TejProcessId,$ExpectedTitle,$false)
            if((Control $source 'Select' '*BUTTON*') -ne $fieldSelectButton){throw 'LOCAL_SELECTION_BEFORE_QUERY: field selector changed during batch'}
        }
    }
    $selectedFields=Items $fieldLists[1].Current.NativeWindowHandle
    if(($selectedFields -join "`t") -cne (@($requestDoc.fields) -join "`t")){throw 'LOCAL_SELECTION_BEFORE_QUERY: selected fields differ; no query'}
    $selectedFieldOrderVerified=$true
    $fieldBulkSelectionUsed=[TejBridgeNative]::LastSelectionMethod -ceq 'owned_multi_list_one_select_complete_readback_v1'
    Stamp-ScopeTiming 'field_selection'
    Write-ScopeProgress 'company_universe_and_lookup'
    $company=Find-QueryGroup 'Company Setting';$companyLists=Lists $company
    if($companyLists.Count -ne 4){throw 'Unreviewed company list layout'}
    $sectorCombo=Sector-Control $company
    $sectorFilterApplicable=$sectorCombo -ne 0
    $sectorLabels=@();if($sectorFilterApplicable){$sectorLabels=Items $sectorCombo $true}
    if($requestDoc.action -eq 'inspect') {
        $availableCompanies=Items $companyLists[2].Current.NativeWindowHandle
        $universeRefresh=$false
        if($requestDoc.refresh_company_universe_once -eq $true) {
            if(-not $sectorFilterApplicable -or 'ALL' -cnotin $sectorLabels){throw 'No source-bound ALL selector for requested metadata refresh'}
            [void](Set-Checkbox $company 'Set Industry' $false)
            Select-Combo $sectorCombo 'ALL' $true
            $universeRefresh=$true
            # NotifyBinding waits for the single parent event to finish.
            # Read its resulting catalog immediately, without blind padding.
            $sectorLabels=Items $sectorCombo $true
            $availableCompanies=Items $companyLists[2].Current.NativeWindowHandle
        }
        $beforeGeometry=[TejBridgeNative]::Geometry($ExpectedWindow)
        [TejBridgeNative]::Activate($ExpectedWindow)
        $payload=@{contract_version=4;action='inspect';company_sectors=@($sectorLabels);company_count=$availableCompanies.Count;
            company_universe_refresh_performed=$universeRefresh;
            selected_company_count=(Items $companyLists[3].Current.NativeWindowHandle).Count;
            company_lists=@($companyLists|ForEach-Object {
                $labels=Items $_.Current.NativeWindowHandle
                @{count=$labels.Count;first=@($labels|Select-Object -First 3);enabled=$_.Current.IsEnabled}
            });
            company_group_enabled=$company.Current.IsEnabled;
            date_group_enabled=(Find-QueryGroup 'Date Setting').Current.IsEnabled;
            date_buttons=@(Native-Controls (Find-QueryGroup 'Date Setting') 'WindowsForms10.BUTTON.'|ForEach-Object {
                @{name=$_.Current.Name;enabled=$_.Current.IsEnabled}
            });
            before_activation_geometry=$beforeGeometry;
            root_geometry=[TejBridgeNative]::Geometry($ExpectedWindow);
            date_edits=@(Native-Controls (Find-QueryGroup 'Date Setting') 'WindowsForms10.EDIT.'|ForEach-Object {
                @{handle=$_.Current.NativeWindowHandle;name=$_.Current.Name;geometry=[TejBridgeNative]::Geometry($_.Current.NativeWindowHandle);
                  enabled=$_.Current.IsEnabled;offscreen=$_.Current.IsOffscreen;
                  native_style=[TejBridgeNative]::GetWindowLong([IntPtr]$_.Current.NativeWindowHandle,-16)}
            });date_lists=@((Lists (Find-QueryGroup 'Date Setting'))|ForEach-Object {
                $labels=Items $_.Current.NativeWindowHandle
                @{handle=$_.Current.NativeWindowHandle;count=$labels.Count;first=@($labels|Select-Object -First 3);last=@($labels|Select-Object -Last 3)}
            });advanced_controls=@(Native-Controls $root 'WindowsForms10.BUTTON.'|Where-Object {
                $_.Current.Name -like '*Date Option*'
            }|ForEach-Object {
                @{name=$_.Current.Name;handle=$_.Current.NativeWindowHandle;
                  style=([TejBridgeNative]::GetWindowLong([IntPtr]$_.Current.NativeWindowHandle,-16) -band 15);
                  control_type=$_.Current.ControlType.ProgrammaticName;
                  accessible_state=[TejBridgeNative]::AccessibleState($_.Current.NativeWindowHandle);
                  check=(Message $_.Current.NativeWindowHandle 0xF0)}
            });checkboxes=@(Native-Controls $root 'WindowsForms10.BUTTON.'|Where-Object {
                ([TejBridgeNative]::AccessibleState($_.Current.NativeWindowHandle))[0] -eq 44
            }|ForEach-Object {
                @{name=$_.Current.Name;handle=$_.Current.NativeWindowHandle;
                  accessible_state=[TejBridgeNative]::AccessibleState($_.Current.NativeWindowHandle)}
            });credentials_read=$false}
        [TejBridgeNative]::WriteArtifact($Output,($payload|ConvertTo-Json -Depth 4 -Compress))
        Write-Output 'Scoped controls inspected; no market-data request';exit
    }
    if($sectorFilterApplicable) {
        [void](Set-Checkbox $company 'Set Industry' $false)
        if('ALL' -cnotin $sectorLabels){throw 'All-sector company universe unavailable; no partial-market attribution'}
        # Source Type/schema can update while the companies still belong to
        # the previous table. The visible ALL text alone is not a fresh menu.
        # Reapply its existing metadata notification once after a binding change.
        $refreshUniverse=$queryEditModeChanged -or (-not $bindingAlreadyMatches) -or
            $requestDoc.refresh_company_universe_once -eq $true
        # Historical option universes have repeatedly spent the entire 150 s
        # inside this single metadata callback while the vendor process was
        # still consuming CPU. Use one finite longer wait for the reviewed
        # metadata or the exact same large-archive download binding.
        $universeNotificationTimeout=[uint32]150000
        if($requestDoc.type -ceq 'Option (ALL)' -and $requestDoc.smart_id -ceq 'TEJ Derivatives' -and
           ($requestDoc.action -ceq 'plan' -or ($requestDoc.action -ceq 'download' -and
             $requestDoc.table -ceq 'Delisted Option(from 2026)'))){$universeNotificationTimeout=[uint32]600000}
        Select-Combo $sectorCombo 'ALL' $refreshUniverse $universeNotificationTimeout
        # NotifyBinding has acknowledged the full normal sector callback.
    }
    $numericScale=Set-NumericScaleDefault
    [void](Verify-EditableScope)
    $availableCompanyCount=Message $companyLists[2].Current.NativeWindowHandle 0x18B
    $companyIndices=@();$finiteAxisContext=$null
    if($requestDoc.action -eq 'download') {
        $availableCompanies=@()
        # The ALL branch independently reads and validates the complete
        # destination against the exact original names before Preview. No
        # per-item lookup is needed for a list we will select in its entirety.
        # A count alone NEVER certifies scope; SameItems below remains mandatory.
        if($requestDoc.company_labels.Count -ne $availableCompanyCount) {
            try {
                $companyIndices=[TejBridgeNative]::ExactListIndices($ExpectedWindow,$companyLists[2].Current.NativeWindowHandle,
                    [string[]]$requestDoc.company_labels,$TejProcessId,$ExpectedTitle)
            } catch {
                if([TejBridgeNative]::LastAbsentLabelPositions.Length -gt 0 -and
                   [TejBridgeNative]::LastLookupListCount -eq $availableCompanyCount) {
                    Verify-SourceSelectors
                    foreach($pair in @(@('Type',$requestDoc.type),@('SmartID',$requestDoc.smart_id),@('Data',$requestDoc.table))) {
                        if([TejBridgeNative]::SelectedComboText($ExpectedWindow,(Control $source $pair[0] '*COMBOBOX*')) -cne $pair[1]) {
                            throw 'LOCAL_SELECTION_BEFORE_QUERY: company membership source changed; no partition proof'
                        }
                    }
                    $membership=@{contract='exact_current_company_membership_v1';task_id=$requestDoc.task_id;
                        query_attempt_id=$requestDoc.query_attempt_id;requested_count=$requestDoc.company_labels.Count;
                        available_count=$availableCompanyCount;absent_positions=@([TejBridgeNative]::LastAbsentLabelPositions);
                        prepared_request_sha256=(Get-FileHash -LiteralPath $Request).Hash.ToLowerInvariant();
                        observed_at_utc=[DateTime]::UtcNow.ToString('o');market_data_query_submitted=$false;
                        complete_lookup_verified=$true;source_binding_verified=$true;source_list_count_stable=$true}
                    $membershipPath=$Output+'.company-membership.json'
                    [TejBridgeNative]::WriteArtifact($membershipPath,($membership|ConvertTo-Json -Depth 4 -Compress))
                    $companyMembershipProof=(Get-FileHash -LiteralPath $membershipPath).Hash.ToLowerInvariant()
                }
                throw
            }
        }
    } else {
        if($requestDoc.action -ceq 'plan' -and $requestDoc.type -ceq 'Option (ALL)' -and
           $requestDoc.smart_id -ceq 'TEJ Derivatives' -and $availableCompanyCount -gt 150000) {
            # Preserve a small, source-bound diagnostic while keeping the
            # existing full-axis admission guard unchanged. The sample is
            # not a discovery result and cannot authorize a data query.
            try {
                $sampleClock=[Diagnostics.Stopwatch]::StartNew()
                $sample=@([TejBridgeNative]::SampleLargeCompanyAxis($ExpectedWindow,
                    $companyLists[2].Current.NativeWindowHandle,$TejProcessId,$ExpectedTitle))
                $sampleScope=Verify-EditableScope -BindingReadback
                $sampleEvidence=@{contract='large_company_axis_diagnostic_only_v1';task_id=$requestDoc.task_id;
                    query_attempt_id=[IO.Path]::GetFileNameWithoutExtension($Output);type=$requestDoc.type;smart_id=$requestDoc.smart_id;
                    table=$requestDoc.table;available_count=$availableCompanyCount;
                    anchor_indices=@(0,([long][Math]::Floor($availableCompanyCount/4)),([long][Math]::Floor($availableCompanyCount/2)),
                        ([long][Math]::Floor(3*$availableCompanyCount/4)),($availableCompanyCount-4));
                    labels=$sample;source_scope_proof=$sampleScope;seconds=$sampleClock.Elapsed.TotalSeconds;
                    prepared_request_sha256=(Get-FileHash -LiteralPath $Request).Hash.ToLowerInvariant();
                    observed_at_utc=[DateTime]::UtcNow.ToString('o');market_data_query_submitted=$false;
                    full_axis_admitted=$false;credentials_read=$false}
                [TejBridgeNative]::WriteArtifact(($Output+'.company-axis-sample.json'),
                    ($sampleEvidence|ConvertTo-Json -Depth 5 -Compress))
            } catch {} # The diagnostic must never change discovery admission.

            # Optional one-shot raw menu capture is bound to an existing
            # prioritized plan, its exact prepared request, a prior native
            # sample and this immutable bridge release. It does not admit the
            # menu into discovery or authorize a market-data Preview.
            $ownerRoot=[IO.Path]::GetDirectoryName([IO.Path]::GetDirectoryName($Output))
            $intentDir=Join-Path $ownerRoot 'large_axis_capture_intents'
            $intentPath=Join-Path $intentDir ([string]$requestDoc.task_id+'.json')
            # A current menu can grow after the observer arms from an older
            # source sample. Publish the exact new sample first and allow one
            # bounded local handoff. All source/count/claim checks below remain
            # unchanged; no Preview or second desktop owner is introduced.
            $countHandoff=$false
            try {
                if(Test-Path -LiteralPath $intentPath) {
                    $handoffInfo=Get-Item -LiteralPath $intentPath
                    if(-not $handoffInfo.PSIsContainer -and $handoffInfo.Length -le 65536 -and
                       -not ($handoffInfo.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
                        $handoff=Get-Content -LiteralPath $intentPath -Raw -Encoding UTF8|ConvertFrom-Json
                        $countHandoff=($handoff.contract -ceq 'tej_large_company_axis_capture_once_v1' -and
                            $handoff.task_id -ceq $requestDoc.task_id -and
                            $handoff.prepared_request_sha256 -ceq (Get-FileHash -LiteralPath $Request).Hash.ToLowerInvariant() -and
                            [long]$handoff.expected_count -ne $availableCompanyCount -and
                            (Test-Path -LiteralPath ($Output+'.company-axis-sample.json')))
                    }
                }
                if($countHandoff) {
                    $handoffClock=[Diagnostics.Stopwatch]::StartNew()
                    while($handoffClock.Elapsed.TotalSeconds -lt 20) {
                        if(Test-Path -LiteralPath $intentPath) {
                            $handoffInfo=Get-Item -LiteralPath $intentPath
                            if($handoffInfo.PSIsContainer -or $handoffInfo.Length -gt 65536 -or
                               ($handoffInfo.Attributes -band [IO.FileAttributes]::ReparsePoint)) { break }
                            $handoff=Get-Content -LiteralPath $intentPath -Raw -Encoding UTF8|ConvertFrom-Json
                            if([long]$handoff.expected_count -eq $availableCompanyCount) { break }
                        }
                        Start-Sleep -Milliseconds 200
                    }
                }
            } catch {} # A failed handoff cannot relax the capture guard.
            if(Test-Path -LiteralPath $intentPath) {
                $claimed=$false
                try {
                    $attempt=[IO.Path]::GetFileNameWithoutExtension($Output)
                    $claimedDir=Join-Path $intentDir 'claimed'
                    if($attempt -cnotmatch ('^'+[string]$requestDoc.task_id+'-[0-9a-f]{32}$') -or
                       -not (Test-Path -LiteralPath $claimedDir -PathType Container) -or
                       ((Get-Item -LiteralPath $intentDir).Attributes -band [IO.FileAttributes]::ReparsePoint) -or
                       ((Get-Item -LiteralPath $claimedDir).Attributes -band [IO.FileAttributes]::ReparsePoint)) {
                        throw 'Capture intent path or attempt identity differs'
                    }
                    $intentInfo=Get-Item -LiteralPath $intentPath
                    if($intentInfo.PSIsContainer -or $intentInfo.Length -gt 65536 -or
                       ($intentInfo.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
                        throw 'Capture intent is not a bounded regular file'
                    }
                    $intentSha=(Get-FileHash -LiteralPath $intentPath).Hash.ToLowerInvariant()
                    $intent=Get-Content -LiteralPath $intentPath -Raw -Encoding UTF8|ConvertFrom-Json
                    $created=[DateTimeOffset]::Parse([string]$intent.created_at_utc).ToUniversalTime()
                    $expires=[DateTimeOffset]::Parse([string]$intent.expires_at_utc).ToUniversalTime()
                    $now=[DateTimeOffset]::UtcNow
                    if($intent.contract -cne 'tej_large_company_axis_capture_once_v1' -or
                       $intent.task_id -cne $requestDoc.task_id -or $intent.type -cne $requestDoc.type -or
                       $intent.smart_id -cne $requestDoc.smart_id -or $intent.table -cne $requestDoc.table -or
                       $intent.priority_request_id -cnotmatch '^[0-9a-f]{64}$' -or
                       $intent.prepared_request_sha256 -cne (Get-FileHash -LiteralPath $Request).Hash.ToLowerInvariant() -or
                       $intent.bridge_script_sha256 -cne (Get-FileHash -LiteralPath $PSCommandPath).Hash.ToLowerInvariant() -or
                       [long]$intent.expected_count -ne $availableCompanyCount -or
                       [long]$intent.maximum_capture_bytes -ne 268435456 -or
                       $intent.market_data_query_authorized -ne $false -or
                       $intent.provider_queries_by_registration -ne 0 -or
                       $intent.capacity_checked_at_utc -cne $intent.created_at_utc -or
                       $intent.capacity.state -cne 'admitted' -or
                       ([long]$intent.capacity.available_bytes-[long]$intent.capacity.required_bytes) -lt 268435456 -or
                       ([long]$intent.capacity.backing_volume.physical_free_bytes-[long]$intent.capacity.backing_volume.required_bytes) -lt 268435456 -or
                       $now -lt $created -or $now -gt $expires -or ($expires-$created).TotalSeconds -gt 720) {
                        throw 'Capture intent source, release, deadline or capacity differs'
                    }
                    if($intent.prior_sample_basename -cnotmatch '^[0-9a-f]{24}-[0-9a-f]{32}\.json\.company-axis-sample\.json$') {
                        throw 'Capture sample name differs'
                    }
                    $priorPath=Join-Path ([IO.Path]::GetDirectoryName($Output)) $intent.prior_sample_basename
                    $priorInfo=Get-Item -LiteralPath $priorPath
                    if($priorInfo.PSIsContainer -or $priorInfo.Length -gt 65536 -or
                       ($priorInfo.Attributes -band [IO.FileAttributes]::ReparsePoint) -or
                       $intent.prior_sample_sha256 -cne (Get-FileHash -LiteralPath $priorPath).Hash.ToLowerInvariant()) {
                        throw 'Capture prior source sample differs'
                    }
                    $prior=Get-Content -LiteralPath $priorPath -Raw -Encoding UTF8|ConvertFrom-Json
                    if($prior.contract -cne 'large_company_axis_diagnostic_only_v1' -or
                       $prior.task_id -cne $requestDoc.task_id -or $prior.table -cne $requestDoc.table -or
                       $prior.prepared_request_sha256 -cne $intent.prepared_request_sha256 -or
                       $prior.source_scope_proof.binding_readback_verified -ne $true -or
                       $prior.market_data_query_submitted -ne $false -or $prior.full_axis_admitted -ne $false) {
                        throw 'Capture prior sample provenance differs'
                    }
                    $beforeScope=Verify-EditableScope -BindingReadback
                    $claimPath=Join-Path $claimedDir ($attempt+'.json')
                    [IO.File]::Move($intentPath,$claimPath);$claimed=$true
                    if($intentSha -cne (Get-FileHash -LiteralPath $claimPath).Hash.ToLowerInvariant()) {
                        throw 'Capture claimed intent changed'
                    }
                    $binaryPath=$Output+'.company-axis.snapshot.bin'
                    $manifestPath=$Output+'.company-axis.snapshot.json'
                    if((Test-Path -LiteralPath $binaryPath) -or (Test-Path -LiteralPath $manifestPath)) {
                        throw 'Capture output already exists'
                    }
                    $stagePath=$binaryPath+'.partial-'+[Guid]::NewGuid().ToString('N')
                    $captureClock=[Diagnostics.Stopwatch]::StartNew()
                    [TejBridgeNative]::CaptureLargeCompanyAxis($ExpectedWindow,$companyLists[2].Current.NativeWindowHandle,
                        $TejProcessId,$ExpectedTitle,$availableCompanyCount,$stagePath,$progressPath,
                        [string]$requestDoc.task_id,$attempt)
                    $afterScope=Verify-EditableScope -BindingReadback
                    $bytes=(Get-Item -LiteralPath $stagePath).Length
                    $binarySha=(Get-FileHash -LiteralPath $stagePath).Hash.ToLowerInvariant()
                    [IO.File]::Move($stagePath,$binaryPath)
                    $captureEvidence=@{contract='tej_large_company_axis_two_pass_observation_v1';task_id=$requestDoc.task_id;
                        query_attempt_id=$attempt;type=$requestDoc.type;smart_id=$requestDoc.smart_id;table=$requestDoc.table;
                        prepared_request_sha256=$intent.prepared_request_sha256;bridge_script_sha256=$intent.bridge_script_sha256;
                        intent_sha256=$intentSha;priority_request_id=$intent.priority_request_id;
                        prior_sample_sha256=$intent.prior_sample_sha256;labels=$availableCompanyCount;
                        binary_name=[IO.Path]::GetFileName($binaryPath);binary_sha256=$binarySha;binary_bytes=$bytes;
                        before_scope=$beforeScope;after_scope=$afterScope;complete_ordered_live_reads=2;
                        capture_seconds=$captureClock.Elapsed.TotalSeconds;observed_at_utc=[DateTime]::UtcNow.ToString('o');
                        market_data_query_submitted=$false;full_axis_admitted=$false;credentials_read=$false}
                    [TejBridgeNative]::WriteArtifact($manifestPath,($captureEvidence|ConvertTo-Json -Depth 6 -Compress))
                } catch {
                    $failure=@{contract='tej_large_company_axis_capture_failure_v1';task_id=$requestDoc.task_id;
                        query_attempt_id=[IO.Path]::GetFileNameWithoutExtension($Output);intent_claimed=$claimed;
                        error_type=$_.Exception.GetType().Name;observed_at_utc=[DateTime]::UtcNow.ToString('o');
                        market_data_query_submitted=$false;full_axis_admitted=$false;credentials_read=$false}
                    try {[TejBridgeNative]::WriteArtifact(($Output+'.company-axis.snapshot-failure.json'),
                        ($failure|ConvertTo-Json -Depth 4 -Compress))} catch {}
                }
            }
        }
        # An explicit one-shot intent may observe a bounded set of company
        # labels plus a bounded date menu.  This is a metadata sidecar only;
        # it cannot turn a partial company axis into a discovery result.
        $finiteRoot=[IO.Path]::GetDirectoryName([IO.Path]::GetDirectoryName($Output))
        $finiteIntentDir=Join-Path $finiteRoot 'finite_axis_capture_intents'
        $finiteIntentPath=Join-Path $finiteIntentDir ([string]$requestDoc.task_id+'.json')
        if($requestDoc.action -ceq 'plan' -and $requestDoc.type -ceq 'Option (ALL)' -and
           $requestDoc.smart_id -ceq 'TEJ Derivatives' -and $availableCompanyCount -gt 150000 -and
           (Test-Path -LiteralPath $finiteIntentPath)) {
            $finiteClaimed=$false
            try {
                $finiteAttempt=[IO.Path]::GetFileNameWithoutExtension($Output)
                $finiteClaimedDir=Join-Path $finiteIntentDir 'claimed'
                if($finiteAttempt -cnotmatch ('^'+[string]$requestDoc.task_id+'-[0-9a-f]{32}$') -or
                   -not (Test-Path -LiteralPath $finiteClaimedDir -PathType Container) -or
                   ((Get-Item -LiteralPath $finiteIntentDir).Attributes -band [IO.FileAttributes]::ReparsePoint) -or
                   ((Get-Item -LiteralPath $finiteClaimedDir).Attributes -band [IO.FileAttributes]::ReparsePoint)) {
                    throw 'Finite axis intent path or attempt identity differs'
                }
                $finiteInfo=Get-Item -LiteralPath $finiteIntentPath
                if($finiteInfo.PSIsContainer -or $finiteInfo.Length -gt 262144 -or
                   ($finiteInfo.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
                    throw 'Finite axis intent is not a bounded regular file'
                }
                $finiteIntentSha=(Get-FileHash -LiteralPath $finiteIntentPath).Hash.ToLowerInvariant()
                $finiteIntent=Get-Content -LiteralPath $finiteIntentPath -Raw -Encoding UTF8|ConvertFrom-Json
                $finiteCreated=[DateTimeOffset]::Parse([string]$finiteIntent.created_at_utc).ToUniversalTime()
                $finiteExpires=[DateTimeOffset]::Parse([string]$finiteIntent.expires_at_utc).ToUniversalTime()
                $finiteCapacityAt=[DateTimeOffset]::Parse([string]$finiteIntent.capacity_checked_at_utc).ToUniversalTime()
                $finiteNow=[DateTimeOffset]::UtcNow
                $finiteDay=[DateTime]::ParseExact([string]$finiteIntent.date,'yyyy-MM-dd',[Globalization.CultureInfo]::InvariantCulture)
                $lower=[DateTime]::ParseExact([string]$requestDoc.start,'yyyy-MM-dd',[Globalization.CultureInfo]::InvariantCulture)
                $upper=[DateTime]::ParseExact([string]$requestDoc.end,'yyyy-MM-dd',[Globalization.CultureInfo]::InvariantCulture)
                $finiteBaseDate=($null -eq $finiteIntent.date_extension -and $finiteDay -ge $lower -and $finiteDay -le $upper)
                $finiteArchiveDate=($finiteIntent.date_extension.contract -ceq 'tej_official_option_archive_date_extension_v1' -and
                    $finiteIntent.date_extension.discovery_end -ceq [string]$requestDoc.end -and
                    $finiteDay -gt $upper -and $finiteDay -lt $finiteCreated.UtcDateTime.AddHours(8).Date -and
                    $requestDoc.action -ceq 'plan' -and $requestDoc.type -ceq 'Option (ALL)' -and
                    $requestDoc.smart_id -ceq 'TEJ Derivatives' -and $requestDoc.table -cmatch '^Delisted Option\(from \d{4}\)$')
                $finiteCompanyBinding=[string]$finiteIntent.company_binding
                # A new menu can add unrelated contracts. Preserve the retained
                # snapshot identity and independently require the exact requested
                # Unicode labels twice in the live, owned list.
                $finiteCountBinding=(($finiteCompanyBinding -ceq '' -and
                    [long]$finiteIntent.expected_count -eq $availableCompanyCount) -or
                    ($finiteCompanyBinding -ceq 'exact_native_company_labels_twice_v2' -and
                    [long]$finiteIntent.expected_count -gt 150000 -and [long]$finiteIntent.expected_count -le 2000000 -and
                    $availableCompanyCount -gt 150000 -and $availableCompanyCount -le 2000000))
                if($finiteIntent.contract -cne 'tej_finite_company_date_axis_capture_once_v1' -or
                   $finiteIntent.task_id -cne $requestDoc.task_id -or $finiteIntent.type -cne $requestDoc.type -or
                   $finiteIntent.smart_id -cne $requestDoc.smart_id -or $finiteIntent.table -cne $requestDoc.table -or
                   $finiteIntent.priority_request_id -cnotmatch '^[0-9a-f]{64}$' -or
                   $finiteIntent.prepared_request_sha256 -cne (Get-FileHash -LiteralPath $Request).Hash.ToLowerInvariant() -or
                   $finiteIntent.bridge_script_sha256 -cne (Get-FileHash -LiteralPath $PSCommandPath).Hash.ToLowerInvariant() -or
                   $finiteIntent.prior_snapshot_sha256 -cnotmatch '^[0-9a-f]{64}$' -or
                   $finiteIntent.candidate_manifest_sha256 -cnotmatch '^[0-9a-f]{64}$' -or
                   -not $finiteCountBinding -or
                   $finiteIntent.market_data_query_authorized -ne $false -or
                   $finiteIntent.provider_queries_by_registration -ne 0 -or
                   $finiteIntent.capacity.state -cne 'admitted' -or
                   [long]$finiteIntent.capacity.available_bytes -lt ([long]$finiteIntent.capacity.required_bytes+2097152) -or
                   [long]$finiteIntent.capacity.backing_volume.physical_free_bytes -lt
                       ([long]$finiteIntent.capacity.backing_volume.required_bytes+2097152) -or
                   $finiteCapacityAt -lt $finiteCreated -or $finiteCapacityAt -gt $finiteNow -or
                   $finiteIntent.company_labels.Count -lt 1 -or $finiteIntent.company_labels.Count -gt 2000 -or
                   -not ($finiteBaseDate -or $finiteArchiveDate) -or
                   $requestDoc.frequency -cne 'daily' -or $sourceKeyMode -notin @(2,3) -or
                   $finiteNow -lt $finiteCreated -or $finiteNow -gt $finiteExpires -or
                   ($finiteExpires-$finiteCreated).TotalSeconds -gt 720) {
                    throw 'Finite axis source, date, release, deadline or scope differs'
                }
                $finiteBeforeScope=Verify-EditableScope -BindingReadback
                $finiteClaim=Join-Path $finiteClaimedDir ($finiteAttempt+'.json')
                [IO.File]::Move($finiteIntentPath,$finiteClaim);$finiteClaimed=$true
                if($finiteIntentSha -cne (Get-FileHash -LiteralPath $finiteClaim).Hash.ToLowerInvariant()) {
                    throw 'Finite axis claimed intent changed'
                }
                $finiteLabels=[string[]]@($finiteIntent.company_labels)
                $finiteIndices=[TejBridgeNative]::ExactListIndices($ExpectedWindow,
                    $companyLists[2].Current.NativeWindowHandle,$finiteLabels,$TejProcessId,$ExpectedTitle)
                $finiteAxisContext=@{intent=$finiteIntent;intent_sha256=$finiteIntentSha;labels=$finiteLabels;
                    indices=$finiteIndices;before_scope=$finiteBeforeScope;attempt=$finiteAttempt}
            } catch {
                $finiteFailure=@{contract='tej_finite_company_date_axis_capture_failure_v1';task_id=$requestDoc.task_id;
                    query_attempt_id=[IO.Path]::GetFileNameWithoutExtension($Output);intent_claimed=$finiteClaimed;
                    error_type=$_.Exception.GetType().Name;observed_at_utc=[DateTime]::UtcNow.ToString('o');
                    market_data_query_submitted=$false;full_axis_admitted=$false}
                try {[TejBridgeNative]::WriteArtifact(($Output+'.finite-axis-failure.json'),
                    ($finiteFailure|ConvertTo-Json -Depth 4 -Compress))} catch {}
                throw
            }
        }
        if($null -eq $finiteAxisContext){$availableCompanies=Items $companyLists[2].Current.NativeWindowHandle}
    }
    Stamp-ScopeTiming 'company_universe_and_lookup'
    Write-ScopeProgress 'date_model_and_lookup'
    $availableDates=@();$selectedDates=@();$dateLists=@()
    if($sourceKeyMode -ne 1) {
    $dates=Find-QueryGroup 'Date Setting'
    if(-not $company.Current.IsEnabled -or -not $dates.Current.IsEnabled) {
        throw 'DATE_INPUT_BEFORE_QUERY: supported query edit mode has not enabled the company/date controls'
    }
    $edits=@(Native-Controls $dates 'WindowsForms10.EDIT.'|Sort-Object {$_.Current.BoundingRectangle.X})
    if($edits.Count -notin @(2,3)){throw 'DATE_INPUT_BEFORE_QUERY: unreviewed date edit layout'}
    # The third EDIT is a movable yyyyMMdd mask shared by both boxes. Exclude
    # it by the stable outer date format BEFORE either input changes its HWND
    # geometry. Choosing the last X coordinate can otherwise edit start twice.
    $edits=@($edits|Where-Object {[TejBridgeNative]::Text($_.Current.NativeWindowHandle) -cmatch '^(\d{4}/\d{2}/\d{2}|____/__/__)$'})
    if($edits.Count -ne 2){throw 'DATE_INPUT_BEFORE_QUERY: stable outer date boxes unavailable; no date input'}
    $startEdit=$edits[0].Current.NativeWindowHandle;$endEdit=$edits[-1].Current.NativeWindowHandle
    try {
        $dateStart=$(if($null -ne $finiteAxisContext){[string]$finiteAxisContext.intent.date}else{[string]$requestDoc.start})
        $dateEnd=$(if($null -ne $finiteAxisContext){[string]$finiteAxisContext.intent.date}else{[string]$requestDoc.end})
        [TejBridgeNative]::DateText($ExpectedWindow,$startEdit,$dates.Current.NativeWindowHandle,($dateStart.Replace('-','')))
        [TejBridgeNative]::DateText($ExpectedWindow,$endEdit,$dates.Current.NativeWindowHandle,($dateEnd.Replace('-','')))
    } catch {
        # All failures in these two guarded edits occur before Preview. In
        # particular Activate can refuse foreground ownership before the
        # narrower hit-test error. Do not bypass focus or type into another
        # application; attest the pre-query boundary for bounded local retry.
        throw ('DATE_INPUT_BEFORE_QUERY: '+$_.Exception.Message)
    }
    $frequency=@{daily='Daily';weekly='Weekly';monthly='Monthly';quarterly='Quarterly';yearly='Yearly'}[$requestDoc.frequency]
    if(-not $frequency){throw 'Unknown date frequency'};Click-Button $dates $frequency
    $frequencySelectionReadbackContract=$null
    if($requestDoc.source_period_key_contract -cin @('literal_source_yyyymm_period_key_v1','literal_source_data_yymm_period_key_v1')) {
        if($requestDoc.frequency -cne 'monthly'){throw 'Reviewed month-period keys require the Monthly grid'}
        $frequencyHandle=Control $dates $frequency '*BUTTON*'
        $frequencyState=[TejBridgeNative]::AccessibleState($frequencyHandle)
        if($frequencyState[0] -ne 45 -or ($frequencyState[1] -band 16) -eq 0 -or ($frequencyState[1] -band 33) -ne 0) {
            throw 'Owned Monthly radio selection readback differs; no query submitted'
        }
        $frequencySelectionReadbackContract='owned_checked_frequency_button_v1'
    }
    [void](Set-Checkbox $dates 'Last Period' $false)
    [void](Set-Checkbox $dates 'Calendar Date' $false)
    Click-Button $dates 'Clear All';Click-Button $dates 'Search'
    [void](Verify-EditableScope)
    $dateLists=Lists $dates;if($dateLists.Count -ne 2){throw 'Wrong date list layout'}
    $availableDateCount=Message $dateLists[0].Current.NativeWindowHandle 0x18B
    $dateIndices=@()
    if($requestDoc.action -eq 'download') {
        if($requestDoc.date_labels.Count -ne $availableDateCount) {
            $dateIndices=[TejBridgeNative]::ExactListIndices($ExpectedWindow,$dateLists[0].Current.NativeWindowHandle,
                [string[]]$requestDoc.date_labels,$TejProcessId,$ExpectedTitle)
        }
    } else {$availableDates=Items $dateLists[0].Current.NativeWindowHandle}
    }
    if($null -ne $finiteAxisContext) {
        try {
            $finiteAfterScope=Verify-EditableScope -BindingReadback
            $finiteSecondIndices=[TejBridgeNative]::ExactListIndices($ExpectedWindow,
                $companyLists[2].Current.NativeWindowHandle,[string[]]$finiteAxisContext.labels,$TejProcessId,$ExpectedTitle)
            $finiteSecondDates=Items $dateLists[0].Current.NativeWindowHandle
            if((Message $companyLists[2].Current.NativeWindowHandle 0x18B) -ne $availableCompanyCount -or
               ($finiteSecondIndices -join ',') -cne ($finiteAxisContext.indices -join ',') -or
               -not [TejBridgeNative]::SameItems([string[]]$availableDates,[string[]]$finiteSecondDates)) {
                throw 'Finite source axes changed between independent readbacks'
            }
            $finiteResult=@{contract='tej_finite_company_date_axis_observation_v1';task_id=$requestDoc.task_id;
                query_attempt_id=$finiteAxisContext.attempt;type=$requestDoc.type;smart_id=$requestDoc.smart_id;table=$requestDoc.table;
                prepared_request_sha256=(Get-FileHash -LiteralPath $Request).Hash.ToLowerInvariant();
                bridge_script_sha256=(Get-FileHash -LiteralPath $PSCommandPath).Hash.ToLowerInvariant();
                intent_sha256=$finiteAxisContext.intent_sha256;priority_request_id=$finiteAxisContext.intent.priority_request_id;
                prior_snapshot_sha256=$finiteAxisContext.intent.prior_snapshot_sha256;
                candidate_manifest_sha256=$finiteAxisContext.intent.candidate_manifest_sha256;
                company_binding=[string]$finiteAxisContext.intent.company_binding;
                available_company_count=$availableCompanyCount;company_labels=@($finiteAxisContext.labels);
                company_indices=@($finiteAxisContext.indices);date_search_start=$dateStart;date_search_end=$dateEnd;
                date_labels=@($availableDates);fields=@($selectedFields);source_key_mode=$sourceKeyMode;
                before_scope=$finiteAxisContext.before_scope;
                after_scope=$finiteAfterScope;complete_live_company_reads=2;complete_date_reads=2;
                observed_at_utc=[DateTime]::UtcNow.ToString('o');market_data_query_submitted=$false;
                full_axis_admitted=$false;credentials_read=$false}
            [TejBridgeNative]::WriteArtifact(($Output+'.finite-axis.json'),($finiteResult|ConvertTo-Json -Depth 7 -Compress))
        } catch {
            $finiteFailure=@{contract='tej_finite_company_date_axis_capture_failure_v1';task_id=$requestDoc.task_id;
                query_attempt_id=$finiteAxisContext.attempt;intent_claimed=$true;error_type=$_.Exception.GetType().Name;
                observed_at_utc=[DateTime]::UtcNow.ToString('o');market_data_query_submitted=$false;full_axis_admitted=$false}
            try {[TejBridgeNative]::WriteArtifact(($Output+'.finite-axis-failure.json'),
                ($finiteFailure|ConvertTo-Json -Depth 4 -Compress))} catch {}
            throw
        }
        throw 'FINITE_AXIS_CAPTURE_COMPLETE_BEFORE_QUERY: partial source evidence retained; no full discovery or Preview'
    }
    Stamp-ScopeTiming 'date_model_and_lookup'
    if($requestDoc.action -in @('plan','recover_plan','resume_plan_empty_fields')) {
        $sourceScopeProof=Verify-EditableScope -BindingReadback
        $payload=@{contract_version=4;provider='tej_smart_wizard';action='plan';observed_at_utc=[DateTime]::UtcNow.ToString('o');
            task_id=$requestDoc.task_id;
            type=$requestDoc.type;smart_id=$requestDoc.smart_id;table=$requestDoc.table;
            fields=@($selectedFields);company_labels=@($availableCompanies);date_labels=@($availableDates);
            universe_scope='exact_type_smart_id_all_sectors';calendar_date_mode=$(if($sourceKeyMode -eq 1){$null}else{$false});
            checkbox_verification_method='msaa_role44_state_flags';
            vendor_numeric_scale_selection=$numericScale;
            sector_filter_applicable=$sectorFilterApplicable;
            source_scope_proof=$sourceScopeProof;
            company_universe_reapplied_after_binding_change=($sectorFilterApplicable -and -not $bindingAlreadyMatches);
            date_axis=$(if($sourceKeyMode -eq 1){'observed_source_snapshot_no_historical_date_claim'}else{'requested_smart_wizard_grid_not_native_observation_dates'});provider_http_requests=$null;credentials_read=$false}
        if($sourceKeyMode -eq 1){$payload.source_key_mode=1;$payload.key_layout_contract='native_company_observed_snapshot_key1_v1'}
    } else {
        Write-ScopeProgress 'company_selection_and_verification'
        if($requestDoc.company_labels.Count -lt 1 -or ($sourceKeyMode -ne 1 -and $requestDoc.date_labels.Count -lt 1)){throw 'Empty query grid'}
        $expectedRows=$requestDoc.company_labels.Count*$(if($sourceKeyMode -eq 1){1}else{$requestDoc.date_labels.Count})
        if($expectedRows -gt $scopeRowBudget -or ($expectedRows+1)*($requestDoc.fields.Count+$sourceKeyMode) -gt $requestDoc.max_cells){throw 'Query exceeds reviewed memory/cell bound'}
        if($sourceKeyMode -ne 1){[TejBridgeNative]::WaitSelectedList($ExpectedWindow,$dateLists[1].Current.NativeWindowHandle,0,$null)}
        # Fresh complete source-bound destination read, not cached permission.
        # Keep lookup and final full company/date/field verification unchanged.
        $companySelectionAlreadyMatches=$bindingAlreadyMatches -and
            [TejBridgeNative]::SameItems([string[]](Items $companyLists[3].Current.NativeWindowHandle),[string[]]$requestDoc.company_labels) -and
            ($requestDoc.company_labels.Count -ne $availableCompanyCount -or
             [TejBridgeNative]::SameItems([string[]](Items $companyLists[2].Current.NativeWindowHandle),[string[]]$requestDoc.company_labels))
        if(-not $companySelectionAlreadyMatches) {
            Click-Button $company 'Clear All'
            [TejBridgeNative]::WaitSelectedList($ExpectedWindow,$companyLists[3].Current.NativeWindowHandle,0,$null)
            if($requestDoc.company_labels.Count -eq $availableCompanyCount) {
                Click-Button $company 'Select All'
                [TejBridgeNative]::WaitSelectedList($ExpectedWindow,$companyLists[3].Current.NativeWindowHandle,$availableCompanyCount,$null)
            } else {
                $companySelectButton=Company-SelectButton
                [TejBridgeNative]::SelectListBatch($ExpectedWindow,$company.Current.NativeWindowHandle,
                    $companyLists[2].Current.NativeWindowHandle,$companyLists[3].Current.NativeWindowHandle,$companySelectButton,
                    [int[]]$companyIndices,[string[]]$requestDoc.company_labels,$TejProcessId,$ExpectedTitle,$true)
                if((Company-SelectButton) -ne $companySelectButton){throw 'LOCAL_SELECTION_BEFORE_QUERY: company selector changed during batch'}
            }
        }
        $selectedCompanies=Items $companyLists[3].Current.NativeWindowHandle
        if(-not [TejBridgeNative]::SameItems([string[]]$selectedCompanies,[string[]]$requestDoc.company_labels)){throw 'LOCAL_SELECTION_BEFORE_QUERY: Company selection mismatch'}
        Stamp-ScopeTiming 'company_selection_and_verification'
        Write-ScopeProgress 'date_selection_and_verification'
        if($sourceKeyMode -ne 1) {
        if($requestDoc.date_labels.Count -eq $availableDateCount) {
            Click-Button $dates 'Select All'
            [TejBridgeNative]::WaitSelectedList($ExpectedWindow,$dateLists[1].Current.NativeWindowHandle,$availableDateCount,$null)
        } else {
            $dateSelectButton=Control $dates 'Select' '*BUTTON*'
            [TejBridgeNative]::SelectListBatch($ExpectedWindow,$dates.Current.NativeWindowHandle,
                $dateLists[0].Current.NativeWindowHandle,$dateLists[1].Current.NativeWindowHandle,$dateSelectButton,
                [int[]]$dateIndices,[string[]]$requestDoc.date_labels,$TejProcessId,$ExpectedTitle,$false)
            if((Control $dates 'Select' '*BUTTON*') -ne $dateSelectButton){throw 'LOCAL_SELECTION_BEFORE_QUERY: date selector changed during batch'}
        }
        $selectedDates=Items $dateLists[1].Current.NativeWindowHandle
        if(-not [TejBridgeNative]::SameItems([string[]]$selectedDates,[string[]]$requestDoc.date_labels)){throw 'LOCAL_SELECTION_BEFORE_QUERY: Date selection mismatch'}
        }
        Stamp-ScopeTiming 'date_selection_and_verification'
        Write-ScopeProgress 'final_source_and_preview_guards'
        # Avoid the advanced settings/Excel-range modes. Source values only.
        $main=$root
        if($sourceKeyMode -ne 1){[void](Set-Checkbox $main 'Adv. Date Option' $false)}
        # Persist the fully verified selections before the single action.
        $previewButton=Control $main 'Preview' '*BUTTON*'
        try {
            # MSAA invokes this exact owned button normally; foreground is not
            # the target's identity. No global activation or keyboard fallback.
            Assert-Scope $previewButton
            if(-not [TejBridgeNative]::IsWindowEnabled([IntPtr]$previewButton) -or
               -not [TejBridgeNative]::IsWindowVisible([IntPtr]$previewButton)) {throw 'Owned Preview is not usable'}
            [TejBridgeNative]::VerifyPreviewAction($ExpectedWindow,$previewButton)
            $beforePreviewSignatures=@(foreach($handle in [TejBridgeNative]::Children($ExpectedWindow,'WindowsForms10.Window.')) {
                $candidate=[Windows.Automation.AutomationElement]::FromHandle([IntPtr]$handle)
                if($candidate.Current.Name -ceq 'DataGridView'){Assert-Scope $handle;[TejBridgeNative]::PreviewSignature($handle)}
            })
        } catch {throw ('QUERY_ACTIVATION_BEFORE_QUERY: '+$_.Exception.Message)}
        $sourceScopeProof=Verify-EditableScope -BindingReadback
        Stamp-ScopeTiming 'final_source_and_preview_guards'
        $stage=@{contract_version=4;task_id=$requestDoc.task_id;stage='prepreview_verified';
                 observed_at_utc=[DateTime]::UtcNow.ToString('o');fields=@($selectedFields);
                 company_labels=@($selectedCompanies);date_labels=@($selectedDates);type=$requestDoc.type;smart_id=$requestDoc.smart_id;table=$requestDoc.table;
                 calendar_date_mode=$(if($sourceKeyMode -eq 1){$null}else{$false});checkbox_verification_method='msaa_role44_state_flags'}
        $stage.vendor_numeric_scale_selection=$numericScale
        $stage.source_scope_proof=$sourceScopeProof
        $stage.scope_preparation_timings_contract='monotonic_complete_scope_stages_v1'
        $stage.field_bulk_selection_used=$fieldBulkSelectionUsed
        $stage.scope_preparation_seconds=$scopeTimings
        $stage.fresh_company_selection_reused=$companySelectionAlreadyMatches
        $stage.bridge_initialization_seconds=$initializationSeconds
        $stage.native_helper_cache=$nativeCache
        $stage.operation_contract='fresh_verified_native_selection_batches_v1'
        $stage.preview_submission_contract=[TejBridgeNative]::SubmissionContract
        $stage.query_attempt_id=$requestDoc.query_attempt_id
        $stage.before_preview_signatures=@($beforePreviewSignatures)
        $stage.desktop_input_contract=[TejBridgeNative]::InputContract
        $stage.source_key_mode=$sourceKeyMode
        $stage.key_layout_contract=$requestDoc.key_layout_contract
        $stage.preview_owned_control_verified=$true
        $stage.preview_foreground_required=$false
        $stage.date_input_requires_foreground=$false
        $stage.global_keyboard_input_sent=$false
        [TejBridgeNative]::WriteArtifact(($Output+'.stage.json'),($stage|ConvertTo-Json -Depth 5 -Compress))
        # Mark BEFORE submission: a crash during the default action remains
        # unknown, never be classified as safe to submit again.
        $querySubmissionPossible=$true
        $flowTimings.scope_preparation_seconds=$scopeClock.Elapsed.TotalSeconds
        $queryClock=[Diagnostics.Stopwatch]::StartNew()
        [TejBridgeNative]::BeginPreviewDefaultAction($ExpectedWindow,$previewButton)
        Write-DownloadProgress 'awaiting_preview'
        $startedPolling=[DateTime]::UtcNow;$deadline=$startedPolling.AddSeconds(150);$grids=@();$freshPreviewTransitionVerified=$false
        do {
            $elapsed=([DateTime]::UtcNow-$startedPolling).TotalSeconds
            if([TejBridgeNative]::PreviewActionState() -eq -1){throw 'Single Preview default action failed; outcome unknown; no fallback'}
            $empty=Empty-Response
            if($null -ne $empty) {
                $flowTimings.query_and_response_seconds=$queryClock.Elapsed.TotalSeconds
                $saveClock=[Diagnostics.Stopwatch]::StartNew()
                [TejBridgeNative]::WriteArtifact($Output,($empty|ConvertTo-Json -Depth 5 -Compress))
                Write-DownloadProgress 'response_saved'
                $flowTimings.serialize_and_save_seconds=$saveClock.Elapsed.TotalSeconds
                $flowTimings.full_readback_seconds=0.0
                Write-FlowTiming
                Write-Output 'Exact provider empty response saved; no data invented';exit
            }
            $grids=@(Matching-Preview)
            if($grids.Count -eq 1) {
                $signature=[TejBridgeNative]::PreviewSignature($grids[0].Current.NativeWindowHandle)
                $freshPreviewTransitionVerified=$signature -cnotin $beforePreviewSignatures
            }
            if($grids.Count -eq 0 -or -not $freshPreviewTransitionVerified) {
                Start-Sleep -Milliseconds $(if($elapsed -lt 0.2){25}elseif($elapsed -lt 2){100}else{500})
            }
        } while(($grids.Count -eq 0 -or -not $freshPreviewTransitionVerified) -and [DateTime]::UtcNow -lt $deadline)
        if($grids.Count -ne 1){throw 'No unambiguous vendor Preview; no export'}
        if(-not $freshPreviewTransitionVerified){throw 'No proved fresh result transition; no stale result adopted'}
        $flowTimings.query_and_response_seconds=$queryClock.Elapsed.TotalSeconds
        $captureClock=[Diagnostics.Stopwatch]::StartNew()
        $payload=Capture-Preview $grids[0]
        $flowTimings.full_readback_seconds=$captureClock.Elapsed.TotalSeconds
    }
    if($requestDoc.action -in @('plan','recover_plan','resume_plan_empty_fields')){$payload.source_key_mode=$sourceKeyMode}
    if($requestDoc.action -in @('plan','recover_plan','resume_plan_empty_fields')) {
        $payload.frequency=$requestDoc.frequency
        $payload.frequency_selection_readback_contract=$frequencySelectionReadbackContract
    }
    if($payload.action -ceq 'download' -and $payload.capture_method -ceq 'native_msaa_preview_full' -and
       $payload.source_key_headers.Count -ge 2 -and $payload.source_key_headers[1] -cin @('YYYYMM','Data YYMM') -and
       @($requestDoc.date_labels|Where-Object {$_ -cnotmatch '^(\d{6}|\d{8}|\d{4}[-/]\d{2}([-/]\d{2})?)$'}).Count -eq 0) {
        $payload.source_period_key_contract=$(if($payload.source_key_headers[1] -ceq 'YYYYMM'){
            'literal_source_yyyymm_period_key_v1'}else{'literal_source_data_yymm_period_key_v1'})
    }
    if($requestDoc.action -in @('plan','recover_plan','resume_plan_empty_fields')){$flowTimings.scope_preparation_seconds=$scopeClock.Elapsed.TotalSeconds}
    $saveClock=[Diagnostics.Stopwatch]::StartNew()
    $json=$payload|ConvertTo-Json -Depth 8 -Compress
    [TejBridgeNative]::WriteArtifact($Output,$json)
    Write-DownloadProgress 'response_saved'
    $flowTimings.serialize_and_save_seconds=$saveClock.Elapsed.TotalSeconds
    Write-FlowTiming
    Write-Output ($payload.action+' succeeded; raw values written only to the private local output')
} catch {
    # The durable negative proof covers EVERY caught preparation exception,
    # not just a few string prefixes. It never authorizes a modal dismissal,
    # source adoption or replay once the Preview boundary was crossed.
    if($requestDoc.action -eq 'download' -and -not $querySubmissionPossible -and
       -not (Test-Path -LiteralPath ($Output+'.stage.json')) -and
       -not (Test-Path -LiteralPath ($Output+'.outcome.json'))) {
        $failureText=$_.Exception.ToString();$noticesAbsent=$false
        if($failureText -cmatch 'LOCAL_SELECTION_BEFORE_QUERY:|QUERY_ACTIVATION_BEFORE_QUERY:') {
            try{$noticesAbsent=[TejBridgeNative]::Dialogs($ExpectedWindow).Count -eq 0}catch{}
        }
        $outcome=@{contract_version=4;provider='tej_smart_wizard';task_id=$requestDoc.task_id;
            query_attempt_id=$requestDoc.query_attempt_id;type=$requestDoc.type;smart_id=$requestDoc.smart_id;table=$requestDoc.table;
            action='download';market_data_query_submission_possible=$false;
            error_code=(Get-TejPreparationFailureCode $failureText $noticesAbsent);
            observed_at_utc=[DateTime]::UtcNow.ToString('o')}
        if($outcome.error_code -ceq 'local_list_selection_failed_before_preview' -and $null -ne $companyMembershipProof){
            $outcome.company_membership_sha256=$companyMembershipProof
        }
        # A failed UNC publication must not erase a pre-Preview negative
        # attestation. The admitted Python owner validates the exact attempt,
        # code hash, clock and scope before persisting it from Linux instead.
        $outcome.transport_contract='exact_prepreview_negative_proof_transport_v1'
        $outcome.bridge_script_sha256=(Get-FileHash -LiteralPath $PSCommandPath).Hash.ToLowerInvariant()
        [Console]::Error.WriteLine('STOCKAGENT_TEJ_UNSENT_V1:'+($outcome|ConvertTo-Json -Depth 3 -Compress))
        [TejBridgeNative]::WriteArtifact(($Output+'.outcome.json'),($outcome|ConvertTo-Json -Depth 3 -Compress))
    }
    if($requestDoc.action -eq 'download' -and -not $querySubmissionPossible -and
       $_.Exception.ToString().Contains('SOURCE_KEY_LAYOUT_BEFORE_QUERY:')) {
        $outcome=@{contract_version=4;provider='tej_smart_wizard';task_id=$requestDoc.task_id;
            type=$requestDoc.type;smart_id=$requestDoc.smart_id;table=$requestDoc.table;action='download';
            market_data_query_submission_possible=$false;error_code='source_key_layout_failed_before_preview';
            source_key_mode=$sourceKeyMode;observed_at_utc=[DateTime]::UtcNow.ToString('o')}
        [TejBridgeNative]::WriteArtifact(($Output+'.outcome.json'),($outcome|ConvertTo-Json -Depth 3 -Compress))
    }
    if($requestDoc.action -eq 'plan' -and -not $querySubmissionPossible) {
        # A metadata plan has no data Preview/Export path. Its failure can be
        # isolated only after the shared interface is independently verified.
        $outcome=@{contract_version=4;provider='tej_smart_wizard';task_id=$requestDoc.task_id;
            type=$requestDoc.type;smart_id=$requestDoc.smart_id;table=$requestDoc.table;
            action='plan';market_data_query_submission_possible=$false;
            error_code='metadata_preparation_failed_before_preview';observed_at_utc=[DateTime]::UtcNow.ToString('o')}
        [TejBridgeNative]::WriteArtifact(($Output+'.outcome.json'),($outcome|ConvertTo-Json -Depth 3 -Compress))
    }
    throw
} finally {
    # Failed preparation is real elapsed work too. Optional timing is NEVER
    # negative source evidence, submission permission or a deadline renewal.
    if(-not $flowTimings.ContainsKey('scope_preparation_seconds')){$flowTimings.scope_preparation_seconds=$scopeClock.Elapsed.TotalSeconds}
    $flowTimings.scope_stages=$scopeTimings
    Write-FlowTiming
    foreach($comObject in @($range,$sheet,$book,$excel)) {
        if($null -ne $comObject -and [Runtime.InteropServices.Marshal]::IsComObject($comObject)){[void][Runtime.InteropServices.Marshal]::ReleaseComObject($comObject)}
    }
    if($owns){$mutex.ReleaseMutex()};$mutex.Dispose()
}
