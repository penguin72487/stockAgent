// Read-only equivalent of workspace_volume.native_identity's PowerShell probe.
// Compile once; retain the same GUID, HKCU registration and DriveInfo checks.
using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using System.Web.Script.Serialization;
using Microsoft.Win32;

public static class StockAgentWorkspaceIdentityProbe
{
    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern bool GetVolumeNameForVolumeMountPoint(
        string path, StringBuilder name, uint length);

    public static int Main()
    {
        try
        {
            Console.OutputEncoding = new UTF8Encoding(false);
            var json = new JavaScriptSerializer();
            var request = json.Deserialize<Dictionary<string, object>>(Console.In.ReadToEnd());
            var distribution = (string)request["distribution"];
            var guid = new StringBuilder(128);
            if (!GetVolumeNameForVolumeMountPoint("E:\\", guid, 128))
                throw new IOException("E volume GUID unavailable");
            Dictionary<string, object> registration = null;
            int matches = 0;
            using (var root = Registry.CurrentUser.OpenSubKey(
                @"Software\Microsoft\Windows\CurrentVersion\Lxss", false))
            {
                if (root != null)
                    foreach (var name in root.GetSubKeyNames())
                        using (var key = root.OpenSubKey(name, false))
                        {
                            if (key == null || !String.Equals(
                                key.GetValue("DistributionName") as string, distribution,
                                StringComparison.OrdinalIgnoreCase)) continue;
                            matches++;
                            registration = new Dictionary<string, object> {
                                {"base_path", key.GetValue("BasePath")},
                                {"version", Convert.ToInt32(key.GetValue("Version"))}
                            };
                        }
            }
            if (matches > 1) throw new IOException("duplicate distribution registration");
            var drive = new DriveInfo("E:\\");
            var value = new Dictionary<string, object> {
                {"volume_id", guid.ToString()}, {"filesystem", drive.DriveFormat},
                {"free_bytes", drive.AvailableFreeSpace}, {"size_bytes", drive.TotalSize},
                {"registration", registration}
            };
            Console.WriteLine(json.Serialize(value));
            return 0;
        }
        catch (Exception error)
        {
            // Neither registry values nor request text enter diagnostic output.
            Console.Error.WriteLine(error.GetType().Name);
            return 2;
        }
    }
}
