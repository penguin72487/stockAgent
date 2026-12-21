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

    public static int Main(string[] args)
    {
        try
        {
            Console.OutputEncoding = new UTF8Encoding(false);
            var json = new JavaScriptSerializer();
            if (args.Length == 0)
            {
                var request = json.Deserialize<Dictionary<string, object>>(Console.In.ReadToEnd());
                Console.WriteLine(json.Serialize(Measure((string)request["distribution"])));
                return 0;
            }
            if (args.Length != 1 || args[0] != "--session") return 2;
            var header = json.Deserialize<Dictionary<string, object>>(Console.In.ReadLine());
            if (!String.Equals((string)header["executable"],
                    System.Reflection.Assembly.GetExecutingAssembly().Location,
                    StringComparison.OrdinalIgnoreCase)) return 2;
            Console.WriteLine("stockagent-workspace-session-v1");
            Console.Out.Flush();
            string frame;
            while ((frame = Console.In.ReadLine()) != null)
            {
                if (frame.Length > 8192) return 2;
                var request = json.Deserialize<Dictionary<string, object>>(frame);
                var nonce = (string)request["nonce"];
                if (nonce == null || nonce.Length != 32 ||
                    nonce.Trim("0123456789abcdef".ToCharArray()).Length != 0) return 2;
                var value = Measure((string)request["distribution"]);
                Console.WriteLine(nonce + " " + json.Serialize(value));
                Console.Out.Flush();
            }
            return 0;
        }
        catch (Exception error)
        {
            Console.Error.WriteLine(error.GetType().Name);
            return 2;
        }
    }

    // A fresh Windows handle, registry view and volume query for every nonce.
    private static Dictionary<string, object> Measure(string distribution)
    {
            if (String.IsNullOrEmpty(distribution)) throw new InvalidDataException();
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
            return value;
    }
}
