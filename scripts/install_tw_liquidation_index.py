"""Install only the private legal-evidence reader's source timer; no trading unit operations."""
from pathlib import Path
import os
import subprocess
import sys
from tempfile import TemporaryDirectory

REPO=Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:sys.path.insert(0,str(REPO))
from downloader.artifact_io import atomic_write_text
from downloader.tw_liquidation_index import ROOT

UNIT="stockagent-tw-liquidation-index"


def main():
    if os.geteuid()!=0:raise PermissionError("install requires system service owner")
    (REPO/ROOT).mkdir(mode=0o700,parents=True,exist_ok=True)
    targets={}
    with TemporaryDirectory(prefix="stockagent-judicial-unit-") as tmp:
        for ext in ("service","timer"):
            name=UNIT+"."+ext
            content=(REPO/"deploy/systemd"/(name+".in")).read_text().replace("__REPO_ROOT__",str(REPO))
            dest=Path("/etc/systemd/system")/name
            marker="scripts/refresh_tw_liquidation_index.py" if ext=="service" else "Unit="+UNIT+".service"
            if dest.is_symlink() or dest.exists() and marker not in dest.read_text():
                raise ValueError("existing unit has another owner")
            atomic_write_text(Path(tmp)/name,content,mode=0o644)
            targets[dest]=content
        subprocess.run(["systemd-analyze","verify",*[str(Path(tmp)/t.name) for t in targets]],check=True)
    for path,content in targets.items():
        if not path.exists() or path.read_text()!=content:atomic_write_text(path,content,mode=0o644,durable=True)
    subprocess.run(["systemctl","daemon-reload"],check=True)
    subprocess.run(["systemctl","enable","--now",UNIT+".timer"],check=True)
    subprocess.run(["systemctl","is-active","--quiet",UNIT+".timer"],check=True)


if __name__=="__main__":main()
