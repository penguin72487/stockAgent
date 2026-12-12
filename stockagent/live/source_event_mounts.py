"""Compare only filesystem bindings capable of changing an enrolled source."""
import hashlib
from pathlib import Path
import re


def read_mounts():return Path('/proc/self/mountinfo').read_text()
def _unescape(value):return re.sub(r'\\([0-7]{3})',lambda m:chr(int(m[1],8)),value)


def bindings(text,scopes):
    scopes=tuple(str(p).rstrip('/') or '/' for p in scopes);result=[]
    for line in text.splitlines():
        left,right=line.split(' - ',1);fields=left.split();tail=right.split()
        mount=_unescape(fields[4])
        if any(mount==p or p.startswith(mount.rstrip('/')+'/') or mount.startswith(p.rstrip('/')+'/') for p in scopes):
            # Propagation IDs/options and mount IDs do not change the visible
            # file tree. Device/root/source and nested shadowing bindings do.
            result.append((mount,fields[2],_unescape(fields[3]),tail[0],_unescape(tail[1])))
    return sorted(result)


class MountGuard:
    def __init__(self):self.raw=read_mounts();self.digest=hashlib.sha256(self.raw.encode()).digest()
    def check(self,scopes):
        current=read_mounts();digest=hashlib.sha256(current.encode()).digest()
        if digest==self.digest:return
        roots=tuple(scopes())
        if bindings(self.raw,roots)!=bindings(current,roots):
            raise ValueError('source mount topology changed; explicit affected-root reconciliation required')
        self.raw,self.digest=current,digest
