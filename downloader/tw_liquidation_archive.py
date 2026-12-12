"""Official member monthly court files; stream one month, persist only IDs and digests."""
from collections import Counter
from contextlib import closing
import csv
from datetime import date
import io
import json
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile

from downloader.tw_liquidation_sources import Listing, checked_id, compact, digest

PORTAL = "https://opendata.judicial.gov.tw"
MAX_FILE = 512 * 1024**2


def catalog(payload):
    months, deletion = {}, None
    for item in payload:
        for f in item["filesets"]:
            ident = f["fileSetId"]
            if type(ident) is not int or ident <= 0:
                raise ValueError("invalid court file id")
            fmt, desc = f["resourceFormat"].upper(), f["resourceDescription"]
            if fmt == "CSV" and desc == "Delete-Infor":
                if deletion: raise ValueError("ambiguous withdrawal owner")
                deletion = ident
            elif fmt == "RAR":
                match = re.fullmatch(r"(\d{4}(?:0[1-9]|1[0-2]))(?:--\((\d{8})Update\))?", desc)
                if not match or match[1] in months: raise ValueError("unexpected court archive catalog")
                months[match[1]] = (ident, match[2] or desc)
    if not months or not deletion: raise ValueError("incomplete court archive catalog")
    return months, deletion


def withdrawn_ids(raw):
    # Accept only complete, unique official document identities; never infer a withdrawal
    # from a row count, date, missing month, failed download or an unknown CSV format.
    try: text = raw.decode("utf-8-sig")
    except UnicodeDecodeError: text = raw.decode("cp950")
    rows = csv.reader(io.StringIO(text))
    header = [c.strip().lower() for c in next(rows, [])]
    columns = [j for j,c in enumerate(header) if c in {"jid","裁判書識別碼","裁判書id"}]
    if len(columns)!=1: raise ValueError("unrecognized withdrawal header")
    result = set()
    for row in rows:
        if not any(c.strip() for c in row): continue
        if len(row)!=len(header): raise ValueError("unrecognized withdrawal row")
        result.add(checked_id("judicial",row[columns[0]].strip()))
    return result


def documents(stream):
    """No archive path is ever extracted to the filesystem."""
    total = 0
    with tarfile.open(fileobj=stream,mode="r|") as tar:
        for member in tar:
            if not member.isfile() or not member.name.lower().endswith(".json"): continue
            if not 0 < member.size <= 12_000_000: raise ValueError("invalid court JSON member size")
            total += member.size
            if total > 4*1024**3: raise ValueError("court expansion bound")
            with closing(tar.extractfile(member)) as f: record = json.load(f)
            identity = checked_id("judicial",record["JID"])
            body = record.get("JFULL")
            if not isinstance(body,str) or len(body)<60: raise ValueError("unverified monthly judgment")
            yield identity, compact(body)


def import_month(store, stream, month, stamp, now):
    stats = Counter()
    with store.db:
        for identity, text in documents(stream):
            source_hash=digest(text)
            if store.db.execute("select 1 from tombstones where id=?",(identity,)).fetchone(): continue
            old=store.db.execute("select sha from archive_members where id=?",(identity,)).fetchone()
            if old and old[0]==source_hash:
                stats["unchanged"]+=1
                continue
            court,year,series,number,day,_=identity.split(",")
            e=Listing("judicial",identity,f"{court} {year} 年度{series}字第 {number} 號",date.fromisoformat(day).isoformat())
            prior=store.db.execute("select * from docs where key=?",(e.key,)).fetchone()
            # Monthly JFULL and typeset PDFs have different normalized hashes. A finding
            # already admitted from the newer individual source must be rechecked there.
            if prior and (prior["retired"] or prior["sha"]) and (not old or prior["sha"]!=old[0]):
                if not prior["retired"]:
                    store.queue(e,"archive_individual_check:"+stamp,0)
            else:
                store.queue(e,"archive:"+stamp)
                row=store.db.execute("select * from docs where key=?",(e.key,)).fetchone()
                store.apply_doc(row,text,{},now,stats)
            store.db.execute("insert or replace into archive_members values(?,?)",(identity,source_hash))
            stats["members"]+=1
        if not stats:raise ValueError("empty/unrecognized monthly court file")
    return dict(stats)


def archive_pass(store, source, now, credentials, month_limit=1):
    store.db.executescript("""
        create table if not exists archive_members (id text primary key, sha text not null);
    """)
    code,_,body=source.request("GET",PORTAL+"/data/api/rest/categories/051/resources",limit=3_000_000)
    if code!=200:raise ValueError("court catalog unavailable")
    months,deletion=catalog(json.loads(body))
    done=store.get("court_months",{})
    todo=sorted((k for k,(_,v) in months.items() if done.get(k)!=v),reverse=True)
    info={"listed_months":len(months),"first":min(months),"last":max(months),"months_pending":len(todo)}
    user,password,stamp=credentials
    if not user or not password:return dict(info,status="waiting_credentials")
    if store.get("jdg_rejected_stamp")==stamp:return dict(info,status="credentials_rejected")
    with source.http.post(PORTAL+"/api/MemberTokens",json={"memberAccount":user,"pwd":password},
                          timeout=(5,12),allow_redirects=False) as response:
        if response.status_code==400 and response.json().get("message")=="帳號或密碼錯誤!":
            with store.db:store.put("jdg_rejected_stamp",stamp)
            return dict(info,status="credentials_rejected")
        response.raise_for_status();token=response.json()["token"]
    if not isinstance(token,str) or not token: raise ValueError("invalid court membership response")
    headers={"Authorization":"Bearer "+token}
    url=PORTAL+"/api/FilesetLists/{}/file"
    deletion_headers=dict(headers)
    old_deletion=store.get("court_removal_receipt",{})
    if old_deletion.get("id")==deletion:
        if old_deletion.get("etag"): deletion_headers["If-None-Match"]=old_deletion["etag"]
        if old_deletion.get("modified"): deletion_headers["If-Modified-Since"]=old_deletion["modified"]
    code,h,raw=source.request("GET",url.format(deletion),headers=deletion_headers,limit=20_000_000)
    if code==200:
        ids=withdrawn_ids(raw)
        with store.db:
            for i in ids:
                if store.db.execute("insert or ignore into tombstones values(?)",(i,)).rowcount:
                    store.withdraw("judicial:"+i,now.isoformat())
            store.put("court_removal_receipt",{"id":deletion,"etag":h.get("ETag"),"modified":h.get("Last-Modified")})
    elif code!=304 or not old_deletion:raise ValueError("withdrawal file not verified")
    for month in todo[:month_limit]:
        ident,version=months[month]
        scratch=Path("/dev/shm")
        if shutil.disk_usage(scratch).free < MAX_FILE+256*1024**2:
            return dict(info,status="waiting_capacity")
        with tempfile.TemporaryFile(dir=scratch) as tmp:
            with source.http.get(url.format(ident),headers=headers,timeout=(5,25),stream=True,allow_redirects=False) as r:
                if r.status_code!=200:raise ValueError("monthly court download unavailable")
                for chunk in r.iter_content(256*1024):
                    if tmp.tell()+len(chunk)>MAX_FILE:raise ValueError("monthly court download bound")
                    tmp.write(chunk)
            tmp.seek(0)
            if tmp.read(6)!=b"Rar!\x1a\x07":raise ValueError("unexpected monthly archive")
            tmp.seek(0)
            with subprocess.Popen(["bsdtar","-cf","-","--format","pax",f"@/proc/self/fd/{tmp.fileno()}"],
                    stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,pass_fds=(tmp.fileno(),)) as proc:
                try:import_month(store,proc.stdout,month,version,now)
                finally:proc.stdout.close()
                if proc.wait(timeout=20):raise ValueError("incomplete court archive stream")
        done[month]=version
        with store.db:store.put("court_months",done)
        info["months_pending"]-=1
    return dict(info,status="catching_up" if info["months_pending"] else "checked")
