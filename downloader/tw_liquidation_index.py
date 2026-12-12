"""Incremental private document index; only a sanitized projection is served."""
from __future__ import annotations

from collections import Counter
from datetime import date, datetime, timedelta
import json
from pathlib import Path
import re
import sqlite3
import hashlib
import hmac
import os
from zoneinfo import ZoneInfo

from downloader.artifact_io import atomic_write_json
from downloader.tw_liquidation_sources import (
    FORCED, PRODUCT, Listing, Sources, checked_id, compact, digest, link,
)

TZ = ZoneInfo("Asia/Taipei")
SOURCE_CONTRACT = "free_forced_closes_v1"
INDEX_CONTRACT = "tw_liquidation_events_v1"
ROOT = Path("artifacts/data_quality/tw_liquidation_index")
RULES = Path("configs/tw_liquidation_reviews.json")
REMOVED = "查無資料，本裁判可能未公開或已從系統移除，若您曾經下載過本裁判，亦請您將其移除！謝謝！"


class Store:
    def __init__(self, root: Path):
        self.root=root
        root.mkdir(parents=True,exist_ok=True,mode=0o700)
        self.db=sqlite3.connect(root/"documents.sqlite3",timeout=10)
        self.db.row_factory=sqlite3.Row
        self.db.executescript("""
          PRAGMA journal_mode=WAL;
          CREATE TABLE IF NOT EXISTS docs(
            key TEXT PRIMARY KEY, source TEXT NOT NULL, identity TEXT NOT NULL,
            title TEXT NOT NULL, decision TEXT NOT NULL, sig TEXT NOT NULL,
            sha TEXT NOT NULL DEFAULT '', relevant INTEGER NOT NULL DEFAULT 0,
            state TEXT NOT NULL DEFAULT 'queued', etag TEXT, modified TEXT,
            observed TEXT, error TEXT, retired INTEGER NOT NULL DEFAULT 0
          );
          CREATE TABLE IF NOT EXISTS jobs(
            key TEXT PRIMARY KEY, edition TEXT NOT NULL, priority INTEGER NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0, last_try TEXT NOT NULL DEFAULT ''
          );
          CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS suggestions(key TEXT PRIMARY KEY, value TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS days(day TEXT PRIMARY KEY, fence TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS tombstones(id TEXT PRIMARY KEY);
        """)

    def get(self,k,default=None):
        r=self.db.execute("select value from meta where key=?",(k,)).fetchone()
        return json.loads(r[0]) if r else default

    def put(self,k,v):
        self.db.execute("insert or replace into meta values (?,?)",(k,json.dumps(v,ensure_ascii=False)))

    def queue(self,entry,edition,priority=2):
        k=entry.key
        self.db.execute("""insert into docs(key,source,identity,title,decision,sig) values(?,?,?,?,?,?)
           on conflict(key) do update set title=case when docs.source='judicial' then docs.title else excluded.title end,
           decision=excluded.decision,sig=excluded.sig""",
           (k,entry.source,entry.identity,entry.title,entry.decision,entry.signature))
        self.db.execute("""insert into jobs(key,edition,priority) values(?,?,?)
           on conflict(key) do update set edition=excluded.edition,priority=min(priority,excluded.priority)""",
           (k,edition,priority))

    def withdraw(self,key,at):
        if self.db.execute("select 1 from docs where key=? and retired=1",(key,)).fetchone():
            self.db.execute("delete from jobs where key=?",(key,))
            return
        self.put("generation",self.get("generation",0)+1)
        self.db.execute("""update docs set state='withdrawn',retired=1,sha='',relevant=0,observed=?,
                         etag=null,modified=null,error=null where key=?""",(at,key))
        self.db.execute("delete from suggestions where key=?",(key,))
        self.db.execute("delete from jobs where key=?",(key,))

    def foi(self,source,now):
        today=now.date(); edition,form=source.landing()
        fence=SOURCE_CONTRACT+":"+edition
        before=self.get("foi_edition")
        if before==fence:
            return {"status":"checked","edition":edition,"catalog_changed":False}
        listings, windows=source.foi_catalog(form,today)
        # Do not replace a valid catalog with a false-empty/error response.
        if not listings or "foi:1040014731" not in listings and not before:
            raise ValueError("FOI catalog lacks known control on bootstrap")
        after,_=source.landing()
        if after!=edition:raise ValueError("FOI publication changed during enumeration")
        previous=set(self.get("foi_catalog",[]))
        with self.db:
            for key,entry in listings.items():
                old=self.db.execute("select sig,sha from docs where key=?",(key,)).fetchone()
                # No per-file revision ID: conditional revalidation is necessary
                # once per changed official edition, even for unchanged titles.
                self.queue(entry,fence,0 if not old or entry.signature!=old["sig"] else 3)
            for key in previous-set(listings):
                r=self.db.execute("select * from docs where key=?",(key,)).fetchone()
                if r:self.queue(Listing("foi",r["identity"],r["title"],r["decision"]),"delisted:"+fence,0)
            self.put("foi_catalog",sorted(listings));self.put("foi_edition",fence)
            self.put("foi_windows",windows)
        return {"status":"checked","edition":edition,"catalog_changed":True,"listed":len(listings)}

    def jobs(self,source,limit):
        return self.db.execute("""select d.*,j.edition from jobs j join docs d using(key)
            where d.source=? order by priority,attempts,last_try,d.key limit ?""",(source,limit)).fetchall()

    def apply_doc(self,row,contents,headers,now,stats,inspect=None):
        sha=digest(contents)
        if sha==row["sha"] and not row["retired"]:
            stats["unchanged_content"]+=1
        else:
            self.put("generation",self.get("generation",0)+1)
            relevant=bool(PRODUCT.search(contents) and FORCED.search(contents))
            state="needs_review" if relevant else "out_of_scope"
            self.db.execute("""update docs set sha=?,relevant=?,state=?,retired=0,observed=? where key=?""",
                            (sha,int(relevant),state,now.isoformat(),row["key"]))
            self.db.execute("delete from suggestions where key=?",(row["key"],))
            if relevant and inspect:inspect(row,contents)
            if relevant:
                proposal=explicit_proposal(contents,row)
                if proposal:self.db.execute("insert into suggestions values(?,?)",
                                             (row["key"],json.dumps(proposal,ensure_ascii=False)))
            stats["changed_documents"]+=1
        self.db.execute("""update docs set error=null,etag=?,modified=? where key=?""",
                        (headers.get("ETag"),headers.get("Last-Modified"),row["key"]))
        self.db.execute("delete from jobs where key=?",(row["key"],))

    def read_jobs(self,source,kind,now,limit,*,token=None,inspect=None,clock=lambda:datetime.now(TZ)):
        stats=Counter()
        for row in self.jobs(kind,limit):
            if token and not 0<=clock().astimezone(TZ).hour<6: break
            try:
                with self.db:
                    if token:
                        doc=source.api("JDoc",{"token":token,"j":row["identity"]})
                        if isinstance(doc,dict) and compact(str(doc.get("error",""))).rstrip("!。")==compact(REMOVED).rstrip("!。"):
                            self.withdraw(row["key"],now.isoformat());stats["withdrawn"]+=1;continue
                        if not isinstance(doc,dict) or doc.get("JID")!=row["identity"]: raise ValueError("unverified JDoc identity")
                        full=doc.get("JFULLX") or {}
                        if full.get("JFULLTYPE")=="text" and isinstance(full.get("JFULLCONTENT"),str):
                            contents=compact(full["JFULLCONTENT"]);headers={};code=200
                        elif not full and isinstance(doc.get("JFULL"),str):
                            contents=compact(doc["JFULL"]);headers={};code=200
                        elif full.get("JFULLTYPE")=="file":code,headers,contents=source.judicial_pdf(doc)
                        else:
                            raise ValueError("unrecognized JDoc full-text schema")
                    else:
                        validators={}
                        if row["sha"] and row["etag"]:validators["If-None-Match"]=row["etag"]
                        if row["sha"] and row["modified"]:validators["If-Modified-Since"]=row["modified"]
                        code,headers,contents=source.pdf(Listing(kind,row["identity"],row["title"],row["decision"]),validators)
                    if code==304 and row["sha"] and not row["retired"]:
                        self.db.execute("update docs set error=null where key=?",(row["key"],))
                        self.db.execute("delete from jobs where key=?",(row["key"],));stats["not_modified"]+=1
                    elif not token and (code==410 or code==404 and row["edition"].startswith("delisted:")):
                        self.withdraw(row["key"],now.isoformat());stats["withdrawn"]+=1
                    elif code==200 and contents and len(contents)>=60:self.apply_doc(row,contents,headers,now,stats,inspect)
                    else:raise ValueError("unverified upstream content")
            except (ValueError,OSError,RuntimeError,KeyError,TypeError) as exc:
                # A transport error is not source withdrawal or successful completion.
                with self.db:
                    self.db.execute("update jobs set attempts=attempts+1,last_try=? where key=?",(now.isoformat(),row["key"]))
                    self.db.execute("update docs set error=? where key=?",(type(exc).__name__,row["key"]))
                stats["errors"]+=1
        return dict(stats)

    def judicial(self,source,now,credentials,*,limit=12000,clock=lambda:datetime.now(TZ)):
        """Separate list receipt and detail work; a repeated dated JID is a correction."""
        user,password,config_stamp=credentials
        if not user or not password:return {"status":"waiting_credentials"}
        if self.get("jdg_rejected_stamp")==config_stamp:return {"status":"credentials_rejected"}
        if now.astimezone(TZ).hour>=6:return {"status":"waiting_window"}
        auth=source.api("Auth",{"user":user,"password":password})
        token=auth.get("token") if isinstance(auth,dict) else None
        if not isinstance(token,str) or not token:
            if isinstance(auth,dict) and auth.get("error")=="驗證失敗":
                with self.db:self.put("jdg_rejected_stamp",config_stamp)
                return {"status":"credentials_rejected"}
            raise ValueError("invalid JList authorization response")
        payload=source.api("JList",{"token":token})
        if not isinstance(payload,list) or not payload:raise ValueError("missing dated JList receipt")
        dated={}; today=now.astimezone(TZ).date()
        for batch in payload:
            day=date.fromisoformat(batch.get("date",batch.get("DATE","")))
            ids=batch.get("list",batch.get("LIST"))
            if day>today or not isinstance(ids,list) or day in dated:raise ValueError("bad JList batch")
            dated[day]=sorted({checked_id("judicial",i) for i in ids})
        if today-timedelta(days=7) not in dated:raise ValueError("expected seven-day-lag receipt is missing")
        with self.db:
            for day,ids in dated.items():
                stamp=day.isoformat();fence=digest("\n".join(ids))
                old=self.db.execute("select fence from days where day=?",(stamp,)).fetchone()
                if old and old[0]==fence:continue
                for i in ids:
                    if self.db.execute("select 1 from tombstones where id=?",(i,)).fetchone(): continue
                    court,year,series,number,decision,_=i.split(",")
                    known=self.db.execute("select relevant from docs where key=?",("judicial:"+i,)).fetchone()
                    self.queue(Listing("judicial",i,f"{court} {year} 年度{series}字第 {number} 號",
                                       date.fromisoformat(decision).isoformat()),stamp,0 if known else 2)
                self.db.execute("insert or replace into days values(?,?)",(stamp,fence))
            self.put("jdg_latest_list",max(dated).isoformat())
        counts=self.read_jobs(source,"judicial",now,limit,token=token,clock=clock)
        pending=self.db.execute("select count(*) from jobs join docs using(key) where source='judicial'").fetchone()[0]
        return {"status":"catching_up" if pending else "checked","days":[d.isoformat() for d in sorted(dated)],
                "pending":pending,"work":counts}

    def credentials(self,user,password):
        """No token, account, reversible credential or public fingerprint on disk."""
        with self.db:
            pepper=self.get("auth_hmac_key")
            if not pepper:
                pepper=os.urandom(32).hex()
                self.put("auth_hmac_key",pepper)
        raw=json.dumps([user,password],ensure_ascii=False).encode()
        return user,password,hmac.new(bytes.fromhex(pepper),raw,hashlib.sha256).hexdigest()


def explicit_proposal(text,row):
    """One documented FOI grammar, never a guess from a headline or allegation.

    Only a dated, whole identified TX option position with an uncontested opening
    side and a separately stated forced execution price qualifies. Other forms
    remain for review. No full text or personal/account identifiers leave here.
    """
    if row["source"]!="foi":return None
    agreement=re.search(r"四、(?:兩造|雙方)不爭執(?:之)?(?:事實|事項):(.+?)。?五、",text)
    if not agreement:return None
    agreed=agreement[1]
    entry=re.findall(r"市價委託(買進|賣出)「(TX[1-5])(\d{3,6})(PUT|CALL)」(\d{1,6})口",agreed)
    closed=re.findall(r"(\d{2,3})年(\d{1,2})月(\d{1,2})日(上午|下午)(\d{1,2})時(\d{1,2})分(\d{1,2})秒時,"
            r"相對人執行「(TX[1-5])(\d{3,6})(PUT|CALL)」(\d{1,6})口代為沖銷作業,沖銷結果成交價位為(\d+(?:\.\d+)?)點",agreed)
    if len(entry)!=1 or len(closed)!=1:return None
    y,m,d,half,h,minute,sec,series,strike,right,qty,price=closed[0]
    side=entry[0][0]
    if tuple(entry[0][1:])!=(series,strike,right,qty) or not int(qty) or float(price)<=0:return None
    hour=int(h)
    if not 1<=hour<=12:return None
    try:t=datetime(int(y)+1911,int(m),int(d),hour%12+(12 if half=="下午" else 0),int(minute),int(sec),tzinfo=TZ)
    except ValueError:return None
    if t.date().isoformat()>row["decision"]:return None
    position=("賣權" if right=="PUT" else "買權")+("多單（賣出）" if side=="買進" else "空單（買回）")
    return {"grammar":"foi_uncontested_week_option_v1","date":t.date().isoformat(),
            "clock":t.strftime("%H:%M:%S"),"series":series,"strike":int(strike),
            "product":"TXO 臺指選擇權","quantity":int(qty),"position":position,"price":float(price)}
