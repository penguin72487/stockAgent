"""Public research sources. No brokerage accounts, paid data or order endpoints."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
import hashlib
import re
from time import monotonic, sleep
from unicodedata import normalize
from urllib.parse import quote, unquote, urlsplit

from bs4 import BeautifulSoup
import requests

FOI = "https://ods.foi.org.tw/"
JDG = "https://data.judicial.gov.tw/jdg/api/"
FORM = "Foi$cph_content$"
PRODUCTS = "台指+臺指+小台+小臺+大台+大臺+台股指數+臺股指數+加權股價指數+TXO+MTX+FITX+TMF"
CLOSES = "代為沖銷+代沖銷+強制平倉+強制沖銷+代為平倉+強制代沖銷"
FOI_ID = re.compile(r"[0-9]{10,12}")
JID = re.compile(r"[A-Z]{3,5},[0-9]{1,3},[\w\u3400-\u9fff]{1,22},[0-9]{1,9},[0-9]{8},[0-9]{1,3}")
PRODUCT = re.compile(r"[臺台]指|[大小微][台臺]|[臺台](?:股|灣)(?:加權)?(?:股價)?指數|加權股價指數|FITX|FIMTX|TXO|MTX|微型臺指",re.I)
FORCED = re.compile(r"代.{0,3}(?:沖銷|沖消|平倉)|強制.{0,4}(?:沖銷|平倉)|斷頭|砍倉|強平")


def digest(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def compact(value: str) -> str:
    return "".join(normalize("NFKC",value).split())


def roc(y: str, m: str, d: str) -> date:
    return date(int(y)+1911,int(m),int(d))


def checked_id(source, identity):
    if not isinstance(identity,str) or not (FOI_ID if source=="foi" else JID).fullmatch(identity):
        raise ValueError("invalid official document identity")
    return identity


def link(source, identity):
    identity=checked_id(source,identity)
    if source=="foi": return FOI+"download.aspx?article="+identity
    return "https://judgment.judicial.gov.tw/FJUD/printData.aspx?id="+quote(identity,safe=",")


@dataclass(frozen=True)
class Listing:
    source: str
    identity: str
    title: str
    decision: str

    @property
    def key(self):
        return self.source+":"+self.identity

    @property
    def signature(self):
        return digest(self.title+"|"+self.decision)


def foi_form(soup):
    form=soup.select_one("form")
    if not form or not form.select_one("input[name=__VIEWSTATE]"): raise ValueError("FOI search form changed")
    fields={}
    for item in form.select("input[name],select[name]"):
        name=item["name"]
        if item.has_attr("disabled"):continue
        if item.name=="select":
            option=item.select_one("option[selected]") or item.select_one("option")
            if option:
                # The two rendered controls are renamed on DOM ready by this form.
                fields[(FORM+name) if name in ("ddlTypeID","ddlOrderBy") else name]=option.get("value",option.get_text(strip=True))
        elif item.get("type","").lower() not in {"button","submit","image","radio","checkbox","reset"}:
            fields[name]=item.get("value","")
    return fields


def foi_release(soup):
    text=compact(soup.get_text())
    m=re.search(r"資料更新日期:民國(\d+)年(\d+)月(\d+)日",text)
    if not m:raise ValueError("FOI published edition missing")
    return roc(*m.groups()).isoformat()


def foi_results(soup,lo,hi):
    count=soup.select_one("input[name$=HFRecordCount]")
    if count is None or not str(count.get("value","")).isdigit(): raise ValueError("FOI result count missing")
    result={}
    for a in soup.select("a[href*='download.aspx?article=']"):
        ref=re.fullmatch(r"(?:\./)?download\.aspx\?article=([0-9]{10,12})",a["href"].strip())
        title=compact(a.get_text())
        cells=a.find_parent("tr").find_all("td",recursive=False)
        if not ref or not re.fullmatch(r"\d+年評字第\d+號",title) or len(cells)<4:
            raise ValueError("FOI result row changed")
        d=re.fullmatch(r"(\d{2,3})[.](\d{1,2})[.](\d{1,2})",compact(cells[3].get_text()))
        if not d:raise ValueError("FOI decision date missing")
        day=roc(*d.groups())
        if not lo<=day<=hi:raise ValueError("FOI date predicate not applied")
        entry=Listing("foi",ref[1],title,day.isoformat())
        if entry.key in result: raise ValueError("duplicate FOI result")
        result[entry.key]=entry
    return int(count["value"]),result


class Sources:
    def __init__(self, pace=.45):
        self.http=requests.Session()
        self.http.headers["User-Agent"]="StockAgent private research source checker/1.0"
        self.pace=pace
        self.next_request=0.
        self.requests=0

    def request(self, method, url, *, limit=12_000_000, **kwargs):
        sleep(max(0,self.next_request-monotonic()))
        self.next_request=monotonic()+self.pace
        self.requests+=1
        with self.http.request(method,url,timeout=(5,18),stream=True,allow_redirects=False,**kwargs) as r:
            if r.status_code in (304,404,410): return r.status_code,r.headers,b""
            if r.status_code!=200: raise ValueError(f"upstream HTTP {r.status_code}")
            buf=bytearray()
            for chunk in r.iter_content(65536):
                buf.extend(chunk)
                if len(buf)>limit:raise ValueError("upstream document too large")
            return r.status_code,r.headers,bytes(buf)

    def landing(self):
        # Retry only the idempotent edition probe. A temporary connection
        # failure here would otherwise defer the entire index until tomorrow.
        try:
            code,_,data=self.request("GET",FOI,limit=1_000_000)
        except requests.exceptions.ConnectTimeout:
            sleep(1)
            code,_,data=self.request("GET",FOI,limit=1_000_000)
        if code!=200:raise ValueError("FOI landing unavailable")
        soup=BeautifulSoup(data,"html.parser")
        return foi_release(soup),foi_form(soup)

    def foi_catalog(self, form, today):
        """Split a 100-result truncated search on disjoint decision dates."""
        result={}; windows=[]
        def window(kind,lo,hi):
            f=form.copy()
            f.update({FORM+"btn_submit":"送出查詢",FORM+"ddl_page":"100",FORM+"hSort":"1",
                      FORM+"sdate":"起始評議決定日期",FORM+"edate":"結束評議決定日期"})
            if kind=="broker":f.update({FORM+"ddlVerticals":"L01", FORM+"ddlSubVerticals":"002"})
            else:f[FORM+"txt_Content"]=PRODUCTS if kind=="product" else CLOSES
            for key,day in (("S",lo),("E",hi)):
                for field,n in (("year",day.year-1911),("month",day.month),("day",day.day)):
                    f[FORM+"txt_"+key+field]=str(n)
            code,_,body=self.request("POST",FOI,data=f,limit=3_000_000)
            if code!=200:raise ValueError("FOI catalog unavailable")
            count,items=foi_results(BeautifulSoup(body,"html.parser"),lo,hi)
            if count>=100:
                if lo==hi:raise ValueError("FOI single-day result cap reached")
                mid=lo+(hi-lo)//2
                window(kind,lo,mid);window(kind,mid+timedelta(days=1),hi)
            else:
                if len(items)!=count:raise ValueError("FOI catalog incomplete")
                windows.append((kind,lo.isoformat(),hi.isoformat(),count))
                for k,v in items.items():
                    if k in result and result[k]!=v:raise ValueError("inconsistent FOI listing")
                    result[k]=v
        for kind in ("product","forced","broker"):
            window(kind,date(2012,1,1),today)
        return result,windows

    def api(self, name, data):
        import json
        code,_,body=self.request("POST",JDG+name,json=data,limit=8_000_000)
        if code!=200:raise ValueError("Judicial API unavailable")
        return json.loads(body)

    def judicial_pdf(self,doc):
        identity=checked_id("judicial",doc["JID"])
        url=doc["JFULLX"].get("JFULLPDF","")
        u=urlsplit(url);court,rest=identity.split(",",1)
        if (u.scheme!="https" or u.netloc!="data.judicial.gov.tw" or u.query or u.fragment
                or unquote(u.path)!=f"/jdg/api/JDocFile/{court}/{rest}.pdf"):
            raise ValueError("unexpected judicial PDF identity")
        return self._pdf(url,{})

    def pdf(self,entry,validators=None):
        import pymupdf
        if entry.source=="foi":url=link("foi",entry.identity)
        else:
            checked_id("judicial",entry.identity)
            court,rest=entry.identity.split(",",1)
            url="https://data.judicial.gov.tw/opendl/JDocFile/"+court+"/"+quote(rest,safe=",")+".pdf"
        return self._pdf(url,validators or {})

    def _pdf(self,url,validators):
        import pymupdf
        code,headers,body=self.request("GET",url,headers=validators)
        if code!=200:return code,headers,None
        if not body.startswith(b"%PDF"):raise ValueError("official response is not a PDF")
        with pymupdf.open(stream=body,filetype="pdf") as doc:
            if len(doc)>350:raise ValueError("document page bound")
            contents=compact("".join(p.get_text() for p in doc))
        if len(contents)<100:raise ValueError("document has no verifiable text")
        return code,headers,contents
