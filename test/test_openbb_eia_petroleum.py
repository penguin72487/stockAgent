from datetime import date
from io import BytesIO

import pandas as pd
import pytest

from downloader import openbb_eia_petroleum as prices


def book():
    body=BytesIO()
    with pd.ExcelWriter(body, engine='openpyxl') as writer:
        for sheet in range(1,8):
            pd.DataFrame([
                ['Back to Contents',None,None], ['Sourcekey','WTI','BRENT'],
                ['Date','WTI (Dollars per Barrel)','Brent (Dollars per Barrel)'],
                [pd.Timestamp('2020-04-20'),-36.98,25.57],
                [pd.Timestamp('2020-04-21'),8.91,None],
            ]).to_excel(writer,sheet_name='Data '+str(sheet),header=False,index=False)
    return pd.ExcelFile(BytesIO(body.getvalue())), 'a'*64


def test_official_negative_price_units_dates_and_missing_values(monkeypatch):
    monkeypatch.setattr(prices,'_workbook',lambda *a,**k:book())
    result=prices.fetch_prices(dict(category='spot_prices_crude_gas_heating',table='crude',
                                   start_date='2020-04-20',end_date='2020-04-20')).to_pylist()
    assert len(result)==2
    assert result[0]['date']==date(2020,4,20)
    assert result[0]['value']==-36.98
    assert result[0]['unit']=='Dollars per Barrel'
    assert all(r['_source_contract']==prices.CONTRACT for r in result)
    result=prices.fetch_prices(dict(category='retail_prices',table='weekly')).to_pylist()
    assert len(result)==3
    assert all(r['frequency']=='weekly' for r in result)


def test_diesel_uses_own_sheet_and_unknown_table_is_not_partial(monkeypatch):
    monkeypatch.setattr(prices,'_workbook',lambda *a,**k:book())
    result=prices.fetch_prices(dict(category='spot_prices_diesel_jet_fuel_propane',table='diesel'))
    assert result.num_rows==3
    with pytest.raises(ValueError,match='Unknown EIA'):
        prices.fetch_prices(dict(category='retail_prices',table='weekly,invalid'))


def test_error_html_cannot_be_a_valid_empty_series():
    class Response:
        def __enter__(self): return self
        def __exit__(self,*args): pass
        def read(self,_): return b'<html>blocked</html>'
    with pytest.raises(ValueError,match='not a bounded Excel'):
        prices._workbook('https://www.eia.gov/example',opener=lambda *a,**k:Response())


@pytest.mark.parametrize('code,classification',[(403,'transient'),(429,'rate'),(503,'transient')])
def test_temporary_public_file_failures_stay_resumable(code,classification):
    from urllib.error import HTTPError
    from downloader.download_openbb_archive import classify_error
    def failed(*args,**kwargs):raise HTTPError('https://www.eia.gov/public.xls',code,'temporary',{},None)
    with pytest.raises(prices.EiaWorkbookTransientError) as caught:
        prices._workbook('https://www.eia.gov/public.xls',opener=failed)
    assert classify_error(caught.value)==classification


def test_legacy_workbook_requires_unique_correct_member_and_reuses_the_shared_release(monkeypatch):
    import hashlib
    import io
    import zipfile
    import pandas as pd
    def envelope(members):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, 'w') as archive:
            for name, body in members:
                archive.writestr(name, body)
        return buf.getvalue()
    signature = bytes.fromhex('d0cf11e0a1b11ae1')
    raw1, raw2 = signature+b'first', signature+b'second'
    body = envelope([('psw01.xls',raw1),('psw02.xls',raw2)])
    calls = []
    monkeypatch.setattr(prices,'_LEGACY_ARCHIVE',None)
    monkeypatch.setattr(prices,'_download',lambda url,opener:calls.append(url) or body)
    monkeypatch.setattr(pd,'ExcelFile',lambda stream:stream.read())
    for category, raw in [('balance_sheet',raw1),('inputs_and_production',raw2)]:
        result, provenance = prices.legacy_workbook(category)
        assert result == raw and provenance['_source_archive_sha256'] == hashlib.sha256(body).hexdigest()
        assert provenance['_source_sha256'] == hashlib.sha256(raw).hexdigest()
    assert calls == [prices.LEGACY_URL]
    for bad in (b'bad',envelope([('wrong.xls',raw1)]),envelope([('psw01.xls',b'html')])):
        monkeypatch.setattr(prices,'_download',lambda *_:bad)
        with pytest.raises(ValueError):
            prices.legacy_workbook('balance_sheet',opener=object())


def test_retail_tail_keeps_calendar_months_despite_publication_lag():
    from scripts.queue_openbb_public_priority import tail_kwargs
    result=tail_kwargs({'category':'retail_prices','start_date':'2000-01-01','end_date':'2026-12-14'},'2026-12-15')
    assert result['start_date']=='2025-01-01'
