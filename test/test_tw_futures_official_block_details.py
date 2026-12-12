from datetime import date
import json
import pytest

from stockagent.data.tw_futures_official_block_details import parse_block_detail, response_status


def test_negotiated_combination_preserves_contract_quantity_and_skips_night():
    body = ('組合式序號,日期,契約數,交易時段\n'
            '組合式序號,子序號,契約,到期月份(週別),履約價格,買/賣權,成交價格,成交數量\n'
            'C1,2017/05/16,2,一般,\nC1,1,OAF,201705,-,-,26.22,600,\n'
            'C1,2,OAF,201706,-,-,26.3,600,\n'
            'C2,2017/05/16,1,盤後,\nC2,1,TX,201706,-,-,10000,200,\n').encode('cp950')
    rows = parse_block_detail(body, 'bargain', date(2017,5,16))
    assert rows == [dict(product='OAF',contract='201705',price='26.22',quantity=600),
                    dict(product='OAF',contract='201706',price='26.3',quantity=600)]
    with pytest.raises(ValueError, match='leg count'):
        parse_block_detail(body.replace(b'C1,2017/05/16,2',b'C1,2017/05/16,3'),
                           'bargain', date(2017,5,16))


def test_explicit_empty_is_not_generic_html_or_http_success():
    exact = '<html><script>alert("查無資料");window.location.replace("dlSingleOrderView")</script></html>'.encode()
    assert response_status(exact, 'single') == 'official_explicit_empty'
    assert response_status(b'<html>timeout</html>', 'single') == 'rejected_html'


@pytest.mark.parametrize('fault', [None, 'http', 'html', 'wrong_day', 'fractional', 'wrong_session'])
def test_volume_inventory_retains_response_but_rejects_unproved_interval(tmp_path, monkeypatch, fault):
    from scripts import download_tw_futures_official_block_details as collector
    from scripts import check_acquisition_capacity
    monkeypatch.setattr(collector, 'ROOT', tmp_path)
    monkeypatch.setattr(check_acquisition_capacity, 'priority_dispatch_status', lambda *a, **k: {'state':'admitted'})
    body = '交易日期,契約,到期月份(週別),成交數量,交易時段\n2026/10/22,TX,202611,100,一般\n'
    if fault == 'html': body = '<html>timeout</html>'
    elif fault == 'wrong_day': body = body.replace('2026/10/22', '2026/09/24')
    elif fault == 'fractional': body = body.replace(',100,', ',1.5,')
    elif fault == 'wrong_session': body = body.replace('一般\n', '未知\n')
    class Response:
        status_code = 503 if fault == 'http' else 200
        url = 'https://www.taifex.com.tw/cht/3/dlProductOrderDown'
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def iter_content(self, size): yield body.encode('cp950')
    class Session:
        def post(self, url, **kwargs):
            assert kwargs['data']['queryStartDate'] == '2026/09/25'
            assert kwargs['data']['queryEndDate'] == '2026/11/13'
            return Response()
    output = tmp_path/'data_tw_index_futures/research/new-block'
    if fault:
        with pytest.raises(ValueError):
            collector.volume_inventory(date(2026,9,25), date(2026,11,13), output, session=Session())
        assert (output/'response.json').is_file() and not (output/'manifest.json').exists()
        assert next(output.glob('*.raw')).read_bytes() == body.encode('cp950')
    else:
        result = collector.volume_inventory(date(2026,9,25), date(2026,11,13), output, session=Session())
        assert result['sources'][0]['source_rows'] == 1
        assert json.loads((output/'manifest.json').read_text()) == result
        with pytest.raises(ValueError):
            collector.volume_inventory(date(2026,9,25), date(2026,11,13), output, session=Session())


def test_volume_inventory_rejects_overlap_before_source_call(tmp_path, monkeypatch):
    from scripts import download_tw_futures_official_block_details as collector
    monkeypatch.setattr(collector, 'ROOT', tmp_path)
    base = tmp_path/'old.json'
    base.write_text(json.dumps({'source':'taifex_official_block_volume_inventory_v1',
        'sources':[{'source_first_date':'2026-01-01','source_last_date':'2026-09-24'}]}))
    class Session:
        def post(self, *args, **kwargs): pytest.fail('overlapping interval submitted to provider')
    with pytest.raises(ValueError, match='intervals'):
        collector.volume_inventory(date(2026,9,24), date(2026,11,13),
            tmp_path/'data_tw_index_futures/research/new-block', base=base, session=Session())
