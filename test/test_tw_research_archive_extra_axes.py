from datetime import date, datetime, timezone

import pytest

from stockagent.live.tw_research_archive_extra_axes import (
    additional_time_columns,
    additional_observation,
)


def obs(dataset, col, value):
    return additional_observation({col: value}, (col,), dataset=dataset)


def bounds(t):
    return date.fromordinal(t[0]).isoformat(), date.fromordinal(t[1]).isoformat(), t[3]


@pytest.mark.parametrize(("ds","col","value","expected"), (
    ("tej:desktop:05348ba9758e731cc2414883", "YYYYMM", "2026/06/30", ("2026-06-01","2026-06-30","month")),
    ("tej:desktop:058bad", "YYYYMM", "2026/06/30", None),
    ("tej:desktop:00061bb1b0930d44adb6781c", "Data YYMM", "2024/02/27", ("2024-02-01","2024-02-29","month")),
    ("tej:desktop:4037962f9600342f05862f8f", "FS_YM", "2026/06/30", ("2026-06-01","2026-06-30","month")),
    ("tej:desktop:1ce85fe88146178ef66bed68", "YYMM", "2026/10/30", ("2026-10-01","2026-10-31","month")),
    # Two actual different daily observations; not a universal month header.
    ("tej:desktop:4b9bc46bbe4025593d9d85e4", "YYMM", "2026/11/09", ("2026-11-09","2026-11-09","day")),
    ("tej:desktop:4b9bc46bbe4025593d9d85e4", "YYMM", "2026/11/10", ("2026-11-10","2026-11-10","day")),
    ("tej:desktop:35aafb4e2cfd08d0d55b4497", "Dividends-Cash-Distri.-Year", "2025/12/31", ("2025-01-01","2025-12-31","year")),
    ("tej:desktop:7cc5a9651b5a8160dfdb09d1", "EX_DIV_D", "2026/10/15", ("2026-10-15","2026-10-15","day")),
    ("physical:crypto-public:normalized", "report_date_as_yyyy_mm_dd", "2017-12-19T00:00:00.000", ("2017-12-19","2017-12-19","day")),
    ("physical:crypto-public:normalized", "event_date_utc", datetime(2015,7,1,tzinfo=timezone.utc), ("2015-07-01","2015-07-01","day")),
    ("physical:crypto-public:normalized", "event_date_utc", "2015-07-01", ("2015-07-01","2015-07-01","day")),
    ("physical:etf:issuer-reserves", "snapshot_at_utc", "2026-08-15T01:01:38.259Z", ("2026-08-15","2026-08-15","timestamp")),
    ("tw-public:provisional_macro_feature_events", "subject_period", "1987-05", ("1987-05-01","1987-05-31","month")),
    ("tw-public:provisional_macro_feature_events", "subject_period", "2014Q2", ("2014-04-01","2014-06-30","quarter")),
    ("tw-public:provisional_macro_feature_events", "subject_period", "2000-01-03", ("2000-01-03","2000-01-03","day")),
    ("physical:etf:issuer-holdings", "as_of_date", date(2026,8,13), ("2026-08-13","2026-08-13","day")),
    ("news:manifest:metadata_observations", "date_raw", "2026-10-06 01:50:00", ("2026-10-06","2026-10-06","timestamp")),
    ("news:manifest:metadata_observations", "date_raw", "Fri, 16 Oct 2026 23:05:13 +0800", ("2026-10-16","2026-10-16","timestamp")),
))
def test_origin_specific_native_field(ds,col,value,expected):
    t = obs(ds,col,value)
    if expected is None:
        assert additional_time_columns(ds,[col]) is None and t is None
    else:
        assert additional_time_columns(ds,["observed_at_utc", col]) == (col,)
        assert bounds(t) == expected


@pytest.mark.parametrize(("ds","col","value"),(
    ("tej:desktop:00061bb1b0930d44adb6781c","Data YYMM","2025/02/31"),
    ("tej:desktop:00061bb1b0930d44adb6781c","Data YYMM","26/11"),
    ("tej:desktop:00061bb1b0930d44adb6781c","Data YYMM","not observed"),
    ("tej:desktop:1bea200ec21f8f1a39056861","YYMM","2026/10/31"),
    ("tej:desktop:48396b1c946919b39984cbaa","List_date","1962/02/09"),
    ("physical:etf:issuer-reserves","snapshot_at_utc","2026-08-15T00:00:00"),
    ("physical:etf:issuer-reserves","snapshot_at_utc","2026-08-15T23:00:00+08:00"),
    ("physical:crypto-public:normalized","report_date_as_yyyy_mm_dd","2017-12-19T10:00:00"),
    ("news:manifest:metadata_observations","date_raw","Sat, 16 Oct 2026 23:05:13 +0800"),
    ("news:manifest:metadata_observations","date_raw","Fri, 16 Oct 2026 23:05:13 +0860"),
    ("tej:desktop:00061bb1b0930d44adb6781c","Data YYMM","2026/10-30"),
    ("news:manifest:metadata_observations","date_raw","2330"),
    ("news:manifest:metadata_observations","date_raw",None),
    ("physical:tw-options:settlement","settlement_date",float("nan")),
    ("tw-public:provisional_macro_feature_events","subject_period","2014-04-01T00:00:00"),
    ("finmind:sponsor:TaiwanStockConvertibleBondInfo","InitialDateOfConversion","2026-03-11"),
))
def test_unknown_malformed_and_non_native_clocks(ds,col,value):
    assert obs(ds,col,value) is None


def test_no_conflicting_crypto_or_substitute_download_clocks():
    ds = "physical:crypto-public:normalized"
    assert additional_time_columns(ds,["event_date_utc","report_date_as_yyyy_mm_dd"]) is None
    assert additional_time_columns("news:manifest:documents",["observed_at_utc","date_raw"]) is None
    assert additional_time_columns("physical:etf:issuer-holdings",["available_at_utc","date"]) is None
    assert additional_observation({"published_date":"2001-10-18"},(),dataset="physical:taifex-rules:announcements") is None
    assert additional_observation({},("as_of_date","observed_at_utc"),dataset="physical:etf:issuer-holdings") is None


def test_source_metadata_without_zone_preserved_as_native_not_utc_time():
    t = obs("news:manifest:metadata_observations","date_raw","2026-10-06 01:50:00")
    assert t is not None and t[2].startswith("n")
    unknown = obs("news:manifest:metadata_observations","date_raw","Fri, 16 Oct 2026 23:05:13 -0000")
    original = obs("news:manifest:metadata_observations","date_raw","Fri, 16 Oct 2026 23:05:13 +0800")
    assert unknown[2].startswith("n") and original[2].startswith("z2026-10-16T15:05:13")
    t = obs("physical:etf:issuer-reserves","snapshot_at_utc","2026-08-15T01:01:38.259Z")
    assert t is not None and t[2].startswith("z")
