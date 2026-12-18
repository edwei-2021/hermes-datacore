import pytest

from conftest import rec
from datacore import DatacoreError


def test_three_states(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=7)
    assert dc.freshness("p")["status"] == "UNKNOWN"
    dc.ingest("p", [rec("a")], trace_id="t", now=1_000_000)
    f = dc.freshness("p", now=1_000_000 + 3 * 86400)
    assert f["status"] == "FRESH" and f["as_of"] == 1_000_000
    f = dc.freshness("p", now=1_000_000 + 8 * 86400)
    assert f["status"] == "STALE" and f["age_days"] == pytest.approx(8.0)
    with pytest.raises(DatacoreError) as e:
        dc.freshness("ghost")
    assert e.value.code == "pool_unknown"


def test_query_select_only(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    dc.ingest("p", [rec("k1", payload={"price": 100})], trace_id="t")
    for bad_sql in ("INSERT INTO records(key,payload,payload_hash,created_at,"
                    "updated_at) VALUES('x','{}','h',1,1)",
                    "UPDATE records SET lat=0 WHERE key='k1'",
                    "DELETE FROM records WHERE key='k1'",
                    "DROP TABLE records",
                    "",
                    "SELECT 1; SELECT 2"):  # 多語句注入
        with pytest.raises(DatacoreError) as e:
            dc.query("p", bad_sql)
        assert e.value.code == "not_select"


def test_view_and_params(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    dc.ingest("p", [rec("k1", payload={"price": 100}),
                    rec("k2", payload={"price": 200})], trace_id="t")
    rows = dc.query("p",
                    "SELECT key FROM v_p WHERE json_extract(payload,'$.price')>?"
                    " ORDER BY key", (150,))
    assert [r["key"] for r in rows] == ["k2"]
    # 視圖含生命週期欄（gone/缺輪）供下游過濾
    cols = {c for c in dc.query("p", "SELECT * FROM v_p LIMIT 1")[0]}
    assert {"gone_at", "missing_rounds", "updated_at"} <= cols
