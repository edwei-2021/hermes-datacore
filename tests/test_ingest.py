import pytest

from conftest import rec
from datacore import DatacoreError, register_validator


@pytest.fixture(autouse=True)
def _clear_validators():
    yield
    import datacore.core as core
    core._validators.clear()


def test_upsert_three_states(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    r1 = dc.ingest("p", [rec("k1"), rec("k2")], trace_id="t1")
    assert (r1["inserted"], r1["updated"], r1["unchanged"]) == (2, 0, 0)
    r2 = dc.ingest("p", [rec("k1"), rec("k2", payload={"v": 2})], trace_id="t2")
    assert (r2["inserted"], r2["updated"], r2["unchanged"]) == (0, 1, 1)
    assert r2["round"] == 2


def test_revision_diff_trace(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    dc.ingest("p", [rec("k", payload={"a": 1, "b": 2})], trace_id="t1", now=1000.0)
    dc.ingest("p", [rec("k", payload={"a": 9, "b": 2})], trace_id="t2", now=2000.0)
    revs = dc.revisions("p", key="k")
    assert [r["trace_id"] for r in revs] == ["t1", "t2"]
    # 覆核 R5-D7：首次插入 old 側＝ABSENT（欄位本來不存在≠null）
    assert revs[0]["diff"] == {
        "a": [{"__absent__": True}, 1], "b": [{"__absent__": True}, 2]}
    assert revs[1]["diff"] == {"a": [1, 9]}                      # 只記變更欄
    # since 過濾（注入時間戳後為確定值：ts>1500 只剩 t2）
    assert [r["trace_id"] for r in dc.revisions("p", since=1500.0)] == ["t2"]


def test_trace_required(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    with pytest.raises(DatacoreError) as e:
        dc.ingest("p", [], trace_id="")
    assert e.value.code == "bad_args"


def test_envelope_reject_atomic(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    with pytest.raises(DatacoreError) as e:
        dc.ingest("p", [rec("ok1"), {"key": "", "payload": {}}], trace_id="t")
    assert e.value.code == "invalid_record"
    assert dc.query("p", "SELECT * FROM records") == []  # 整批零寫入
    for bad in ([{"key": "k"}],                          # 無 payload
                [{"key": "k", "payload": {}, "oops": 1}],  # 多餘欄位
                [{"key": "k", "payload": {}, "lat": 91}],  # 緯度越界
                [{"key": "k", "payload": "s"}]):          # payload 非 object
        with pytest.raises(DatacoreError) as e:
            dc.ingest("p", bad, trace_id="t")
        assert e.value.code == "invalid_record"


def test_validator_rejects_batch_atomic(dc):
    def v(payload):
        if payload.get("v", 0) < 10:
            raise ValueError("v 太小")
    register_validator("vmin", v)
    dc.pool_register("p", source_url="x", freshness_max_days=99, validator_id="vmin")
    with pytest.raises(DatacoreError) as e:
        dc.ingest("p", [rec("a", payload={"v": 50}), rec("b", payload={"v": 1})],
                  trace_id="t")
    assert e.value.code == "invalid_record"
    assert dc.query("p", "SELECT * FROM records") == []  # 好的那筆也不能入
    assert dc.ingest("p", [rec("a", payload={"v": 50})], trace_id="t")["inserted"] == 1


def test_validator_unregistered(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=99,
                     validator_id="ghost")
    with pytest.raises(DatacoreError) as e:
        dc.ingest("p", [rec("a")], trace_id="t")
    assert e.value.code == "bad_args"
