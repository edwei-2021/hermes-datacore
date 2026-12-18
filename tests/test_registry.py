import pytest

from datacore import DatacoreError


def test_register_full(dc):
    p = dc.pool_register("p_a", source_url="https://example.test/src",
                         freshness_max_days=7, rescan_rule="每季全量",
                         prefilter=["僅售"], gone_rounds=2)
    assert p["name"] == "p_a" and p["gone_rounds"] == 2 and p["prefilter"] == ["僅售"]
    assert p["created_at"] > 0
    assert dc.pool_list()[0]["name"] == "p_a"
    assert dc.pool_get("p_a")["freshness_max_days"] == 7


def test_register_dup(dc):
    dc.pool_register("p_b", source_url="x", freshness_max_days=1)
    with pytest.raises(DatacoreError) as e:
        dc.pool_register("p_b", source_url="y", freshness_max_days=1)
    assert e.value.code == "pool_exists"


@pytest.mark.parametrize("kw", [
    dict(name="BAD NAME", source_url="x", freshness_max_days=1),
    dict(name="p", source_url="", freshness_max_days=1),
    dict(name="p", source_url="x", freshness_max_days=0),
    dict(name="p", source_url="x", freshness_max_days=1, gone_rounds=0),
    dict(name="p", source_url="x", freshness_max_days=1, prefilter=["ok", 3]),
])
def test_register_bad(dc, kw):
    name = kw.pop("name")
    with pytest.raises(DatacoreError) as e:
        dc.pool_register(name, **kw)
    assert e.value.code == "bad_args"


def test_update_readonly_fields(dc):
    dc.pool_register("p_c", source_url="x", freshness_max_days=5)
    p = dc.pool_update("p_c", freshness_max_days=9, prefilter=[])
    assert p["freshness_max_days"] == 9
    with pytest.raises(DatacoreError) as e:
        dc.pool_update("p_c", name="hacked")
    assert e.value.code == "bad_args"
    with pytest.raises(DatacoreError) as e:
        dc.pool_update("nope", freshness_max_days=1)
    assert e.value.code == "pool_unknown"
