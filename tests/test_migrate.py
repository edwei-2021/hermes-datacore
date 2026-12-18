import pytest

from conftest import rec
from datacore import DatacoreError


def _m(d, n, sql):
    d.mkdir(parents=True, exist_ok=True)
    (d / n).write_text(sql, encoding="utf-8")


def test_migrate_ok(dc, tmp_path):
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    d = tmp_path / "mig"
    _m(d, "002_add_col.sql", "ALTER TABLE records ADD COLUMN note TEXT;")
    _m(d, "003_idx.sql", "CREATE INDEX idx_note ON records(note);")
    assert dc.schema_version("p") == 1
    out = dc.migrate("p", d)
    assert out == {"from": 1, "to": 3}
    assert dc.schema_version("p") == 3
    # 冪等再跑同目錄：無新檔 → from=to
    assert dc.migrate("p", d) == {"from": 3, "to": 3}
    # 新欄位可用（注意：v_p 視圖是固定欄清單，遷移新增欄位要查 records）
    dc.ingest("p", [rec("k")], trace_id="t")
    assert dc.query("p", "SELECT note FROM records") == [{"note": None}]


def test_migrate_rollback(dc, tmp_path):
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    dc.ingest("p", [rec("k")], trace_id="t")
    d = tmp_path / "mig"
    _m(d, "002_good.sql", "ALTER TABLE records ADD COLUMN note TEXT;")
    _m(d, "003_bad.sql", "ALTER TABLE nope ADD COLUMN x TEXT;")  # 表不存在
    with pytest.raises(DatacoreError) as e:
        dc.migrate("p", d)
    assert e.value.code == "migration_failed"
    # 真庫不動：版號仍 1、壞檔的第一支也沒留痕（整組原子）
    assert dc.schema_version("p") == 1
    cols = {c for c in dc.query("p", "SELECT * FROM records LIMIT 1")[0]}
    assert "note" not in cols
