import pytest

from conftest import rec
from datacore import DatacoreError


def _m(d, n, sql):
    d.mkdir(parents=True, exist_ok=True)
    (d / n).write_text(sql, encoding="utf-8")


def test_migrate_ok(dc, tmp_path):
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    d = tmp_path / "mig"
    # v2 基線＝2；遷移檔單語句、編號從 003 起（覆核 D4：單檔單語句契約）
    _m(d, "003_add_col.sql", "ALTER TABLE records ADD COLUMN note TEXT;")
    _m(d, "004_idx.sql", "CREATE INDEX idx_note ON records(note);")
    assert dc.schema_version("p") == 2
    out = dc.migrate("p", d)
    assert out == {"from": 2, "to": 4}
    assert dc.schema_version("p") == 4
    # 冪等再跑同目錄：無新檔 → from=to
    assert dc.migrate("p", d) == {"from": 4, "to": 4}
    # 新欄位可用（注意：v_p 視圖是固定欄清單，遷移新增欄位要查 records）
    dc.ingest("p", [rec("k")], trace_id="t")
    assert dc.query("p", "SELECT note FROM records") == [{"note": None}]


def test_migrate_rollback(dc, tmp_path):
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    dc.ingest("p", [rec("k")], trace_id="t")
    d = tmp_path / "mig"
    _m(d, "003_good.sql", "ALTER TABLE records ADD COLUMN note TEXT;")
    _m(d, "004_bad.sql", "ALTER TABLE nope ADD COLUMN x TEXT;")  # 表不存在
    with pytest.raises(DatacoreError) as e:
        dc.migrate("p", d)
    assert e.value.code == "migration_failed"
    # 真庫不動：版號仍 2、好檔也沒單邊套用（備份整套驗證失敗→真庫零觸碰）
    assert dc.schema_version("p") == 2
    cols = {c for c in dc.query("p", "SELECT * FROM records LIMIT 1")[0]}
    assert "note" not in cols


def test_migrate_single_statement_contract(dc, tmp_path):
    """D4：多語句檔在受理閘門就拒（不再依賴 executescript 的自動提交）。"""
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    d = tmp_path / "mig"
    _m(d, "003_two.sql",
       "ALTER TABLE records ADD COLUMN note TEXT;\nCREATE INDEX ix2 ON records(note);")
    with pytest.raises(DatacoreError) as e:
        dc.migrate("p", d)
    assert e.value.code == "migration_failed"
    assert dc.schema_version("p") == 2


def test_migrate_ledger_immutable(dc, tmp_path):
    """D4：已套用編號的內容被改過 → 拒（sha 帳本）。"""
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    d = tmp_path / "mig"
    _m(d, "003_a.sql", "ALTER TABLE records ADD COLUMN a TEXT;")
    assert dc.migrate("p", d) == {"from": 2, "to": 3}
    _m(d, "003_a.sql", "ALTER TABLE records ADD COLUMN zz TEXT;")  # 偷改已套內容
    _m(d, "004_b.sql", "ALTER TABLE records ADD COLUMN b TEXT;")
    with pytest.raises(DatacoreError) as e:
        dc.migrate("p", d)
    assert e.value.code == "migration_failed"


def test_migrate_duplicate_number(dc, tmp_path):
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    d = tmp_path / "mig"
    _m(d, "003_a.sql", "ALTER TABLE records ADD COLUMN a TEXT;")
    _m(d, "003_b.sql", "ALTER TABLE records ADD COLUMN b TEXT;")
    with pytest.raises(DatacoreError) as e:
        dc.migrate("p", d)
    assert e.value.code == "migration_failed"


def test_pending_ledger_row_reconciles_on_next_migrate(dc, tmp_path):
    """覆核 R5-MIG-1：帳本寫入後、套用前崩潰＝pending。
    下次 migrate 對 sha 後補套；套用後被改過仍一律拒。"""
    import hashlib
    import sqlite3
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    d = tmp_path / "mig"
    text = "ALTER TABLE records ADD COLUMN note TEXT;"
    _m(d, "003_note.sql", text)
    sha = hashlib.sha256(text.encode("utf-8")).hexdigest()
    with sqlite3.connect(dc.reg_path) as c:
        c.execute("INSERT INTO migration_ledger(pool,num,sha,applied_at) "
                  "VALUES('p',3,?,0)", (sha,))
        c.commit()
    assert dc.schema_version("p") == 2          # pending：版號未跟上
    assert dc.migrate("p", d) == {"from": 2, "to": 3}   # 補套
    assert dc.schema_version("p") == 3
    _m(d, "003_note.sql", text + "  ")          # 套用後被改過
    with pytest.raises(DatacoreError, match="改過"):
        dc.migrate("p", d)


def test_enc_side_is_injective_over_dangerous_shapes():
    """覆核 R7：危險集合＝標記∪轉義形；編碼全局單射。"""
    from datacore.core import ABSENT, MARKER_ESCAPE, _enc_side
    marker = {"__absent__": True}
    esc_shaped = {MARKER_ESCAPE: marker}
    nested = {MARKER_ESCAPE: esc_shaped}
    sides = [ABSENT, None, 0, "", False, marker, esc_shaped, nested,
             {MARKER_ESCAPE: 1, "extra": 2}, {"__absent__": False}]
    enc = [_enc_side(s is not ABSENT, None if s is ABSENT else s)
           for s in sides]
    assert len({__import__("json").dumps(e, sort_keys=True) for e in enc}) \
        == len(sides)
    # 方向：escape 形值被移除 vs 還原亦不同形
