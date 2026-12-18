"""外部覆核證物收編（2026-12-18 review，REVIEW.md §6）。

原檔為 @unittest.expectedFailure 見證測試（修好會報 unexpected success）。
修復落地後依覆核要求收編為正式回歸測例：**去掉 decorator、必須常綠**。
兩支測例因修復後架構改變而調整注入點（檔內註明），其餘斷言原樣保留。
"""
import sqlite3
from pathlib import Path
from unittest.mock import patch

import pytest

import datacore.core as core
from conftest import rec
from datacore import Datacore, DatacoreError


def record(key, payload=None):
    return {"key": key, "payload": {"value": 1} if payload is None else payload}


@pytest.fixture()
def rdc(tmp_path):
    dc = Datacore(tmp_path / "data")
    dc.pool_register("p", source_url="fixture://p",
                     freshness_max_days=1, gone_rounds=1)
    return dc


# ---- D9（原樣）------------------------------------------------------------
def test_default_writable_connection_sets_synchronous_normal(tmp_path):
    with patch.object(core, "_SYNC", "NORMAL"):
        conn = core._conn(tmp_path / "sync_probe.db")
        try:
            assert conn.execute("PRAGMA synchronous").fetchone()[0] == 1
        finally:
            conn.close()


# ---- D1（調整注入點：v2 事件走池交易內 outbox，注入改打 _outbox）----------
def test_rolled_back_gone_event_is_absent(rdc):
    rdc.ingest("p", [record("a")], trace_id="initial")
    original = rdc._outbox

    def write_then_fail(c, pool, event, event_id, **detail):
        original(c, pool, event, event_id, **detail)
        if event == "marked_gone":
            raise RuntimeError("injected failure after event")

    with patch.object(rdc, "_outbox", write_then_fail):
        with pytest.raises(RuntimeError, match="injected"):
            rdc.ingest("p", [], trace_id="failed", full_round=True)
    state = rdc.query("p", "SELECT gone_at, missing_rounds FROM records WHERE key='a'")[0]
    assert state["gone_at"] is None
    assert state["missing_rounds"] == 0
    with sqlite3.connect(rdc.reg_path) as db:
        n = db.execute("SELECT COUNT(*) FROM events WHERE event='marked_gone'").fetchone()[0]
    assert n == 0
    # 池交易回滾 → outbox 也不該有幽靈列
    assert rdc.query("p", "SELECT * FROM outbox WHERE event='marked_gone'") == []


# ---- D2（原樣）------------------------------------------------------------
def test_failed_ingest_releases_lease(rdc):
    rdc.ingest("p", [record("a")], trace_id="initial")
    with patch.object(core, "_diff", side_effect=RuntimeError("injected")):
        with pytest.raises(RuntimeError, match="injected"):
            rdc.ingest("p", [record("a", {"value": 2})], trace_id="failed")
    assert rdc.query("p", "SELECT pid FROM writer_lease")[0]["pid"] == 0


def test_non_json_payload_is_rejected_before_lease(rdc):
    with pytest.raises(DatacoreError) as e:
        rdc.ingest("p", [record("a", {"bad": {1, 2}})], trace_id="invalid")
    assert e.value.code == "invalid_record"
    assert rdc.query("p", "SELECT * FROM writer_lease") == []
    assert rdc.query("p", "SELECT * FROM records") == []


# ---- D4（調整：v2 基線版號 2；單語句契約讓「檢查後改檔」路徑在受理閘就死）--
def test_failed_migration_does_not_partially_change_real_schema(rdc, tmp_path):
    folder = tmp_path / "migrations"
    folder.mkdir()
    script = folder / "003_add.sql"
    script.write_text("-- placeholder", encoding="utf-8")  # 檔在盤上（glob 要能找到）
    valid = ("ALTER TABLE records ADD COLUMN note TEXT;"
             "CREATE INDEX idx_note ON records(note);")
    original = Path.read_text
    reads = 0

    def changed_after_check(path, *args, **kwargs):
        nonlocal reads
        if path == script:
            reads += 1
            return valid
        return original(path, *args, **kwargs)

    with patch.object(Path, "read_text", changed_after_check):
        with pytest.raises(DatacoreError) as e:
            rdc.migrate("p", folder)
    assert e.value.code == "migration_failed"
    assert rdc.schema_version("p") == 2
    cols = {c["name"] for c in rdc.query("p", "SELECT name FROM pragma_table_info('records')")}
    assert "note" not in cols


# ---- D10（原樣，政策裁決＝嚴格派 (a)）-------------------------------------
def test_migration_rejects_record_deletion(rdc, tmp_path):
    rdc.ingest("p", [record("keep")], trace_id="seed")
    folder = tmp_path / "destructive_migrations"
    folder.mkdir()
    (folder / "003_delete.sql").write_text("DELETE FROM records;", encoding="utf-8")
    with pytest.raises(DatacoreError):
        rdc.migrate("p", folder)
    assert rdc.query("p", "SELECT key FROM records") == [{"key": "keep"}]


def test_migration_rejects_other_destructive_forms(rdc, tmp_path):
    folder = tmp_path / "m2"
    folder.mkdir()
    for i, sql in enumerate(["DROP TABLE records;", "UPDATE records SET key='x';",
                             "CREATE OR REPLACE VIEW v_p AS SELECT 1;"]):
        (folder / f"003_bad{i}.sql").write_text(sql, encoding="utf-8")
        with pytest.raises(DatacoreError) as e:
            rdc.migrate("p", folder)
        assert e.value.code == "migration_failed"
    assert rdc.query("p", "SELECT key FROM records") == []  # 資料仍在（空池）


# ---- D5（調整注入點：v2 池檔先建 .tmp_ 暫存，注入打暫存路徑）----------------
def test_failed_pool_creation_leaves_no_registry_orphan(rdc):
    original = core._conn

    def fail_pool_open(path, *args, **kwargs):
        if str(path).startswith(str(rdc.pools_dir)) and "q" in Path(str(path)).name \
                and ".tmp_" in Path(str(path)).name:
            raise OSError("injected create failure")
        return original(path, *args, **kwargs)

    with patch.object(core, "_conn", fail_pool_open):
        with pytest.raises(OSError, match="injected"):
            rdc.pool_register("q", source_url="fixture://q", freshness_max_days=1)
    with pytest.raises(DatacoreError) as e:
        rdc.pool_get("q")
    assert e.value.code == "pool_unknown"
    with pytest.raises(DatacoreError) as e:
        rdc.ingest("q", [], trace_id="t")
    assert e.value.code == "pool_unknown"
    # 可重試：重註冊收尾成功（REGISTERING 狀態機）
    q = rdc.pool_register("q", source_url="fixture://q", freshness_max_days=1)
    assert q["status"] == "READY"
    assert rdc.ingest("q", [record("z")], trace_id="t")["inserted"] == 1


# ---- D6（原樣）------------------------------------------------------------
def test_pool_update_validates_before_writing(rdc):
    with pytest.raises(DatacoreError) as e:
        rdc.pool_update("p", prefilter=42)
    assert e.value.code == "bad_args"
    with pytest.raises(DatacoreError) as e:
        rdc.pool_update("p", gone_rounds=0)
    assert e.value.code == "bad_args"
    assert rdc.pool_get("p")["prefilter"] == []


# ---- D3（覆核無附證物，本方自補）-------------------------------------------
def test_same_process_double_lease_is_rejected(rdc):
    rdc.ingest("p", [record("a")], trace_id="t")
    token, gen = rdc._lease_acquire("p")
    try:
        with pytest.raises(DatacoreError) as e:   # 同 PID 不同持有者也互斥
            rdc._lease_acquire("p")
        assert e.value.code == "lease_busy"
    finally:
        rdc._lease_release("p", token, gen)
    token2, _gen2 = rdc._lease_acquire("p")       # 釋放後可再取
    rdc._lease_release("p", token2, _gen2)


# ---- D7（覆核無附證物，本方自補）-------------------------------------------
def test_diff_distinguishes_absent_from_null(rdc):
    rdc.ingest("p", [record("a", {"x": None, "y": 1})], trace_id="t1")
    rdc.ingest("p", [record("a", {"x": None})], trace_id="t2")  # y 移除、x 仍 null
    d = rdc.revisions("p", key="a")[-1]["diff"]
    assert d["y"] == [1, core.ABSENT]        # 移除＝ABSENT，不是 null
    assert "x" not in d                       # 顯式 null 未變＝不算變更
    rdc.ingest("p", [record("a", {"x": None, "z": 2})], trace_id="t3")
    d = rdc.revisions("p", key="a")[-1]["diff"]
    assert d["z"] == [core.ABSENT, 2]         # 新增＝ABSENT 起點


# ---- D8（覆核無附證物，本方自補）-------------------------------------------
def test_scan_round_id_replay_is_idempotent(tmp_path):
    dc = Datacore(tmp_path / "data")
    dc.pool_register("p", source_url="fixture://p",
                     freshness_max_days=1, gone_rounds=2)
    dc.ingest("p", [record("a")], trace_id="t0")
    r1 = dc.ingest("p", [], trace_id="t1", full_round=True, scan_round_id="round-1")
    assert r1["round"] >= 1
    rows = dc.query("p", "SELECT missing_rounds FROM records WHERE key='a'")
    assert rows[0]["missing_rounds"] == 1
    r2 = dc.ingest("p", [], trace_id="t1-retry", full_round=True, scan_round_id="round-1")
    assert r2["replayed"] is True
    assert r2["round"] == r1["round"]         # 重放不推進輪次
    rows = dc.query("p", "SELECT missing_rounds FROM records WHERE key='a'")
    assert rows[0]["missing_rounds"] == 1     # 重放不重複計缺輪
    r3 = dc.ingest("p", [], trace_id="t2", full_round=True, scan_round_id="round-2")
    assert r3["marked_gone"] == 1             # 新輪次正常推進到閘
