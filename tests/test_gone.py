from conftest import rec


def _gone_row(dc, key):
    rows = dc.query("p", "SELECT gone_at,missing_rounds FROM records WHERE key=?",
                    (key,))
    return rows[0]


def test_full_round_gone(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=99, gone_rounds=2)
    dc.ingest("p", [rec("a"), rec("b")], trace_id="t1", full_round=True)
    # 第2輪：b 未見 → 缺輪1，還不算 gone（一輪未見≠刪除）
    dc.ingest("p", [rec("a")], trace_id="t2", full_round=True)
    assert _gone_row(dc, "b")["gone_at"] is None
    assert _gone_row(dc, "b")["missing_rounds"] == 1
    # 第3輪：仍不見 → 達閘標 gone_at
    r = dc.ingest("p", [rec("a")], trace_id="t3", full_round=True)
    assert r["marked_gone"] == 1
    assert _gone_row(dc, "b")["gone_at"] is not None


def test_gone_rounds_custom(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=99, gone_rounds=1)
    dc.ingest("p", [rec("a"), rec("b")], trace_id="t1", full_round=True)
    r = dc.ingest("p", [rec("a")], trace_id="t2", full_round=True)
    assert r["marked_gone"] == 1  # 閘值 1：一缺即標


def test_incremental_no_gone(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=99, gone_rounds=1)
    dc.ingest("p", [rec("a"), rec("b")], trace_id="t1", full_round=True)
    for i in range(3):  # 增量餵入屢次不見 b → 絕不標 gone、缺輪不動
        dc.ingest("p", [rec("a")], trace_id=f"t{i}")
    assert _gone_row(dc, "b")["gone_at"] is None
    assert _gone_row(dc, "b")["missing_rounds"] == 0


def test_reappear_ungone(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=99, gone_rounds=1)
    dc.ingest("p", [rec("a"), rec("b")], trace_id="t1", full_round=True)
    dc.ingest("p", [rec("a")], trace_id="t2", full_round=True)
    assert _gone_row(dc, "b")["gone_at"] is not None
    # 復活（payload 未變＝unchanged 路徑也要能復活）
    dc.ingest("p", [rec("a"), rec("b")], trace_id="t3", full_round=True)
    row = _gone_row(dc, "b")
    assert row["gone_at"] is None and row["missing_rounds"] == 0


def test_gone_not_double_counted(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=99, gone_rounds=1)
    dc.ingest("p", [rec("a"), rec("b")], trace_id="t1", full_round=True)
    r2 = dc.ingest("p", [rec("a")], trace_id="t2", full_round=True)
    r3 = dc.ingest("p", [rec("a")], trace_id="t3", full_round=True)
    assert (r2["marked_gone"], r3["marked_gone"]) == (1, 0)
    assert _gone_row(dc, "b")["missing_rounds"] == 1  # 已 gone 不再累加
