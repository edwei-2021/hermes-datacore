import os
import time

import pytest

from conftest import rec
from datacore import DatacoreError


def _set_lease(dc, pool, pid, heartbeat_ts):
    import sqlite3
    c = sqlite3.connect(dc.pools_dir / f"{pool}.db")
    # v2 lease：(pool, pid, token, gen, acquired_ts, heartbeat_ts)
    c.execute("INSERT OR REPLACE INTO writer_lease VALUES(?,?,?,?,?,?)",
              (pool, pid, "fake-token", 1, heartbeat_ts, heartbeat_ts))
    c.commit()
    c.close()


def _leases(dc, pool):
    return dc.query(pool, "SELECT pid FROM writer_lease")


def test_lease_busy(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    # 另一個活著的寫者（pid=1＝init，必然存在）心跳新鮮 → 拒寫
    _set_lease(dc, "p", 1, time.time())
    with pytest.raises(DatacoreError) as e:
        dc.ingest("p", [rec("a")], trace_id="t")
    assert e.value.code == "lease_busy"


def test_stale_reclaim(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    # 死 pid → 直接回收
    _set_lease(dc, "p", 999_999, time.time())
    assert dc.ingest("p", [rec("a")], trace_id="t")["inserted"] == 1
    # 心跳逾時（pid 活著但 2 小時沒動靜）→ 回收
    _set_lease(dc, "p", os.getpid() + 4000, time.time() - 7200)
    assert dc.ingest("p", [rec("b")], trace_id="t2")["inserted"] == 1
    # 事件留痕
    import sqlite3
    c = sqlite3.connect(dc.reg_path)
    rows = [r[0] for r in c.execute("SELECT event FROM events")]
    c.close()
    assert rows.count("stale_lease_reclaimed") == 2


def test_lease_released_after_ingest(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    dc.ingest("p", [rec("a")], trace_id="t")
    assert _leases(dc, "p")[0]["pid"] == 0  # 正常收尾＝歸零，下個寫者秒進
