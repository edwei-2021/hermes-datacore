"""鐵律測例（SPEC §0/§2.8）：datacore 全層無任何刪除路徑。"""
import pathlib
import re

import pytest

from conftest import rec

_BANNED_NAMES = {"delete", "remove", "drop", "truncate", "purge", "clear",
                 "wipe", "erase", "forget"}
_BANNED_SQL = re.compile(r"\b(DELETE\s+FROM|DROP\s+TABLE|DROP\s+VIEW|TRUNCATE)\b",
                         re.IGNORECASE)


def _iter_public_funcs(mod):
    for name in dir(mod):
        if name.startswith("_"):
            continue
        obj = getattr(mod, name)
        if callable(obj) and getattr(obj, "__module__", "").startswith("datacore"):
            yield name, obj
    for cls_name in ("Datacore",):
        cls = getattr(mod, cls_name, None)
        if cls is None:
            continue
        for name, m in vars(cls).items():
            if not name.startswith("_") and callable(m):
                yield f"{cls_name}.{name}", m


def test_no_delete_symbols():
    import datacore
    import datacore.core  # noqa: F401  確保已載入
    for qual, fn in _iter_public_funcs(datacore):
        base = qual.split(".")[-1]
        assert base not in _BANNED_NAMES, f"公開符號含刪除語意: {qual}"
    assert not any(hasattr(datacore, n) for n in _BANNED_NAMES)


def test_no_delete_sql_in_source():
    root = pathlib.Path(__file__).resolve().parent.parent / "datacore"
    for py in root.glob("*.py"):
        src = py.read_text(encoding="utf-8")
        # 註解內提及（如本檔描述）不算；只掃實際 SQL 字串區
        code = "\n".join(l for l in src.splitlines()
                         if not l.strip().startswith("#"))
        assert not _BANNED_SQL.search(code), f"{py.name} 含刪除 SQL"


def test_request_deletion_only_logs(dc):
    dc.pool_register("p", source_url="x", freshness_max_days=99)
    dc.ingest("p", [rec("a"), rec("b")], trace_id="t")
    did = dc.request_deletion("p", "過大且一個月未用，欲刪（Ed 核准流程）")
    logs = dc.deletion_requests()
    assert logs[0]["id"] == did and logs[0]["status"] == "pending"
    # 資料原封不動
    assert len(dc.query("p", "SELECT key FROM records")) == 2
    with pytest.raises(Exception) as e:
        dc.request_deletion("ghost", "x")
    assert getattr(e.value, "code", None) == "pool_unknown"
