"""envelope 驗證（程式強制正典＝schemas/envelope.json 同規則，stdlib 實作免多餘依賴）。

SPEC §2.3：任何一筆不符 → 整批拒絕、零寫入（原子性優先於部分入庫）。
"""
from __future__ import annotations

from .errors import DatacoreError

_ALLOWED = {"key", "payload", "source_url", "fetched_at", "lat", "lng"}


def validate_envelope(rec: object, idx: int) -> dict:
    """回通過驗證的記錄（原 dict）；不符抛 DatacoreError('invalid_record')。"""
    def bad(msg: str) -> DatacoreError:
        return DatacoreError("invalid_record", f"records[{idx}]: {msg}")

    if not isinstance(rec, dict):
        raise bad("不是 dict")
    extra = set(rec) - _ALLOWED
    if extra:
        raise bad(f"多餘欄位 {sorted(extra)}")
    k = rec.get("key")
    if not isinstance(k, str) or not k:
        raise bad("key 需為非空字串")
    if not isinstance(rec.get("payload"), dict):
        raise bad("payload 需為 object")
    if "source_url" in rec and not isinstance(rec["source_url"], str):
        raise bad("source_url 需為字串")
    if "fetched_at" in rec and (not isinstance(rec["fetched_at"], int)
                                or isinstance(rec["fetched_at"], bool)):
        raise bad("fetched_at 需為整數")
    for g in ("lat", "lng"):
        if g in rec:
            v = rec[g]
            if not isinstance(v, (int, float)) or isinstance(v, bool):
                raise bad(f"{g} 需為數字")
            lo, hi = (-90, 90) if g == "lat" else (-180, 180)
            if not (lo <= v <= hi):
                raise bad(f"{g}={v} 超出 [{lo},{hi}]")
    return rec
