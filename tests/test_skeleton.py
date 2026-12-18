"""P1 骨架測例：可安裝∕可匯入∕版本可見。實作測例由 P3 逐刀補上。"""
import json
import pathlib

import datacore


def test_version():
    assert datacore.__version__ == "0.1.0"


def test_envelope_schema_loads():
    p = pathlib.Path(datacore.__file__).parent.parent / "schemas" / "envelope.json"
    schema = json.loads(p.read_text(encoding="utf-8"))
    assert schema["required"] == ["key", "payload"]
