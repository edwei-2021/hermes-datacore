import os

# 測資落盤強度 OFF：WSL fsync 0.2s/commit，OFF 讓測例跑秒級（語意見 core.py §0-7）
os.environ.setdefault("HERMES_DATACORE_SYNC", "OFF")

import pytest

from datacore import Datacore


@pytest.fixture()
def dc(tmp_path):
    return Datacore(data_dir=tmp_path / "dc")


def rec(key, **kw):
    r = {"key": key, "payload": kw.pop("payload", {"v": 1})}
    r.update(kw)
    return r
