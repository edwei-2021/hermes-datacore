"""datacore — L1 資料基礎設施（池註冊／新鮮度／ingest+revision／遷移）。

鐵律：無 delete API（見 docs/SPEC.md §0）。介面正典＝docs/SPEC.md。
"""
__version__ = "0.1.0"

from .core import Datacore, register_validator
from .errors import DatacoreError

__all__ = ["Datacore", "DatacoreError", "register_validator", "__version__"]
