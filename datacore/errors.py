"""datacore 錯誤正典（SPEC §1）。code 為固定字串，下游據此決策。"""
from __future__ import annotations


class DatacoreError(Exception):
    def __init__(self, code: str, detail: str = ""):
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}" if detail else code)
