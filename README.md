# hermes-datacore（L1 資料基礎設施）

房地產域分層重建的 L1 層：**池註冊、新鮮度閘、冪等入庫＋append-only 變更歷史、
遷移、單寫者 lease**。介面正典＝`docs/SPEC.md`；總計畫＝重建 repo
`REBUILD-PLAN.md` §3.2；需求基線＝`requirements/11`（＋01 遷移要求）。

三條鐵律（寫進規格、測例守死）：
1. **無 delete API**：一輪未見≠刪除，只累積缺輪計數、到閘標 `gone_at`；
   硬刪除只有人工核准流程（`request_deletion` 僅寫申請_LOG，不刪任何資料）。
2. **STALE 可讀不可信赖**：`freshness()` 回 `FRESH|STALE|UNKNOWN`，
   下游 MUST 依 Ed 11-14「一律用最新資料」先重掃或在輸出標註。
3. **可否沿用＝欄位化**：池註冊帶 `prefilter`（此池經哪些預篩）；
   「舊池篩選不嚴於新任務才可沿用」（Ed 11-07）的判定在域層（L5），
   L1 只保證資訊機器可讀、不缺漏。

快速開始：

```bash
uv venv .venv && uv pip install -e ".[dev]"
.venv/bin/pytest -q
```

資料落盤：`/mnt/d/h-data/datacore/`（>30MB 規則＋9p 單寫者教訓）。
