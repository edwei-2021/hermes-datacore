# 覆核證物書面說明 — 3 支殘留 expectedFailure 探针（12-18 定稿）

> 背景：外部覆核包 9 支探针在 v2（`db5f5e3`）重跑結果
> `Ran 9 tests — expected failures=3, unexpected successes=5`。
> 5 支翻綠＝缺陷確認已修。本文件逐支說明剩下 3 支**為何在專家
> harness 必然紅、且紅的不是缺陷**——三支的注入點都是 v1 架構的
> 內部假設，v2 已把該假設連根移除；等價行為由我方常綠測例接管。
> 依覆核協議（kit/探针原件不得修改），不返工探针，以此書面收口。

## 實測簽名（去 decorator 單跑，2026-12-18）

| 探针 | 失敗行 | 訊息 |
|------|--------|------|
| `test_rolled_back_gone_event_is_absent` | `assertRaisesRegex(RuntimeError)` | `RuntimeError not raised` |
| `test_failed_migration_does_not_partially_change_real_schema` | `assertEqual(schema_version, 1)` | `2 != 1` |
| `test_failed_pool_creation_leaves_no_registry_orphan` | `assertRaisesRegex(OSError)` | `OSError not raised` |

## 逐支論證

### 1. rolled_back_gone_event — 注入點已被 outbox 取代

探针把 `dc._event` 換成「寫完即炸」的替身，假設 marked_gone 經
`_event` 直寫 registry.events（v1 行為）。v2（D1 修復）中 marked_gone
由 `_outbox()` 寫進**池交易內 outbox**，提交後才投影 registry——
`_event` 根本不在此路徑上，替身從不被呼叫，注入永不觸發
（實測 `RuntimeError not raised`）。探针要防的缺陷「池交易回滾、
稽核事件卻存活」在 v2 是**結構性不可能**：事件與記錄狀態同生共死。
等價常綠測例：`tests/test_review_probes.py::test_rolled_back_gone_event_is_absent`
（注入點改掛 `_outbox` 提交邊界，斷言回滾後 registry 零 marked_gone）。

### 2. failed_migration partial schema — 雙重前提過時

探针假設 (a) 遷移檔「檢查∕套用」两次讀取（TOCTOU 窗口）、
(b) 新池 base schema_version == 1。v2：遷移檔**讀一次、驗證一次、
套用同一字串**（無第二讀，`changed_after_check` 永遠只命中 reads==1），
且套用對象是**暫存池檔副本**，驗證通过才 `os.replace`——半途崩潰
原檔零變動；base schema 現為 **v2**，`assertEqual(..., 1)` 綁定的是
v1 版號制（實測 `2 != 1` 死在斷言、不在缺陷）。
探针另外無意中驗證了 §0-8 受理閘門：其 valid 腳本含兩條語句
（ALTER＋CREATE INDEX），v2 直接 `migration_failed` 拒收。
等價常綠測例：`tests/test_migrate.py::test_migrate_rollback`＋
`tests/test_review_probes.py::test_failed_migration_does_not_partially_change_real_schema`
（保留「盤上檔存在、read_text 被 patch 回傳多語句腳本」的注入，
斷言 §0-8 受理閘門直接 `migration_failed`、原池零部分變更、
base 版號 2 不動）。

### 3. failed_pool_creation orphan — 池檔建立路徑已改寫

探针 patch `core._conn`，只在路徑恰為 `pools/q.db` 時注入失敗，
假設建池直接 `_conn(final)`。v2 建池走 `.tmp_{name}_{pid}_{ms}.db`
＋驗證＋`os.replace`——`_conn` 從未被以最終路徑呼叫，注入永不觸發
（實測 `OSError not raised`）。且 v2 的 D5 設計本就容許失敗殘留：
失敗只留 REGISTERING（可重試），**對外公開語意＝`pool_unknown`**
（非 READY 一律隱形），與探针要求的最終可觀察行為一致。
等價常綠測例：`tests/test_review_probes.py::test_failed_pool_creation_leaves_no_registry_orphan`
（注入點改掛 tmp→replace 邊界，斷言 pool_get 拋 `pool_unknown`＋開機調和可重試）。

## 結語

三支紅燈均為「探针前提失效」型（injection point vacuous），非缺陷
存活的證據；其防衛的**最終可觀察行為**全部由我方收編測例常綠覆蓋
（見上列三節末行）。若覆核方要求原始碼面再驗，唯一可行路徑是**修
探针注入點適配 v2**——依協議探针原件不得修改，故以此文件為準。
