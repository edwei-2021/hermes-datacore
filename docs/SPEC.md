# hermes-datacore SPEC v0.1（L1 資料基礎設施）

> 狀態：草案（送 Ed／外部審查用）。上游正典：`REBUILD-PLAN.md` §3.2、
> 需求 `11-資料池與新鮮度看門狗`（規則逐條）、`01` 之遷移要求。
> 合規紅線：開發∕測試只用暫存目錄與 `127.0.0.1` fixture，不碰外站。
> 中性紀律：本層介面∕實作∕測試不得出現房地產專有名詞，也不得內建房地產欄位或語意；域詞屬上層應用模組（目前 realestate-core 的 L4），由其 validator／不透明 payload 承載。此處的 L5 舊稱不限制實際上層層號。

## 0. 鐵律（違反即退回）

1. **無 delete API**。模組不匯出任何刪除函式；記錄只有 `gone_at` 標記。
   硬刪除＝`request_deletion()` 寫 `deletion_log`（status=pending），
   執行屬人工核准流程、不在本層（Ed 11-04 政策程式化，ADR-001）。
2. **一輪未見 ≠ 刪除**。只有 `full_round=True` 的 ingest 參與缺輪計數；
   連續缺輪 ≥ `gone_rounds` 才標 `gone_at`。增量餵入永不誤標。
3. **revision 只 append**。變更歷史欄位級 diff，不可改寫∕刪除。
4. **STALE 語意**（Ed 11-14）：`STALE` 可讀，但任務 MUST 重掃或在輸出標註；
   datacore 不做阻擋（資訊層不是政策層——阻擋是 L2/L6 的閘門責任）。
5. **可否沿用＝欄位化**（Ed 11-07）：`prefilter` 清單如實登記該池經過的
   預篩（空清單＝全量無預篩）；沿用判定在域層，本層只保證不缺漏。
6. **單寫者**：每池一把 writer lease（token＋世代 fencing，§2.9）；
   崩潰自動釋放（pid 死∕逾時）；同進程不同持有者亦互斥。
7. **落盤**：`data_dir` 預設 `/mnt/d/h-data/datacore/`；所有連線
   `busy_timeout=30000`（D 碟 9p 鎖教訓）；寫入連線**一律顯式**
   `PRAGMA synchronous=<env HERMES_DATACORE_SYNC，預設 NORMAL>`＋讀回驗證
   （D9：跳過設定 ≠ NORMAL，新庫預設 FULL——12-18 覆核實 bug）
   ——耐久性邊界：程序崩潰∕lease 中斷安全；**斷電**可能遺失最後數輪 ingest
   （池＝可重掃衍生資料，重掃∕看門狗接回；代價是 WSL/9p 上 FULL 每 commit
   fsync ~0.6s，掃描任務不可用，12-18 實測取捨）。
8. **遷移受理閘門**（D10，Ed 政策「池只准更新禁刪」涵蓋遷移入口）：遷移檔
   只准**單條** `CREATE …`（不含 OR REPLACE）或 `ALTER TABLE … ADD [COLUMN]`；
   DELETE/DROP/TRUNCATE/UPDATE/INSERT 等一律受理即拒（`migration_failed`）。
9. **稽核正典＝registry.events**；池內 `outbox` 為事件來源、與記錄狀態同
   交易提交後投影進正典（D1：回滾的交易不留幽靈事件；崩潰窗口投影延遲由
   開機∕ingest 的 reconcile 追補，`event_id` UNIQUE 保冪等）。

## 1. 錯誤正典

`DatacoreError(code, detail)`，code 為固定字串（下游據此決策）：

| code | 語意 |
|---|---|
| `pool_unknown` | 池名未註冊 |
| `pool_exists` | 註冊撞名 |
| `bad_args` | 參數∕型別非法（含 envelope 不符、負數閘值等） |
| `invalid_record` | 某筆記錄過不了 envelope∕域 validator → **整批拒絕、零寫入**（原子性優先於部分入庫） |
| `lease_busy` | 該池 lease 被活著的寫者持有 |
| `not_select` | `query()` 收到非 SELECT 語句 |
| `migration_failed` | 遷移 SQL 套用在暫存庫失敗→整組回滚、庫不動 |
| `state_corrupt` | 庫檔案損毀∕非本層格式 |

## 2. 介面（逐參數）

`Datacore(data_dir: str | Path = "/mnt/d/h-data/datacore")`
建立註冊庫∕池目錄；重複開啟冪等。

### 2.1 pool_register(name, *, source_url, freshness_max_days, rescan_rule=None,
###                   validator_id=None, prefilter=None, gone_rounds=3) -> dict

| 參數 | 型別∕必填 | 語意 |
|---|---|---|
| `name` | str 必填；`[a-z0-9_]{1,64}` | 池名（撞名→`pool_exists`） |
| `source_url` | str 必填 | 來源正典位置∕URL（含「免登入留3年」這類限制寫進 note 欄？否→放 `rescan_rule` 文字） |
| `freshness_max_days` | int 必填 >0 | STALE 閘值（超過即 STALE） |
| `rescan_rule` | str 可選 | 重掃方法描述（機器可讀由 L6 組裝） |
| `validator_id` | str 可選 | 域 validator 註冊名；未註冊者用此池 ingest→`bad_args` |
| `prefilter` | list[str] 預設 `[]` | 該池經過的預篩條件逐條（空＝全量；非空＝沿用判定要看的標記） |
| `gone_rounds` | int 預設 3，≥1 | 連續缺輪到幾輪標 `gone_at` |

回 dict＝全部註冊欄位＋`created_at`。`pool_update(name, **同欄位子集)`
只改註冊欄、不動資料；`pool_get(name)`／`pool_list()` 唯讀。

### 2.2 register_validator(validator_id, fn)（行程層註冊表）
`fn(payload) -> None（合法）| 抛 ValueError`。L1 中性：內容語意在域層，
datacore 只執行∕彙報。

### 2.3 ingest(name, records: list[dict], *, trace_id, scan_round_id=None, full_round=False) -> dict

- 原子性：一個交易；任何一筆 `invalid_record` → 整批零寫入後抛錯。
  驗證含 **JSON 可序列化**（`allow_nan=False`），且全批驗證在**取 lease 之前**
  （D2：壞批次不觸及租約；交易內異常 → finally 必釋放租約）。
- `scan_round_id`（D8 冪等鍵）：同 id 重放 → 回傳首次結果＋`replayed:True`，
  **不推進輪次、不重複計缺輪**；結果與輪次同交易落地（`scan_results` 表）。
- 逐筆：envelope 驗證（`schemas/envelope.json`）→（若有）域 validator
  → 以 `key` upsert：新进=`inserted`；payload 變=`updated`＋append revision
  （欄位級 diff）；同雜湊=`unchanged`（不碰 revision、不 bump `seen_round`）。
- `full_round=True`：本批 key 集合外的 live 記錄缺輪 +1，達閘標 `gone_at`
  （事件記 `marked_gone`）；見到的記錄缺輪歸零。**再出現＝復活**：任何
  ingest 見到該 key → `gone_at` 清回 NULL、缺輪歸零（事件 `reappeared`）；
  已 gone 且未再出現者不重複累加。
- 回 `{inserted, updated, unchanged, marked_gone, round}`；`round`＝該池單調
  遞增輪號（供看門狗對帳）。
- `trace_id` 必填非空字串：寫入 revisions∕事件（回溯鏈 L0→L1→L3）。

### 2.4 freshness(name, *, now=None) -> dict
`{status: FRESH|STALE|UNKNOWN, as_of: epoch|null, age_days}`；
`as_of`＝該池最後一次成功 ingest 的完成時刻；從未入庫＝`UNKNOWN`。

### 2.5 query(name, sql, params=()) -> list[dict]
僅限單條 `SELECT`（`not_select` 拒寫）；對該池庫執行；記錄表在
`records(key, payload, source_url, fetched_at, lat, lng, gone_at, missing_rounds,
updated_at, created_at)`＋便利用視圖 `v_<pool>`（payload 展平常用欄免做——
payload 為不透明 JSON，展平屬域層；視圖只提供整理好的關聯入口）。

### 2.6 revisions(name, key=None, since=None, limit=100) -> list[dict]
`{rev, key, ts, diff, trace_id}`，append-only；`diff`＝頂層欄位級
`{欄: [old, new]}`。**缺欄標記**（D7）：欄位在舊 payload 不存在 →
old＝`ABSENT`（`{"__absent__": true}`）；新 payload 移除該欄 → new＝`ABSENT`。
顯式 `null` 與「欄位移除」自此可區分。
**存在性比較（覆核 R5-D7）**：diff 逐欄以「該欄在與否」比較，不以值猜缺失
——合法 payload 值恰好等於 `{"__absent__": true}` 時，移除∕加回各產生一條
diff（**條目存在＝變更**）。
**單側轉義編碼（覆核 R6-D7 方向可判＋R7 全局單射）**：diff 條目每側
序列化——缺欄＝`{"__absent__": true}`；在欄＝值本身；**危險值**＝恰等於
缺欄標記、或恰為「單一鍵 `__present_marker_escaped__`」之物件 →
轉義為 `{"__present_marker_escaped__": <原值>}`。危險集合有限且可判，
編碼為**全局單射**：轉義像必屬危險形、不可能等於任何未轉義值；兩不同
危險值轉義後仍不同——任意兩個不同合法 JSON 值不會序列化為同一側。
因此 removed＝`[轉義值, ABSENT]`、restored＝`[ABSENT, 轉義值]`，單一
revisions 條目即可判方向與兩側在否，pairs 仍是完整的 old/new 表示。
（覆核 R7 曾例示「每側一律 wrapper」形如 `{"present": …}`；该形與覆核
自備且逐字鎖定的 R5 證物測斷言
`[{"__absent__": true}, null]`（原值直接序列化）互斥，兩證物不可同時成立，
故採「原值＋單射轉義」達成同一要求＝無歧義表示。）首次插入的 old 側
一律 `ABSENT`（本來不存在，非 null）。本層尚未上線、無既有 revisions
讀者，故無歷史記錄遷移需求。

### 2.7 migrate(name, migrations_dir) -> dict
目錄內 `NNN_*.sql`，**每檔恰好一條語句**（受理閘門，§0-8＋D4）。契約：
1. 每檔**讀一次、驗證一次、記 sha256**——備份驗證與真庫套用共用同一份
   字串（D4：檢查∕套用無第二次讀檔，無「中間改檔」窗口）。
2. 先整套套到備份庫驗證、壞 SQL→`migration_failed` 真庫不動。
3. 真庫**每檔一個交易**：schema 變更＋`schema_version` 同 transaction
   （崩潰→整檔回滾，版號不落後 schema）。
4. `migration_ledger(pool, num, sha)` 帳本（覆核 R5-MIG-1：**帳本先於套用**
   ——每檔先持久記 sha，再動真庫；帳本寫入失敗→真庫未被觸及、版號不動，
   schema∕版號∕hash 不變性不被破壞。有帳本列但版號未跟上＝pending：
   下次 migrate 對 sha 後補套（自我對帳）；sha 不符（套用前∕後被改過）
   → 一律拒，留待人工。已套用編號的內容被改過 → 拒。）
5. 遷移期間持有該池 writer lease（獨佔寫入）。
池註冊自動帶 base schema（v2：含 outbox/scan_results/lease token 世代）；
舊 v1 池由開機 reconcile 冪等升 v2；回 `{from, to}`。基線 v2 起新遷移編號由 003 起。

### 2.8 request_deletion(name, reason) -> int
只寫 `deletion_log(id, pool, reason, status='pending', ts)`；回 id。
**本層無任何路径刪資料**（測例守死：全模組 dir() 掃描無 delete/drop/truncate）。

### 2.9 lease（內部，隨 ingest∕migrate）
`writer_lease(pool, pid, token, gen, acquired_ts, heartbeat_ts)` 一列。
- 取得：`BEGIN IMMEDIATE` 內比較交換（D3：兩個取得者無交错窗口，
  **同 PID 不同 token 亦互斥**）；空∕已釋放(pid=0)∕pid 死∕heartbeat 逾
  `lease_timeout_s`（預設 1800）才可佔，取到即領新 `token`＋`gen+1`。
- 釋放：**只認 token＋gen**（拿不回別人的租約）；釋放失敗不外抛（不掩蓋主異常）。
- 崩潰回收：下个取得者遞增世代接管（`stale_lease_reclaimed` 事件，
  event_id 含舊 pid 防偽造重置）。

## 3. 儲存佈局

```
<data_dir>/registry.db          # pools, validators_meta, deletion_log, events
<data_dir>/pools/<name>.db      # records, revisions, meta(round, last_ingest_at), writer_lease(token,gen), outbox, scan_results, schema_version
```

## 4. 測試覆蓋矩陣（介面×參數→測例）

| 介面∕參數 | 測例 |
|---|---|
| pool_register 全部參數∕撞名∕非法名∕負閘值 | test_registry::test_register_full / test_register_dup / test_register_bad |
| pool_update∕pool_get∕pool_list | test_registry::test_update_readonly_fields |
| register_validator＋ingest 驗證失敗整批拒 | test_ingest::test_validator_rejects_batch_atomic |
| envelope 各违规∕整批零寫入 | test_ingest::test_envelope_reject_atomic |
| ingest inserted/updated/unchanged 三態 | test_ingest::test_upsert_three_states |
| full_round 缺輪→gone；增量不误標；到閘不重複累加 | test_gone::test_full_round_gone / test_incremental_no_gone / test_gone_not_double_counted |
| gone_rounds 自訂閘值∕再出現復活 | test_gone::test_gone_rounds_custom / test_reappear_ungone |
| revisions 欄位級 diff＋trace_id | test_ingest::test_revision_diff_trace |
| trace_id 必填 | test_ingest::test_trace_required |
| freshness 三態∕now 注入∕未在册池 | test_query_freshness::test_three_states |
| query SELECT only∕params∕視圖 v_\<pool\> | test_query_freshness::test_query_select_only / test_view_and_params |
| migrate 遞增∕冪等∕壞 SQL 整組回滚 | test_migrate::test_migrate_ok / test_migrate_rollback |
| request_deletion 僅寫 log | test_nodelete::test_request_deletion_only_logs |
| 無 delete 路徑（符號∕SQL 雙面掃） | test_nodelete::test_no_delete_symbols / test_no_delete_sql_in_source |
| lease 佔用∕崩潰回收∕收尾歸零 | test_lease::test_lease_busy / test_stale_reclaim / test_lease_released_after_ingest |
| 同進程雙取租約互斥（D3） | test_review_probes::test_same_process_double_lease_is_rejected |
| 覆核證物收編 D1/D2/D4/D5/D6/D9/D10 | test_review_probes（原 expectedFailure 證物去 decorator） |
| 專家 harness 殘留 3 支紅燈之書面收口 | docs/REVIEW-RESIDUAL-PROBES.md（前提失效型紅燈＋等價常綠測例對照） |
| 缺欄 ABSENT（D7）∕重放冪等（D8） | test_review_probes::test_diff_distinguishes_absent_from_null / test_scan_round_id_replay_is_idempotent |

## 5. 已知未測（誠實清單）

- 多行程真併發 lease 競態（測例用假 pid∕逾時模擬，非真雙程）。
- D 碟 9p 上的真 I/O 行為（CI∕本地測用 tmp_path 本地碟）。
- payload 超大記錄（>1MB）的 SQLite 效能∕記憶體。
- registry.db 損毀復原路徑（只測「拒絕啟動」，不測修復）。
- 斷電級復原（`synchronous=NORMAL` 下的 SQLite 崩潰庫行為；語意邊界見 §0-7）。

## 6. 版本

- v0.1：介面定稿草案，待 Ed∕外部審查。介面升級只加不改不刪。
- v0.2（12-18）：外部覆核 D1–D10 修復落地——新增 `scan_round_id` 冪等鍵、
  `ABSENT` 缺欄標記、遷移單語句白名單閘門＋sha 帳本、lease token/世代、
  synchronous 顯式化＋讀回驗證、稽核 outbox 投影、註冊 REGISTERING→READY
  狀態機（非 READY 對外＝`pool_unknown`）、pool_update 與 register 共用
  欄位驗證器。base schema v1→v2（舊池開機自動升）。
