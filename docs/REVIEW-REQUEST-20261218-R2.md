# L1 hermes-datacore — Review Response (round 6: closure of R5-D7 + L1-MIG-1)

> 摘要（中文）：第五輪覆核結案 D1–D6∕D8–D10（含 3 支殘留探针書面收口）後，reopening
> D7（2 支新反例）並新報 L1-MIG-1（帳本滯後於 schema 交易）。本輪全部採納：
> diff 改「存在性」逐欄比較＋首插 old 側＝ABSENT；遷移改「帳本先於套用」
> （durable pre-application hash，pending 自我對帳）。新證物測未改一字收錄
> （sha256 `01096b909f90bc71…6f499b5e`），3∕3 綠；全 suite 51 綠。
> 覆核對象 pin：`789feafc7e5f1ac64e2e35a7c7ab8fc48fc851b1`。

**Pinned revision to review:**
`edwei-2021/hermes-datacore@789feafc7e5f1ac64e2e35a7c7ab8fc48fc851b1` (branch `main`)
**Previous review:** `Hermes-L1-L2-L3-Closure-Review-2026-12-18` (pins `e763f444…`;
verdict: D1–D6∕D8–D10 and the three written probe closures **accepted**; **D7 open**;
**new L1-MIG-1**).

## D7 — two new counterexamples, both fixed

Probes adopted **byte-for-byte unmodified** as `tests/test_contract_gaps_r5.py`,
sha256 `01096b909f90bc71f5cfaac6c6c117af5e1552c88fa717e50696ba956f499b5e` — 3∕3 green.

1. **First-insert old side**: initial insert wrote `[null, null]` when the inserted
   value was JSON null. Now the old side of every first-insert revision entry is
   `ABSENT` (`{"__absent__": true}`) — the field genuinely did not exist before.
   Probe: `test_first_revision_distinguishes_missing_old_field_from_null` ✓.
2. **Marker collision**: `_diff` decided “missing” by comparing *values*, so a legal
   payload equal to `{"__absent__": true}` vanished from the diff when removed∕added.
   Now diff is **presence-driven**: per field, presence in old vs new decides, and an
   **entry existing at all is the canonical signal of a change** (SPEC §2.6 rewritten).
   We chose the unambiguous-presence option the review allowed (not payload-value
   rejection): a legal JSON value is never rejected at the data plane. No revision
   readers exist yet (layer unreleased), so no migration of old encodings is needed —
   stated in SPEC §2.6.
   Probe: `test_diff_preserves_valid_payload_equal_to_absent_marker` ✓.

## L1-MIG-1 — schema committed without its hash ledger, fixed

`migrate` now writes `migration_ledger(pool, num, sha)` **before** touching the real
pool (durable pre-application hash — the review's allowed option):

- Ledger write fails (the probe injects a `BEFORE INSERT` trigger raising at exactly
  that point) ⇒ the real pool is never touched, version unchanged ⇒ the invariant
  “nothing applied, or applied hash durably tracked” holds.
  Probe: `test_failed_ledger_write_cannot_leave_untracked_applied_migration` ✓.
- Crash between ledger write and pool application ⇒ row present, version behind =
  **pending**: next `migrate` matches the sha and applies the remainder (self-
  reconciliation); a file edited at pending stage is rejected (`tamper` same rule).
  Own test: `test_pending_ledger_row_reconciles_on_next_migrate`.
- Editing an already-applied number remains rejected (unchanged).
- SPEC §2.7 item 4 rewritten to the ledger-first ordering∕pending semantics.

## Corrections accepted from the closure review

The first request document contained two text errors the reviewer flagged; both are
corrected in `docs/REVIEW-REQUEST-20261218.md` at this revision: D9 default is
**`NORMAL`** (code∕SPEC were always right; the draft row wrongly said `FULL`), and the
D4 row now states that backup-copy validation + in-place application is migration,
while tmp-file + `os.replace` describes pool **creation**.

## Verification

```bash
git clone https://github.com/edwei-2021/hermes-datacore.git
cd hermes-datacore
git checkout --detach 789feafc7e5f1ac64e2e35a7c7ab8fc48fc851b1
python3 -m venv .venv && .venv/bin/python -m pip install -e '.[dev]'
.venv/bin/python -m pytest tests -q                     # expected: 51 passed
.venv/bin/python -m pytest tests/test_contract_gaps_r5.py -q   # expected: 3 passed
```

## Standing limits (SPEC §5, unchanged)

Real multiprocess lease contention, real D:-mount 9p I/O behavior, and >1 MB payload
performance remain untested by design at this stage; no-delete policy and
“pools are append∕update only” remain non-negotiable product constraints.

**Ask:** re-run the three R5 probes plus the suite at this pin; if green, close D7 and
L1-MIG-1 and the L1 contract; otherwise new failing evidence at this pin.
