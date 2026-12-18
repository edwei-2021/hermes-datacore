# L1 hermes-datacore — External Review Request (closure round)

> 摘要（中文）：本文件是 L1 資料層的送審說明，給外部覆核專家使用。覆核對象 pin 在
> `e763f44463a9288bfb5a6c378835f598189ddafe`。上一輪覆核判 reject（D1–D10）已全部修復；
> 專家 harness 9 支探针重跑 5 支翻綠，殘留 3 支屬「注入點在 v2 已不存在」型紅燈，
> 以 `docs/REVIEW-RESIDUAL-PROBES.md` 書面收口。請逐項裁定「收案」或提出新證物。

**Pinned revision (review this exact commit):**
`edwei-2021/hermes-datacore@e763f44463a9288bfb5a6c378835f598189ddafe`
(repo `edwei-2021/hermes-datacore`, branch `main`)

**Repository documents:** SPEC is `docs/SPEC.md` (Traditional Chinese; section anchors
§0–§5 are cited below). Code identifiers and test names are English.

## 1. What this layer is

L1 `datacore` is the data-plane layer of a layered rebuild of a personal agent system.
It owns: SQLite pool files, a pool registry with freshness gates, three-state ingest
(inserted∕updated∕unchanged) with revision diffs, full-round absence tracking
(`gone`∕revival), ingest leases, schema migrations, and a hard no-delete policy
(iron rule: pools are never deleted; deletion requests only write a log line).
It does **not** own scheduling (L2), message policy∕delivery (L3), or outbound rate
control (L0 `hermes-egressd`, closed and released separately at `interface_version l0.2`).

## 2. Review history at this layer

| Round | Result |
| --- | --- |
| v1 implementation `85aaf78` (32 tests) | reviewed → **reject**, findings D1–D10 |
| fixes `db5f5e3` | all D1–D10 addressed; expert probe-kit re-run: `Ran 9 tests — expected failures=3, unexpected successes=5` (5 probes turned green = 5 defects confirmed fixed) |
| written closure `e763f44` | the 3 remaining red probes are **injection-point-vacuous** under v2 (the v1 internals they monkeypatch no longer exist on those code paths); each one's protected *final observable behavior* is covered by a permanently-green adapted test. Full per-probe argument: `docs/REVIEW-RESIDUAL-PROBES.md` |

Per the review protocol, neither the kit nor the probe files were modified; the closure
is written, not engineered around.

## 3. D1–D10 disposition map (finding → change → evidence)

Test file `tests/test_review_probes.py` holds the adopted expert probes (decorators
removed); SPEC §4 carries the same cross-reference table.

| # | Defect (per original review, as anchored in SPEC) | Fix at this revision | Green evidence |
| --- | --- | --- | --- |
| D1 | rolled-back pool transaction could leave ghost audit events | audit events written into a transaction-local **outbox**, projected to the registry only after commit (SPEC §2) | `test_review_probes::test_rolled_back_gone_event_is_absent` (adapted injection at the commit boundary) |
| D2 | failed∕invalid ingest batches could leak or touch leases | invalid payload rejected **before** lease acquisition; any in-transaction exception releases the lease in `finally` (SPEC §2) | `test_failed_ingest_releases_lease`, `test_non_json_payload_is_rejected_before_lease` |
| D3 | two lease takers could interleave in one process | lease acquisition is compare-and-swap inside `BEGIN IMMEDIATE` (SPEC §2) | `test_same_process_double_lease_is_rejected` |
| D4 | migration script read twice (check∕apply TOCTOU window) | script read **once**, validated once, and the same string applied: the whole set is first validated against a full **backup copy**, then applied to the real pool in place, one transaction per file (schema+version together). Pool *creation* (not migration) is what uses tmp-file + `os.replace` (SPEC §3/§2.7; corrected per closure review) | `test_failed_migration_does_not_partially_change_real_schema` (adapted), `test_migrate_rollback` |
| D5 | failed pool creation left a registry orphan | pool built at `.tmp_{name}_{pid}_{ms}.db`, validated, then `os.replace`; failure leaves only `REGISTERING`, publicly invisible (`pool_unknown` for any non-READY pool) and retryable at boot reconciliation | `test_failed_pool_creation_leaves_no_registry_orphan` (adapted at tmp→replace boundary) |
| D6 | adopted probe | covered by the adopted probe set (SPEC §4 row “覆核證物收編 D1∕D2∕D4∕D5∕D6∕D9∕D10”) | `tests/test_review_probes.py` (all green) |
| D7 | field-level diff conflated missing key with null | explicit **ABSENT** marker; diff payload `{field: [old, new]}` with absent sentinel (SPEC §2) | `test_diff_distinguishes_absent_from_null` |
| D8 | replayed ingest was not idempotent | `scan_round_id` idempotency key: replay of same id returns first result with `replayed: True` (SPEC §2) | `test_scan_round_id_replay_is_idempotent` |
| D9 | skipped journal-mode setting silently meant `NORMAL` | writable connections **explicitly set `synchronous = NORMAL` and verify by readback** (SPEC §0-7; default `NORMAL` is the documented decision — the earlier draft of this row wrongly said `FULL`, corrected per closure review) | `test_default_writable_connection_sets_synchronous_normal` |
| D10 | migration entry accepted destructive SQL | migration admission gate (SPEC §0-8, §3): every migration file is exactly **one statement**; record-deletion∕destructive forms rejected with `migration_failed` before execution | `test_migration_rejects_record_deletion`, `test_migration_rejects_other_destructive_forms` |

## 4. The 3 residual kit probes

`docs/REVIEW-RESIDUAL-PROBES.md` (in this repo, at this commit) contains the
per-probe argument with measured failure signatures:

1. `test_rolled_back_gone_event_is_absent` — patches v1 `_event` path; v2 writes
   marked-gone events through the in-transaction outbox, so the fake is never called
   (`RuntimeError not raised`). The defect it guards against is structurally impossible
   in v2: events and row state commit or roll back together.
2. `test_failed_migration_does_not_partially_change_real_schema` — assumes a double-read
   TOCTOU and `schema_version == 1`; v2 reads once and base version is 2, so the probe
   dies on its own stale assertion (`2 != 1`), not on a defect. It also inadvertently
   exercised the §0-8 admission gate (two-statement script → `migration_failed`).
3. `test_failed_pool_creation_leaves_no_registry_orphan` — patches `_conn` only for the
   final path; v2 never opens the final path directly (tmp + replace), so the injection
   is vacuous. Observable end-state (no publicly visible orphan; retryable) matches what
   the probe demands and is covered by the adapted green test.

We will not modify probe files (protocol) and ask that closure of these 3 be judged on
the written argument plus the adapted equivalent tests.

## 5. Independent verification

```bash
git clone https://github.com/edwei-2021/hermes-datacore.git
cd hermes-datacore
git checkout --detach e763f44463a9288bfb5a6c378835f598189ddafe
python3 -m venv .venv && .venv/bin/python -m pip install -e '.[dev]'
.venv/bin/python -m pytest tests -q        # expected: 47 passed
```

CI at this revision: GitHub Actions run **`50283523863`** — success.

## 6. Honest limits (SPEC §5, untested at this revision)

- True multiprocess lease contention (tests use fake pids∕timeout simulation, not two
  real processes).
- Real I/O behavior on the D: 9p mount (tests run on local tmp_path).
- Very large payloads (>1 MB) against SQLite performance∕memory.

## 7. Scope boundaries for this review

- No-delete is a **policy requirement**, not an oversight: there is deliberately no
  delete path (symbol- and SQL-level scanners assert its absence).
- This review should decide: **close D1–D10 (incl. the 3 written closures), or issue a
  new evidence-backed defect.** Style opinions without an observable-behavior failure
  are out of scope for the release gate.
- The reviewer changed nothing on GitHub; nothing here requires or requests external
  credentials.
