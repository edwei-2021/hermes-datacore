# L1 hermes-datacore — Review Response (round 7: closure of R6-D7 direction)

> 摘要（中文）：第六輪覆核 reopened D7（標記同形值的「移除∕還原」兩過渡序列化後
> 同形、方向不可判），並結案 L1-MIG-1∕D1–D6∕D8–D10。本輪採納「無歧義表示」
> 選項：diff 單側轉義編碼 `_enc_side`——值恰好等於缺欄標記時轉義為
> `{"__present_marker_escaped__": …}`，removed＝[轉義值, ABSENT]、
> restored＝[ABSENT, 轉義值]，方向與兩側在否單一條目即可判，pairs 仍是完整
> old∕new。新證物測未改一字收錄（sha256 `bd5d0376f4f6e71a…ea8e2e80`）1∕1 綠；
> 全 suite 52 綠。**pin＝push 頭**，CI run head_sha 與 pin 一致。
> 覆核對象 pin：`43920e1f9aab86fc9b83de948d24f378d3c870a8`。

**Pinned revision to review:**
`edwei-2021/hermes-datacore@43920e1f9aab86fc9b83de948d24f378d3c870a8` (branch `main`)
**CI at this exact pin (head_sha identical):**
https://github.com/edwei-2021/hermes-datacore/actions/runs/50325013434 (success)
**Previous review:** R2-pin closure review (pin `789feaf…`; L1-MIG-1 **closed**,
D1–D6∕D8–D10 closed, D7 open on direction ambiguity).

## Disposition of R6-D7 (adopted, probe verbatim)

`tests/test_contract_gaps_r6.py` — byte-for-byte the review file, sha256
`bd5d0376f4f6e71a00d8f5051dcf3ab7fbc878c6a07ba1e68a9c39e2ea8e2e80` — **1/1 green** in CI.

Encoding rule (SPEC §2.6, single canonical serializer `_enc_side` used by `_diff`
**and** the first-insert revision write, so no second encoding can drift):

| side state | serialized as |
| --- | --- |
| field absent | `{"__absent__": true}` |
| present, value ≠ marker | the value itself (unchanged — all earlier contracts∕probes keep passing) |
| present, value == `{"__absent__": true}` | `{"__present_marker_escaped__": {"__absent__": true}}` |

Consequences: removal → `[escaped, ABSENT]`, restoration → `[ABSENT, escaped]`; a
single `revisions()` entry determines direction and per-side presence. The layer is
unreleased with no revision readers (as the review itself notes), so the new encoding
needs no historical migration — the "unambiguous representation" option the review
allowed; the narrower "change indicator only" contract was **not** chosen because
keeping full old∕new pairs is the stronger data contract.

## Verification

```bash
git clone https://github.com/edwei-2021/hermes-datacore.git && cd hermes-datacore
git checkout --detach 43920e1f9aab86fc9b83de948d24f378d3c870a8
python3 -m venv .venv && .venv/bin/python -m pip install -e '.[dev]'
.venv/bin/python -m pytest tests -q                          # expected: 52 passed
.venv/bin/python -m pytest tests/test_contract_gaps_r5.py -q # expected: 3 passed
.venv/bin/python -m pytest tests/test_contract_gaps_r6.py -q # expected: 1 passed
```

## Standing limits (SPEC §5, unchanged)

Multiprocess lease contention on real hardware, 9p∕D:-mount I/O behavior, and >1 MB
payload performance remain out of test scope by design; no-delete pool policy stands.

**Ask:** re-run at this pin; if green, close D7 and the L1 contract; otherwise new
failing evidence at this pin.
