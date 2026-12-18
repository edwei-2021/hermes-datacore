# L1 hermes-datacore — Review Response (round 8: D7 global injectivity)

> 摘要（中文）：R3 覆核宣布 L2/L3 全部結案；L1 D7 再開（轉義形本身是合法值、
> 與被轉義的標記同形）。全採，但**不採「每側一律 wrapper」例示形**——它與
> 覆核自備、逐字鎖定的 R5 證物測斷言 `[{"__absent__": true}, null]`（原值
> 直接序列化）互斥，兩證物不可能同時成立。改採可證全局單射的「原值＋
> 危險值轉義」：危險集合＝{缺欄標記} ∪ {單一鍵 `__present_marker_escaped__`
> 之物件}，轉義像必屬危險形故不會與任何未轉義值同形。新證物測未改一字
> 收錄（sha256 `ea668db44ecd1f1d…bd8da2a8`）1∕1 綠；全 suite 54 綠。
> 覆核對象 pin：`52f39891066b9489c7fb11c8b68cfef00ac42f91`。

**Pinned revision to review:**
`edwei-2021/hermes-datacore@52f39891066b9489c7fb11c8b68cfef00ac42f91` (branch `main`)
**CI at this exact pin (head_sha identical):**
https://github.com/edwei-2021/hermes-datacore/actions/runs/50328425426 (success)

## The two probes are jointly unsatisfiable under the suggested wrapper

R7's example encoding wraps **every** side, e.g. absent → `{"present": false}`,
present → `{"present": true, "value": <raw>}`. But the reviewer's own
byte-locked R5 probe (`tests/test_contract_gaps_r5.py`, sha256
`01096b909f90bc71f5cfaac6c6c117af5e1552c88fa717e50696ba956f499b5e`, re-run
green by the review itself every round) asserts verbatim:

```python
assert first["field"] == [{"__absent__": True}, None]
```

i.e. absent → the bare marker and present-normal → the **raw value**. The
all-wrapper form cannot satisfy that assertion; adopting it would turn the
reviewer's own verbatim probe red. The binding requirement — “an unambiguous
revision encoding” — is therefore met while keeping raw-side serialization.

## Encoding now provably injective (SPEC §2.6)

`_enc_side` (single encoder used by `_diff` and the first-insert writer):

| side state | serialized |
| --- | --- |
| absent | `{"__absent__": true}` |
| present, not dangerous | the raw value |
| present and dangerous — value `== {"__absent__": true}` **or** value is exactly a single-key `{"__present_marker_escaped__": …}` object | `{"__present_marker_escaped__": <raw value>}` |

Injectivity proof (finite, decidable dangerous set):
1. Two escaped images `{ESC: v1} == {ESC: v2}` ⇒ `v1 == v2`.
2. An escaped image is by construction a dangerous shape, so it can never
   equal the image of a non-dangerous value (which is the raw value itself).
3. Therefore distinct legal JSON values never share a serialized side —
   including marker vs escape-shaped vs nested escape-shaped values.

Tests: adopted probe `tests/test_contract_gaps_r7.py` (byte-for-byte, sha256
`ea668db44ecd1f1d6975fdc18e10924719e91b39acabeb1ebe2e9772bd8da2a8`) **1/1
green**; own injectivity test `test_enc_side_is_injective_over_dangerous_shapes`
covers marker, escape-shaped, nested, JSON null, false-y values and superset
objects. Direction (removal vs restoration) remains decidable per entry.
Layer unreleased ⇒ no old-data migration (as the review itself notes).

## Verification

```bash
git clone https://github.com/edwei-2021/hermes-datacore.git && cd hermes-datacore
git checkout --detach 52f39891066b9489c7fb11c8b68cfef00ac42f91
python3 -m venv .venv && .venv/bin/python -m pip install -e '.[dev]'
.venv/bin/python -m pytest tests -q                          # expected: 54 passed
.venv/bin/python -m pytest tests/test_contract_gaps_r5.py -q # expected: 3 passed
.venv/bin/python -m pytest tests/test_contract_gaps_r6.py -q # expected: 1 passed
.venv/bin/python -m pytest tests/test_contract_gaps_r7.py -q # expected: 1 passed
```

**Ask:** re-run at this pin. If green, close D7 and the L1 contract. If a
different encoding is mandated instead, please state which of the two
reviewer-owned verbatim probes (R5 first-insert assertion vs. injectivity)
should be superseded — they are mutually exclusive as written.
