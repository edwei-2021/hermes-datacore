"""Independent D7 encoding probe for hermes-datacore@43920e1.

Run from an installed checkout of the pinned commit:
    python -m pytest /absolute/path/to/test_datacore_escape_collision_43920e1.py -q

Both payload objects are legal JSON values. A single revision must encode its
new value unambiguously; otherwise the documented old/new diff cannot be read.
"""

from datacore import Datacore


def test_two_distinct_legal_values_do_not_serialize_to_same_diff_side(tmp_path):
    dc = Datacore(tmp_path / "db")
    dc.pool_register("p", source_url="fixture://p", freshness_max_days=1)

    marker = {"__absent__": True}
    escape_shaped_value = {"__present_marker_escaped__": marker}
    assert marker != escape_shaped_value

    dc.ingest("p", [
        {"key": "a", "payload": {"field": marker}},
        {"key": "b", "payload": {"field": escape_shaped_value}},
    ], trace_id="two-distinct-values")

    encoded_a = dc.revisions("p", key="a")[0]["diff"]["field"][1]
    encoded_b = dc.revisions("p", key="b")[0]["diff"]["field"][1]
    # At this pin, both are the same escaped-marker object. A revision reader
    # cannot determine whether the real value was marker or escape_shaped_value.
    assert encoded_a != encoded_b, (
        "two distinct legal payload values have identical diff encoding",
        encoded_a,
    )
